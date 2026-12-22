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
			"http://bkn/in/v1/knowledge-networks/kn-1/object-types/ot-1/instances?branch=dev&wait_for_rules=true",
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
			if _, leaked := sent["wait_for_rules"]; leaked {
				t.Fatal("legacy instance endpoints reject unknown body fields")
			}
			properties, ok := sent["properties"].(map[string]any)
			if !ok || properties["risk_level"] != "high" {
				t.Fatalf("properties = %#v, want the write under the bkn-backend name", sent["properties"])
			}
			if _, leaked := sent["property_values"]; leaked {
				t.Fatalf("request carries the MCP-side name: %s", raw)
			}
			return http.StatusOK, []byte(`{"instance_id":"doc-1","updated_properties":{"risk_level":"high"},"rule_feedback":{"status":"completed","final_properties":{"risk_level":"low"},"differing_fields":["risk_level"]}}`), nil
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
	if resp.RuleFeedback == nil || resp.RuleFeedback.FinalProperties["risk_level"] != "low" || len(resp.RuleFeedback.DifferingFields) != 1 {
		t.Fatalf("missing rule feedback: %+v", resp.RuleFeedback)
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

// Create posts to the same instances path the update patches, with the write
// under bkn-backend's own field name.
func TestCreateObjectInstancePostsTheProperties(t *testing.T) {
	ctrl := gomock.NewController(t)
	mockLogger := mocks.NewMockLogger(ctrl)
	mockHTTPClient := mocks.NewMockHTTPClient(ctrl)

	mockHTTPClient.EXPECT().
		PostNoUnmarshal(gomock.Any(),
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
			return http.StatusCreated, []byte(`{"instance_id":"doc-2","properties":{"risk_level":"high"}}`), nil
		})

	client := &bknBackendAccess{logger: mockLogger, baseURL: "http://bkn", httpClient: mockHTTPClient}
	resp, err := client.CreateObjectInstance(context.Background(),
		&interfaces.CreateObjectInstanceReq{
			KnID:           "kn-1",
			OtID:           "ot-1",
			Branch:         "dev",
			PropertyValues: map[string]any{"risk_level": "high"},
		})
	if err != nil {
		t.Fatalf("CreateObjectInstance() error = %v", err)
	}
	if resp.InstanceID != "doc-2" || resp.Properties["risk_level"] != "high" {
		t.Fatalf("response = %+v", resp)
	}
}

// The delete selection travels in the body: primary-key values are business
// data and the request must not put them in a query string.
func TestDeleteObjectInstanceSendsThePrimaryKeyInTheBody(t *testing.T) {
	ctrl := gomock.NewController(t)
	mockLogger := mocks.NewMockLogger(ctrl)
	mockHTTPClient := mocks.NewMockHTTPClient(ctrl)

	mockHTTPClient.EXPECT().
		DeleteNoUnmarshalWithBody(gomock.Any(),
			"http://bkn/in/v1/knowledge-networks/kn-1/object-types/ot-1/instances",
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
			keys, ok := sent["primary_key_values"].(map[string]any)
			if !ok || keys["order_id"] != "o-1" {
				t.Fatalf("primary_key_values = %#v, want the selection in the body", sent["primary_key_values"])
			}
			return http.StatusOK, []byte(`{"instance_id":"doc-1","primary_key_values":{"order_id":"o-1"}}`), nil
		})

	client := &bknBackendAccess{logger: mockLogger, baseURL: "http://bkn", httpClient: mockHTTPClient}
	resp, err := client.DeleteObjectInstance(context.Background(),
		&interfaces.DeleteObjectInstanceReq{
			KnID:             "kn-1",
			OtID:             "ot-1",
			PrimaryKeyValues: map[string]any{"order_id": "o-1"},
		})
	if err != nil {
		t.Fatalf("DeleteObjectInstance() error = %v", err)
	}
	if resp.InstanceID != "doc-1" || resp.PrimaryKeyValues["order_id"] != "o-1" {
		t.Fatalf("response = %+v", resp)
	}
}

// A delete that found no row must report bkn-backend's 404, not a broken tool.
func TestDeleteObjectInstancePassesNotFoundThrough(t *testing.T) {
	ctrl := gomock.NewController(t)
	mockLogger := mocks.NewMockLogger(ctrl)
	mockHTTPClient := mocks.NewMockHTTPClient(ctrl)
	mockLogger.EXPECT().Errorf(gomock.Any(), gomock.Any()).AnyTimes()
	mockHTTPClient.EXPECT().
		DeleteNoUnmarshalWithBody(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		Return(http.StatusNotFound, []byte(`{"error_code":"BknBackend.ObjectType.InstanceNotFound",`+
			`"description":"instance not found"}`), nil)

	client := &bknBackendAccess{logger: mockLogger, baseURL: "http://bkn", httpClient: mockHTTPClient}
	_, err := client.DeleteObjectInstance(context.Background(),
		&interfaces.DeleteObjectInstanceReq{
			KnID:             "kn-1",
			OtID:             "ot-1",
			PrimaryKeyValues: map[string]any{"order_id": "o-404"},
		})

	var httpErr *infraErr.HTTPError
	if !errors.As(err, &httpErr) {
		t.Fatalf("error = %T %v, want *HTTPError", err, err)
	}
	if httpErr.HTTPCode != http.StatusNotFound || httpErr.Code != "BknBackend.ObjectType.InstanceNotFound" {
		t.Fatalf("error = %d %s, want 404 with bkn-backend's code", httpErr.HTTPCode, httpErr.Code)
	}
}
