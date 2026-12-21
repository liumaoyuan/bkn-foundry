// Copyright openbkn.ai
//
// Licensed under the Apache License, Version 2.0.

package agent_operator

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"testing"

	rmock "github.com/openbkn-ai/bkn-foundry/comm-go/rest/mock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
)

func TestLegacyFunctionImportCreatesWithoutLookingUpExistingFunctions(t *testing.T) {
	client := rmock.NewMockHTTPClient(gomock.NewController(t))
	access := &agentOperatorAccess{agentOperatorURL: "http://execution/internal-v1", httpClient: client}
	ctx := interfaces.WithFunctionArchiveAuth(t.Context(), "Bearer example")
	client.EXPECT().PostNoUnmarshal(gomock.Any(), "http://execution/internal-v1/function-archives/import",
		access.execFactoryHeaders(ctx), gomock.Any()).Return(404, []byte("404 page not found"), nil)
	client.EXPECT().PostNoUnmarshal(gomock.Any(), "http://execution/v1/impex/import/toolbox",
		gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, _ string, headers map[string]string, body any) (int, []byte, error) {
		assert.Equal(t, "Bearer example", headers["Authorization"])
		assert.Contains(t, headers["Content-Type"], "multipart/form-data")
		form := string(body.([]byte))
		assert.Contains(t, form, "name=\"mode\"\r\n\r\ncreate")
		assert.Contains(t, form, `name="data"; filename="functions.adp"`)
		assert.Contains(t, form, `"tool_id":"new-tool"`)
		assert.NotContains(t, form, "untrusted")
		return http.StatusCreated, nil, nil
	})
	err := access.ImportFunctions(ctx, []interfaces.FunctionArchive{{
		BoxID: "new-box", Definition: json.RawMessage(`{"box_id":"new-box","metadata_type":"function","tools":[{
			"tool_id":"new-tool","metadata_type":"function","source_type":"function","code":"return 1",
			"source_id":"v","metadata":{"version":"v","api_spec":{},"server_url":"untrusted"},
			"script_type":"python","dependencies_url":"untrusted","global_parameters":{"secret":"untrusted"}
		}]}`),
	}})
	require.NoError(t, err)
}

func TestFunctionExportLegacyRoute(t *testing.T) {
	client := rmock.NewMockHTTPClient(gomock.NewController(t))
	access := &agentOperatorAccess{agentOperatorURL: "http://execution/internal-v1", httpClient: client}
	ctx := interfaces.WithFunctionArchiveAuth(t.Context(), "Bearer example")
	client.EXPECT().PostNoUnmarshal(gomock.Any(), "http://execution/internal-v1/function-archives/export",
		access.execFactoryHeaders(ctx), gomock.Any()).Return(404, []byte("404 page not found"), nil)
	client.EXPECT().GetNoUnmarshal(gomock.Any(), "http://execution/v1/impex/export/toolbox/box",
		nil, map[string]string{"Authorization": "Bearer example"}).Return(200, []byte(`{
		"toolbox":{"configs":[{"box_id":"box","metadata_type":"function","tools":[
			{"tool_id":"other","code":"unrelated"},
			{"tool_id":"fn","code":"return 1","source_type":"function","metadata_type":"function",
			 "script_type":"python","source_id":"v","metadata":{"version":"v","api_spec":{},
			 "function_content":{"inputs":[{"name":"a"}],"dependencies_url":"private"}},
			 "global_parameters":{"key":"secret"},"extend_info":{"key":"secret"},"dependencies_url":"private"}
		]}]}}`), nil)

	data, err := access.ExportFunctions(ctx, "box", []string{"fn"})
	require.NoError(t, err)
	assert.JSONEq(t, `{"box_id":"box","metadata_type":"function","tools":[
		{"tool_id":"fn","code":"return 1","source_type":"function","metadata_type":"function",
		 "script_type":"python","source_id":"v","metadata":{"version":"v","api_spec":{}},
		 "inputs":[{"name":"a"}]}]}`, string(data))
}

func TestFunctionExportDoesNotRetryResourceErrors(t *testing.T) {
	for _, tc := range []struct {
		status int
		body   string
		auth   string
	}{
		{403, "forbidden", "Bearer example"},
		{404, `{"error":"missing toolbox"}`, "Bearer example"},
		{404, "404 page not found", ""},
	} {
		client := rmock.NewMockHTTPClient(gomock.NewController(t))
		access := &agentOperatorAccess{agentOperatorURL: "http://execution/internal-v1", httpClient: client}
		client.EXPECT().PostNoUnmarshal(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
			Return(tc.status, []byte(tc.body), nil)
		ctx := interfaces.WithFunctionArchiveAuth(t.Context(), tc.auth)
		_, err := access.ExportFunctions(ctx, "box", []string{"fn"})
		require.Error(t, err)
	}
}

func TestLegacyExportRequiresAllReferencedFunctions(t *testing.T) {
	data := []byte(`{"toolbox":{"configs":[{"box_id":"box","metadata_type":"function","tools":[]}]}}`)
	got, err := selectArchivedTools(data, "box", []string{"missing"})
	require.Error(t, err)
	require.Empty(t, got)
}

func TestGetToolByIDClassifiesSafeDependencyErrors(t *testing.T) {
	tests := []struct {
		name       string
		status     int
		body       []byte
		requestErr error
		kind       interfaces.DependencyErrorKind
	}{
		{name: "forbidden", status: http.StatusForbidden, body: []byte(`{"secret":"policy"}`), kind: interfaces.DependencyForbidden},
		{name: "not found", status: http.StatusNotFound, kind: interfaces.DependencyNotFound},
		{name: "timeout", requestErr: context.DeadlineExceeded, kind: interfaces.DependencyTimeout},
		{name: "unavailable", requestErr: errors.New("dial tcp 10.0.0.1: refused"), kind: interfaces.DependencyUnavailable},
		{name: "downstream 5xx", status: http.StatusInternalServerError, body: []byte(`{"secret":"stack"}`), kind: interfaces.DependencyDownstreamError},
		{name: "invalid response", status: http.StatusOK, body: []byte(`not-json-secret`), kind: interfaces.DependencyInvalidResponse},
		{name: "missing tools field", status: http.StatusOK, body: []byte(`{}`), kind: interfaces.DependencyInvalidResponse},
		{name: "null tools field", status: http.StatusOK, body: []byte(`{"tools":null}`), kind: interfaces.DependencyInvalidResponse},
		{name: "invalid tool entry", status: http.StatusOK, body: []byte(`{"tools":[{"name":""}]}`), kind: interfaces.DependencyInvalidResponse},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			httpClient := rmock.NewMockHTTPClient(ctrl)
			httpClient.EXPECT().GetNoUnmarshal(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
				Return(tc.status, tc.body, tc.requestErr)
			access := &agentOperatorAccess{agentOperatorURL: "http://execution", httpClient: httpClient}

			err := access.GetToolByID(t.Context(), "box-1", "tool-1")

			var dependencyErr *interfaces.DependencyError
			require.ErrorAs(t, err, &dependencyErr)
			assert.Equal(t, tc.kind, dependencyErr.Kind)
			assert.NotContains(t, err.Error(), "secret")
			assert.NotContains(t, err.Error(), "10.0.0.1")
		})
	}
}

func TestGetMcpToolByNameTreatsExplicitEmptyToolListAsNotFound(t *testing.T) {
	ctrl := gomock.NewController(t)
	httpClient := rmock.NewMockHTTPClient(ctrl)
	gomock.InOrder(
		httpClient.EXPECT().GetNoUnmarshal(gomock.Any(), "http://execution/mcp/mcp-1", nil, gomock.Any()).
			Return(http.StatusOK, []byte(`{"base_info":{"mcp_id":"mcp-1","name":"orders","status":"published"}}`), nil),
		httpClient.EXPECT().GetNoUnmarshal(gomock.Any(), "http://execution/mcp/proxy/mcp-1/tools", nil, gomock.Any()).
			Return(http.StatusOK, []byte(`{"tools":[]}`), nil),
	)
	access := &agentOperatorAccess{agentOperatorURL: "http://execution", httpClient: httpClient}

	err := access.GetMcpToolByName(t.Context(), "mcp-1", "create_order")

	var dependencyErr *interfaces.DependencyError
	require.ErrorAs(t, err, &dependencyErr)
	assert.Equal(t, interfaces.DependencyNotFound, dependencyErr.Kind)
}

func TestGetToolByIDAcceptsMatchingToolResponse(t *testing.T) {
	ctrl := gomock.NewController(t)
	httpClient := rmock.NewMockHTTPClient(ctrl)
	httpClient.EXPECT().GetNoUnmarshal(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		Return(http.StatusOK, []byte(`{"tool_id":"tool-1"}`), nil)
	access := &agentOperatorAccess{agentOperatorURL: "http://execution", httpClient: httpClient}

	require.NoError(t, access.GetToolByID(t.Context(), "box-1", "tool-1"))
}

func TestListBoxToolsReadsFunctionParameters(t *testing.T) {
	ctrl := gomock.NewController(t)
	httpClient := rmock.NewMockHTTPClient(ctrl)
	httpClient.EXPECT().GetNoUnmarshal(gomock.Any(), "http://execution/tool-box/box-1", nil, gomock.Any()).
		Return(http.StatusOK, []byte(`{
			"box_id": "box-1",
			"box_name": "inventory",
			"metadata_type": "function",
			"status": "published",
			"tools": [
				{
					"tool_id": "t1",
					"name": "query_stock",
					"status": "enabled",
					"metadata": {"function_content": {
						"inputs": [{"name": "sku", "description": "Product code", "type": "string", "required": true}, {"name": ""}, {"name": "warehouse"}],
						"outputs": [{"name": "count", "description": "Stock count"}]
					}}
				},
				{"tool_id": "t2", "name": "legacy", "status": "enabled"}
			]
		}`), nil)
	access := &agentOperatorAccess{agentOperatorURL: "http://execution", httpClient: httpClient}

	tools, err := access.ListBoxTools(t.Context(), "box-1")

	require.NoError(t, err)
	require.Len(t, tools, 2)
	assert.Equal(t, []string{"sku", "warehouse"}, tools[0].InputParameters)
	assert.Equal(t, []string{"count"}, tools[0].OutputParameters)
	require.Len(t, tools[0].InputParameterDetails, 2)
	assert.Equal(t, "Product code", tools[0].InputParameterDetails[0].Description)
	assert.True(t, tools[0].InputParameterDetails[0].Required)
	require.Len(t, tools[0].OutputParameterDetails, 1)
	assert.Equal(t, "Stock count", tools[0].OutputParameterDetails[0].Description)
	// A legacy function carries no function content; the parameter lists stay empty rather than
	// gaining a blank entry from the missing metadata.
	assert.Empty(t, tools[1].InputParameters)
	assert.Empty(t, tools[1].OutputParameters)
}

func TestGetMcpToolByNameClassifiesServerLookupErrors(t *testing.T) {
	tests := []struct {
		name       string
		status     int
		body       []byte
		requestErr error
		kind       interfaces.DependencyErrorKind
	}{
		{name: "not found", status: http.StatusNotFound, kind: interfaces.DependencyNotFound},
		{name: "forbidden", status: http.StatusForbidden, body: []byte(`{"secret":"policy"}`), kind: interfaces.DependencyForbidden},
		{name: "timeout", requestErr: context.DeadlineExceeded, kind: interfaces.DependencyTimeout},
		{name: "downstream 5xx", status: http.StatusInternalServerError, body: []byte(`{"secret":"stack"}`), kind: interfaces.DependencyDownstreamError},
		{name: "invalid response", status: http.StatusOK, body: []byte(`not-json-secret`), kind: interfaces.DependencyInvalidResponse},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			httpClient := rmock.NewMockHTTPClient(ctrl)
			httpClient.EXPECT().GetNoUnmarshal(gomock.Any(), "http://execution/mcp/mcp-1", nil, gomock.Any()).
				Return(tc.status, tc.body, tc.requestErr)
			access := &agentOperatorAccess{agentOperatorURL: "http://execution", httpClient: httpClient}

			err := access.GetMcpToolByName(t.Context(), "mcp-1", "create_order")

			var dependencyErr *interfaces.DependencyError
			require.ErrorAs(t, err, &dependencyErr)
			assert.Equal(t, tc.kind, dependencyErr.Kind)
			assert.NotContains(t, err.Error(), "secret")
		})
	}
}

func TestGetMcpToolByNameClassifiesToolListingErrors(t *testing.T) {
	tests := []struct {
		name       string
		status     int
		body       []byte
		requestErr error
		kind       interfaces.DependencyErrorKind
	}{
		{name: "not found", status: http.StatusNotFound, kind: interfaces.DependencyNotFound},
		{name: "unavailable", requestErr: errors.New("dial tcp 10.0.0.1: refused"), kind: interfaces.DependencyUnavailable},
		{name: "downstream 5xx", status: http.StatusInternalServerError, body: []byte(`{"secret":"stack"}`), kind: interfaces.DependencyDownstreamError},
		{name: "invalid response", status: http.StatusOK, body: []byte(`not-json-secret`), kind: interfaces.DependencyInvalidResponse},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			httpClient := rmock.NewMockHTTPClient(ctrl)
			gomock.InOrder(
				httpClient.EXPECT().GetNoUnmarshal(gomock.Any(), "http://execution/mcp/mcp-1", nil, gomock.Any()).
					Return(http.StatusOK, []byte(`{"base_info":{"mcp_id":"mcp-1","name":"orders","status":"published"}}`), nil),
				httpClient.EXPECT().GetNoUnmarshal(gomock.Any(), "http://execution/mcp/proxy/mcp-1/tools", nil, gomock.Any()).
					Return(tc.status, tc.body, tc.requestErr),
			)
			access := &agentOperatorAccess{agentOperatorURL: "http://execution", httpClient: httpClient}

			err := access.GetMcpToolByName(t.Context(), "mcp-1", "create_order")

			var dependencyErr *interfaces.DependencyError
			require.ErrorAs(t, err, &dependencyErr)
			assert.Equal(t, tc.kind, dependencyErr.Kind)
			assert.NotContains(t, err.Error(), "secret")
			assert.NotContains(t, err.Error(), "10.0.0.1")
		})
	}
}
