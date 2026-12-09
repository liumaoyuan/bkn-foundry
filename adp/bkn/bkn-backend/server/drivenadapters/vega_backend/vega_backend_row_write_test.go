// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package vega_backend

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	rmock "github.com/openbkn-ai/bkn-foundry/comm-go/rest/mock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
)

func TestCreateTableRowPostsValues(t *testing.T) {
	mockCtrl := gomock.NewController(t)
	mockHTTPClient := rmock.NewMockHTTPClient(mockCtrl)
	access := &vegaBackendAccess{baseUrl: "http://vega", httpClient: mockHTTPClient}
	request := &interfaces.TableRowCreateRequest{Values: map[string]any{"ID": int64(7)}}

	mockHTTPClient.EXPECT().
		PostNoUnmarshal(gomock.Any(), "http://vega/resources/table-1/rows", gomock.Any(), request).
		Return(http.StatusCreated, []byte(`{"affected_rows":1}`), nil)

	result, err := access.CreateTableRow(context.Background(), "table-1", request)

	require.NoError(t, err)
	assert.Equal(t, int64(1), result.AffectedRows)
}

func TestUpdateTableRowPatchesOneRow(t *testing.T) {
	mockCtrl := gomock.NewController(t)
	mockHTTPClient := rmock.NewMockHTTPClient(mockCtrl)
	access := &vegaBackendAccess{baseUrl: "http://vega", httpClient: mockHTTPClient}
	request := &interfaces.TableRowUpdateRequest{
		Identity: map[string]any{"ID": int64(7)},
		Patch:    map[string]any{"kind": "test"},
	}

	mockHTTPClient.EXPECT().
		PatchNoUnmarshal(gomock.Any(), "http://vega/resources/table-1/rows", gomock.Any(), request).
		Return(http.StatusOK, []byte(`{"affected_rows":1}`), nil)

	result, err := access.UpdateTableRow(context.Background(), "table-1", request)

	require.NoError(t, err)
	assert.Equal(t, int64(1), result.AffectedRows)
}

func TestTableRowWriteReportsUnexpectedStatus(t *testing.T) {
	mockCtrl := gomock.NewController(t)
	mockHTTPClient := rmock.NewMockHTTPClient(mockCtrl)
	access := &vegaBackendAccess{baseUrl: "http://vega", httpClient: mockHTTPClient}

	mockHTTPClient.EXPECT().
		PatchNoUnmarshal(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		Return(http.StatusNotFound, []byte(`{}`), nil)

	_, err := access.UpdateTableRow(context.Background(), "table-1",
		&interfaces.TableRowUpdateRequest{Identity: map[string]any{"ID": int64(7)}})

	var statusErr *interfaces.VegaStatusError
	require.ErrorAs(t, err, &statusErr)
	assert.Equal(t, http.StatusNotFound, statusErr.HTTPStatus)
	assert.Equal(t, "UpdateTableRow", statusErr.Operation)
}

// A refused row write must keep Vega's classified reason so the caller can
// tell a missing privilege from a missing row or an outage.
func TestTableRowWriteKeepsVegaErrorCodeAndCause(t *testing.T) {
	mockCtrl := gomock.NewController(t)
	mockHTTPClient := rmock.NewMockHTTPClient(mockCtrl)
	access := &vegaBackendAccess{baseUrl: "http://vega", httpClient: mockHTTPClient}
	body := []byte(`{"error_code":"VegaBackend.Resource.SourceWriteForbidden",` +
		`"error_details":"write privilege denied (source error 1142)"}`)

	mockHTTPClient.EXPECT().
		PatchNoUnmarshal(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		Return(http.StatusForbidden, body, nil)

	_, err := access.UpdateTableRow(context.Background(), "table-1",
		&interfaces.TableRowUpdateRequest{Identity: map[string]any{"ID": int64(7)}})

	var statusErr *interfaces.VegaStatusError
	require.ErrorAs(t, err, &statusErr)
	assert.Equal(t, http.StatusForbidden, statusErr.HTTPStatus)
	assert.Equal(t, "VegaBackend.Resource.SourceWriteForbidden", statusErr.ErrorCode)
	assert.Equal(t, "write privilege denied (source error 1142)", statusErr.Cause)
}

// DELETE carries the identity in a JSON body, which the shared HTTP client
// cannot send, so it goes through the raw client. The test pins the method and
// body actually put on the wire.
func TestDeleteTableRowSendsIdentityInTheRequestBody(t *testing.T) {
	var gotMethod string
	var gotBody string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotMethod = r.Method
		body, _ := io.ReadAll(r.Body)
		gotBody = string(body)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"affected_rows":1}`))
	}))
	defer server.Close()

	access := &vegaBackendAccess{baseUrl: server.URL, rowWriteClient: server.Client()}

	result, err := access.DeleteTableRow(context.Background(), "table-1",
		&interfaces.TableRowDeleteRequest{Identity: map[string]any{"ID": int64(7)}})

	require.NoError(t, err)
	assert.Equal(t, int64(1), result.AffectedRows)
	assert.Equal(t, http.MethodDelete, gotMethod)
	assert.JSONEq(t, `{"identity":{"ID":7}}`, gotBody)
}
