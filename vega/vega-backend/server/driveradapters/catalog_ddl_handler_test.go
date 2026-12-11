// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package driveradapters

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/openbkn-ai/bkn-foundry/vega/vega-backend/server/interfaces"
	mock_interfaces "github.com/openbkn-ai/bkn-foundry/vega/vega-backend/server/interfaces/mock"
)

func newCatalogDDLHandler(service interfaces.CatalogDDLService) *gin.Engine {
	engine := gin.New()
	handler := &restHandler{cds: service}
	handler.RegisterPublic(engine)
	return engine
}

func postCatalogDDL(engine *gin.Engine, path, body string) *httptest.ResponseRecorder {
	request := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	response := httptest.NewRecorder()
	engine.ServeHTTP(response, request)
	return response
}

func TestCatalogDDLHandlerRoutes(t *testing.T) {
	restoreGinMode := setGinMode()
	defer restoreGinMode()

	ctrl := gomock.NewController(t)
	service := mock_interfaces.NewMockCatalogDDLService(ctrl)
	engine := newCatalogDDLHandler(service)

	t.Run("create table binds and replies with the result", func(t *testing.T) {
		service.EXPECT().CreateTable(gomock.Any(), "catalog-1", gomock.Any()).
			DoAndReturn(func(_ context.Context, _ string, request *interfaces.CatalogDDLTableCreateRequest) (
				*interfaces.CatalogDDLResult, error,
			) {
				assert.Equal(t, "orders", request.Name)
				return &interfaces.CatalogDDLResult{
					CatalogID:      "catalog-1",
					ObjectType:     interfaces.CatalogDDLObjectTable,
					Namespace:      "shop",
					Table:          "orders",
					DiscoverTaskID: "task-1",
				}, nil
			})

		response := postCatalogDDL(engine,
			"/api/vega-backend/in/v1/catalogs/catalog-1/ddl/tables",
			`{"namespace":"shop","name":"orders","columns":[{"name":"id","type":"integer"}]}`)

		require.Equal(t, http.StatusOK, response.Code)
		assert.Contains(t, response.Body.String(), `"discover_task_id":"task-1"`)
	})

	t.Run("rejects malformed JSON without calling the service", func(t *testing.T) {
		response := postCatalogDDL(engine,
			"/api/vega-backend/in/v1/catalogs/catalog-1/ddl/namespaces",
			`{"namespace":`)

		assert.Equal(t, http.StatusBadRequest, response.Code)
	})

	t.Run("rejects non JSON content type", func(t *testing.T) {
		request := httptest.NewRequest(http.MethodPost,
			"/api/vega-backend/in/v1/catalogs/catalog-1/ddl/tables/drop",
			strings.NewReader(`{}`))
		request.Header.Set("Content-Type", "text/plain")
		response := httptest.NewRecorder()
		engine.ServeHTTP(response, request)

		assert.Equal(t, http.StatusNotAcceptable, response.Code)
	})

	t.Run("DDL routes are registered on both faces", func(t *testing.T) {
		registered := make(map[string]struct{}, len(engine.Routes()))
		for _, route := range engine.Routes() {
			registered[route.Method+" "+route.Path] = struct{}{}
		}
		for _, path := range []string{
			"/api/vega-backend/v1/catalogs/:id/ddl/namespaces",
			"/api/vega-backend/v1/catalogs/:id/ddl/namespaces/drop",
			"/api/vega-backend/v1/catalogs/:id/ddl/tables",
			"/api/vega-backend/v1/catalogs/:id/ddl/tables/drop",
			"/api/vega-backend/v1/catalogs/:id/ddl/tables/columns",
			"/api/vega-backend/in/v1/catalogs/:id/ddl/namespaces",
			"/api/vega-backend/in/v1/catalogs/:id/ddl/namespaces/drop",
			"/api/vega-backend/in/v1/catalogs/:id/ddl/tables",
			"/api/vega-backend/in/v1/catalogs/:id/ddl/tables/drop",
			"/api/vega-backend/in/v1/catalogs/:id/ddl/tables/columns",
		} {
			assert.Contains(t, registered, http.MethodPost+" "+path)
		}
	})
}
