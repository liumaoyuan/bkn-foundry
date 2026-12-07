// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package resource_data

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/openbkn-ai/bkn-foundry/comm-go/rest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/openbkn-ai/bkn-foundry/vega/vega-backend/server/common"
	verrors "github.com/openbkn-ai/bkn-foundry/vega/vega-backend/server/errors"
	"github.com/openbkn-ai/bkn-foundry/vega/vega-backend/server/interfaces"
	vmock "github.com/openbkn-ai/bkn-foundry/vega/vega-backend/server/interfaces/mock"
	"github.com/openbkn-ai/bkn-foundry/vega/vega-backend/server/logics/filter_condition"
	"github.com/openbkn-ai/bkn-foundry/vega/vega-backend/server/logics/local_index"
)

// rowWriteTestStore fakes one connector that both reads and writes rows.
type rowWriteTestStore struct {
	interfaces.TableConnector

	queryResults [][]map[string]any
	onQuery      func(params *interfaces.ResourceDataQueryParams)
	insert       func(values map[string]any) (map[string]any, error)
	update       func(identity, patch map[string]any) (int64, error)
	deleteRow    func(identity map[string]any) (int64, error)
}

func (s *rowWriteTestStore) Connect(context.Context) error { return nil }
func (s *rowWriteTestStore) Close(context.Context) error   { return nil }

func (s *rowWriteTestStore) ExecuteQuery(_ context.Context, _ *interfaces.Resource,
	params *interfaces.ResourceDataQueryParams) (*interfaces.QueryResult, error) {
	if s.onQuery != nil {
		s.onQuery(params)
	}
	if len(s.queryResults) == 0 {
		return &interfaces.QueryResult{}, nil
	}
	rows := s.queryResults[0]
	s.queryResults = s.queryResults[1:]
	return &interfaces.QueryResult{Entries: rows, Total: int64(len(rows))}, nil
}

func (s *rowWriteTestStore) InsertRow(_ context.Context, _ *interfaces.Resource,
	values map[string]any) (map[string]any, error) {
	if s.insert == nil {
		return map[string]any{}, nil
	}
	return s.insert(values)
}

func (s *rowWriteTestStore) UpdateRow(_ context.Context, _ *interfaces.Resource,
	identity, patch map[string]any) (int64, error) {
	if s.update == nil {
		return 0, nil
	}
	return s.update(identity, patch)
}

func (s *rowWriteTestStore) DeleteRow(_ context.Context, _ *interfaces.Resource,
	identity map[string]any) (int64, error) {
	if s.deleteRow == nil {
		return 0, nil
	}
	return s.deleteRow(identity)
}

type rowWriteTestEnv struct {
	service *resourceDataService
	rs      *vmock.MockResourceService
	cs      *vmock.MockCatalogService
	lim     *vmock.MockLocalIndexManager
	cf      *vmock.MockConnectorFactory
}

func newRowWriteTestEnv(ctrl *gomock.Controller) *rowWriteTestEnv {
	env := &rowWriteTestEnv{
		rs:  vmock.NewMockResourceService(ctrl),
		cs:  vmock.NewMockCatalogService(ctrl),
		lim: vmock.NewMockLocalIndexManager(ctrl),
		cf:  vmock.NewMockConnectorFactory(ctrl),
	}
	env.service = &resourceDataService{rs: env.rs, cs: env.cs, lim: env.lim, cf: env.cf}
	return env
}

func (e *rowWriteTestEnv) expectResource(resource *interfaces.Resource) {
	e.rs.EXPECT().CheckResourcePermission(gomock.Any(), resource.ID, interfaces.OPERATION_TYPE_DATA_WRITE).Return(nil)
	e.rs.EXPECT().InternalGetByID(gomock.Any(), gomock.Any(), resource.ID).Return(resource, nil)
}

func (e *rowWriteTestEnv) expectCatalog() {
	e.cs.EXPECT().InternalGetByID(gomock.Any(), "catalog-1", true).
		Return(&interfaces.Catalog{ID: "catalog-1", Enabled: true, ConnectorType: "mysql"}, nil).AnyTimes()
}

func (e *rowWriteTestEnv) expectConnector(store interfaces.Connector) {
	e.cf.EXPECT().CreateConnectorInstance(gomock.Any(), "mysql", gomock.Any()).
		Return(store, nil).AnyTimes()
}

func rowWriteTestResource() *interfaces.Resource {
	return &interfaces.Resource{
		ID:               "resource-1",
		CatalogID:        "catalog-1",
		Category:         interfaces.ResourceCategoryTable,
		Enabled:          true,
		SourceIdentifier: "`navy`.`ship`",
		IndexConfig:      &interfaces.ResourceIndexConfig{PrimaryKeyFields: []string{"id"}},
		SchemaDefinition: []*interfaces.Property{
			{Name: "id", Type: interfaces.DataType_Integer},
			{Name: "kind", Type: interfaces.DataType_String},
			{Name: "name", Type: interfaces.DataType_String},
		},
	}
}

func rowWriteTestIndexedResource() *interfaces.Resource {
	resource := rowWriteTestResource()
	resource.LocalIndexStatus = interfaces.ResourceLocalIndexStatusAvailable
	resource.LocalIndexName = "index-1"
	return resource
}

func rowWriteTestHTTPError(t *testing.T, err error) *rest.HTTPError {
	t.Helper()
	var httpErr *rest.HTTPError
	require.ErrorAs(t, err, &httpErr)
	return httpErr
}

func rowWriteTestDocumentID(t *testing.T, value any) string {
	t.Helper()
	docID, err := local_index.GenerateDocumentID([]interfaces.KeyValue{{Key: "id", Value: value}})
	require.NoError(t, err)
	return docID
}

func TestResourceDataServiceCreateTableRow(t *testing.T) {
	t.Run("inserts one row without a local index", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		env := newRowWriteTestEnv(ctrl)
		resource := rowWriteTestResource()
		env.expectResource(resource)
		env.expectCatalog()
		store := &rowWriteTestStore{insert: func(values map[string]any) (map[string]any, error) {
			assert.Equal(t, "test", values["kind"])
			return map[string]any{"id": int64(11)}, nil
		}}
		env.expectConnector(store)

		result, err := env.service.CreateTableRow(context.Background(), resource.ID,
			&interfaces.TableRowCreateRequest{Values: map[string]any{"kind": "test"}})

		require.NoError(t, err)
		assert.Equal(t, int64(1), result.AffectedRows)
		assert.Equal(t, map[string]any{"id": int64(11)}, result.Identity)
	})

	t.Run("rejects an empty row", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		env := newRowWriteTestEnv(ctrl)
		resource := rowWriteTestResource()
		env.expectResource(resource)

		_, err := env.service.CreateTableRow(context.Background(), resource.ID, &interfaces.TableRowCreateRequest{})

		httpErr := rowWriteTestHTTPError(t, err)
		assert.Equal(t, http.StatusBadRequest, httpErr.HTTPCode)
		assert.Equal(t, verrors.VegaBackend_Resource_RowWrite_InvalidPayload, httpErr.BaseError.ErrorCode)
	})

	t.Run("rejects a read-only connector", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		env := newRowWriteTestEnv(ctrl)
		resource := rowWriteTestResource()
		env.expectResource(resource)
		env.expectCatalog()
		env.cf.EXPECT().CreateConnectorInstance(gomock.Any(), "mysql", gomock.Any()).
			Return(&readOnlyTableStore{}, nil)

		_, err := env.service.CreateTableRow(context.Background(), resource.ID,
			&interfaces.TableRowCreateRequest{Values: map[string]any{"kind": "test"}})

		httpErr := rowWriteTestHTTPError(t, err)
		assert.Equal(t, http.StatusBadRequest, httpErr.HTTPCode)
		assert.Equal(t, verrors.VegaBackend_Resource_RowWrite_UnsupportedConnector, httpErr.BaseError.ErrorCode)
	})

	t.Run("indexes the row read back from the source", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		env := newRowWriteTestEnv(ctrl)
		resource := rowWriteTestIndexedResource()
		env.expectResource(resource)
		env.expectCatalog()
		store := &rowWriteTestStore{
			insert: func(map[string]any) (map[string]any, error) {
				return map[string]any{"id": int64(11)}, nil
			},
			queryResults: [][]map[string]any{{
				{"id": int64(11), "kind": "test", "name": "default name"},
			}},
			onQuery: func(params *interfaces.ResourceDataQueryParams) {
				require.NotNil(t, params.IgnoreLocalIndex)
				assert.True(t, *params.IgnoreLocalIndex)
				require.NotNil(t, params.FilterCondCfg)
				require.Len(t, params.FilterCondCfg.SubConds, 1)
				assert.Equal(t, "id", params.FilterCondCfg.SubConds[0].Name)
				assert.Equal(t, int64(11), params.FilterCondCfg.SubConds[0].Value)
			},
		}
		env.expectConnector(store)
		env.lim.EXPECT().IndexDocuments(gomock.Any(), "index-1", gomock.Any()).
			DoAndReturn(func(_ context.Context, _ string, documents map[string]map[string]any) ([]string, error) {
				require.Len(t, documents, 1)
				for docID, document := range documents {
					assert.Equal(t, rowWriteTestDocumentID(t, int64(11)), docID)
					assert.Equal(t, "test", document["kind"])
					assert.Equal(t, "default name", document["name"])
				}
				return nil, nil
			})

		_, err := env.service.CreateTableRow(context.Background(), resource.ID,
			&interfaces.TableRowCreateRequest{Values: map[string]any{"kind": "test"}})

		require.NoError(t, err)
	})

	t.Run("marks the index stale when it cannot be refreshed", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		env := newRowWriteTestEnv(ctrl)
		resource := rowWriteTestIndexedResource()
		env.expectResource(resource)
		env.expectCatalog()
		store := &rowWriteTestStore{
			insert: func(map[string]any) (map[string]any, error) {
				return map[string]any{"id": int64(11)}, nil
			},
			queryResults: [][]map[string]any{{{"id": int64(11), "kind": "test"}}},
		}
		env.expectConnector(store)
		env.lim.EXPECT().IndexDocuments(gomock.Any(), "index-1", gomock.Any()).Return(nil, errors.New("index unavailable"))
		env.rs.EXPECT().InternalUpdateLocalIndexState(gomock.Any(), gomock.Any(), "resource-1",
			interfaces.ResourceLocalIndexStatusStale, "index-1", "").Return(true, nil)

		result, err := env.service.CreateTableRow(context.Background(), resource.ID,
			&interfaces.TableRowCreateRequest{Values: map[string]any{"kind": "test"}})

		require.NoError(t, err)
		assert.Equal(t, int64(1), result.AffectedRows)
	})

	t.Run("cannot rebuild generated fields on a row write", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		env := newRowWriteTestEnv(ctrl)
		resource := rowWriteTestIndexedResource()
		resource.SchemaDefinition = append(resource.SchemaDefinition, &interfaces.Property{
			Name: "content", Type: interfaces.DataType_Text,
			Features: []interfaces.PropertyFeature{{FeatureType: interfaces.PropertyFeatureType_Vector}},
		})
		env.expectResource(resource)
		env.expectCatalog()
		store := &rowWriteTestStore{insert: func(map[string]any) (map[string]any, error) {
			return map[string]any{"id": int64(11)}, nil
		}}
		env.expectConnector(store)
		env.rs.EXPECT().InternalUpdateLocalIndexState(gomock.Any(), gomock.Any(), "resource-1",
			interfaces.ResourceLocalIndexStatusStale, "index-1", "").Return(true, nil)

		_, err := env.service.CreateTableRow(context.Background(), resource.ID,
			&interfaces.TableRowCreateRequest{Values: map[string]any{"kind": "test"}})

		require.NoError(t, err)
	})

	t.Run("requires a table resource", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		env := newRowWriteTestEnv(ctrl)
		resource := rowWriteTestResource()
		resource.Category = interfaces.ResourceCategoryDataset
		env.expectResource(resource)

		_, err := env.service.CreateTableRow(context.Background(), resource.ID,
			&interfaces.TableRowCreateRequest{Values: map[string]any{"kind": "test"}})

		httpErr := rowWriteTestHTTPError(t, err)
		assert.Equal(t, http.StatusBadRequest, httpErr.HTTPCode)
		assert.Equal(t, verrors.VegaBackend_Resource_InternalError_InvalidCategory, httpErr.BaseError.ErrorCode)
	})

	t.Run("propagates the permission refusal", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		env := newRowWriteTestEnv(ctrl)
		resource := rowWriteTestResource()
		refusal := rest.NewHTTPError(context.Background(), http.StatusForbidden, verrors.VegaBackend_Resource_InternalError)
		env.rs.EXPECT().CheckResourcePermission(gomock.Any(), resource.ID, interfaces.OPERATION_TYPE_DATA_WRITE).Return(refusal)

		_, err := env.service.CreateTableRow(context.Background(), resource.ID,
			&interfaces.TableRowCreateRequest{Values: map[string]any{"kind": "test"}})

		var httpErr *rest.HTTPError
		require.ErrorAs(t, err, &httpErr)
		assert.Equal(t, http.StatusForbidden, httpErr.HTTPCode)
	})
}

func TestResourceDataServiceUpdateTableRow(t *testing.T) {
	t.Run("updates one row and refreshes the local index", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		env := newRowWriteTestEnv(ctrl)
		resource := rowWriteTestIndexedResource()
		env.expectResource(resource)
		env.expectCatalog()
		store := &rowWriteTestStore{
			queryResults: [][]map[string]any{
				{{"id": int64(11), "kind": "ship"}},
				{{"id": int64(11), "kind": "test"}},
			},
			update: func(identity, patch map[string]any) (int64, error) {
				assert.Equal(t, map[string]any{"id": json.Number("11")}, identity)
				assert.Equal(t, map[string]any{"kind": "test"}, patch)
				return 1, nil
			},
		}
		env.expectConnector(store)
		env.lim.EXPECT().IndexDocuments(gomock.Any(), "index-1", gomock.Any()).
			DoAndReturn(func(_ context.Context, _ string, documents map[string]map[string]any) ([]string, error) {
				require.Len(t, documents, 1)
				for docID, document := range documents {
					assert.Equal(t, rowWriteTestDocumentID(t, int64(11)), docID)
					assert.Equal(t, "test", document["kind"])
				}
				return nil, nil
			})

		result, err := env.service.UpdateTableRow(context.Background(), resource.ID, &interfaces.TableRowUpdateRequest{
			Identity: map[string]any{"id": json.Number("11")},
			Patch:    map[string]any{"kind": "test"},
			Expected: map[string]any{"kind": "ship"},
		})

		require.NoError(t, err)
		assert.Equal(t, int64(1), result.AffectedRows)
	})

	t.Run("rejects a stale expected value without writing", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		env := newRowWriteTestEnv(ctrl)
		resource := rowWriteTestResource()
		env.expectResource(resource)
		env.expectCatalog()
		store := &rowWriteTestStore{
			queryResults: [][]map[string]any{{{"id": int64(11), "kind": "changed"}}},
		}
		env.expectConnector(store)

		_, err := env.service.UpdateTableRow(context.Background(), resource.ID, &interfaces.TableRowUpdateRequest{
			Identity: map[string]any{"id": json.Number("11")},
			Patch:    map[string]any{"kind": "test"},
			Expected: map[string]any{"kind": "ship"},
		})

		httpErr := rowWriteTestHTTPError(t, err)
		assert.Equal(t, http.StatusConflict, httpErr.HTTPCode)
		assert.Equal(t, verrors.VegaBackend_Resource_RowConflict, httpErr.BaseError.ErrorCode)
	})

	t.Run("returns 403 when the source account lacks write privilege", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		env := newRowWriteTestEnv(ctrl)
		resource := rowWriteTestResource()
		env.expectResource(resource)
		env.expectCatalog()
		cause := errors.New("Access denied for user 'app'@'10.0.0.1' to table 'ship'")
		store := &rowWriteTestStore{
			queryResults: [][]map[string]any{{{"id": int64(11), "kind": "ship"}}},
			update: func(_, _ map[string]any) (int64, error) {
				return 0, interfaces.NewSourceForbiddenError("write privilege denied (source error 1142)", cause)
			},
		}
		env.expectConnector(store)

		_, err := env.service.UpdateTableRow(context.Background(), resource.ID, &interfaces.TableRowUpdateRequest{
			Identity: map[string]any{"id": json.Number("11")},
			Patch:    map[string]any{"kind": "test"},
		})

		httpErr := rowWriteTestHTTPError(t, err)
		assert.Equal(t, http.StatusForbidden, httpErr.HTTPCode)
		assert.Equal(t, verrors.VegaBackend_Resource_SourceWriteForbidden, httpErr.BaseError.ErrorCode)
		assert.Equal(t, "write privilege denied (source error 1142)", httpErr.BaseError.ErrorDetails)
		assert.NotContains(t, httpErr.Error(), "10.0.0.1")
	})

	t.Run("returns not found when the identity matches no row", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		env := newRowWriteTestEnv(ctrl)
		resource := rowWriteTestResource()
		env.expectResource(resource)
		env.expectCatalog()
		store := &rowWriteTestStore{}
		env.expectConnector(store)

		_, err := env.service.UpdateTableRow(context.Background(), resource.ID, &interfaces.TableRowUpdateRequest{
			Identity: map[string]any{"id": json.Number("404")},
			Patch:    map[string]any{"kind": "test"},
		})

		httpErr := rowWriteTestHTTPError(t, err)
		assert.Equal(t, http.StatusNotFound, httpErr.HTTPCode)
		assert.Equal(t, verrors.VegaBackend_Resource_RowNotFound, httpErr.BaseError.ErrorCode)
	})

	t.Run("rejects an identity that matches several rows", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		env := newRowWriteTestEnv(ctrl)
		resource := rowWriteTestResource()
		resource.SchemaDefinition = []*interfaces.Property{
			{Name: "id", Type: interfaces.DataType_Integer},
			{Name: "kind", Type: interfaces.DataType_String},
		}
		resource.IndexConfig = nil
		resource.SourceMetadata = map[string]any{"primary_keys": []any{"id"}}
		env.expectResource(resource)
		env.expectCatalog()
		store := &rowWriteTestStore{queryResults: [][]map[string]any{{
			{"id": int64(11), "kind": "ship"},
			{"id": int64(11), "kind": "ship"},
		}}}
		env.expectConnector(store)

		_, err := env.service.UpdateTableRow(context.Background(), resource.ID, &interfaces.TableRowUpdateRequest{
			Identity: map[string]any{"id": json.Number("11")},
			Patch:    map[string]any{"kind": "test"},
		})

		httpErr := rowWriteTestHTTPError(t, err)
		assert.Equal(t, http.StatusConflict, httpErr.HTTPCode)
		assert.Equal(t, verrors.VegaBackend_Resource_RowConflict, httpErr.BaseError.ErrorCode)
	})

	t.Run("requires complete primary key metadata", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		env := newRowWriteTestEnv(ctrl)
		resource := rowWriteTestResource()
		resource.IndexConfig = nil
		env.expectResource(resource)

		_, err := env.service.UpdateTableRow(context.Background(), resource.ID, &interfaces.TableRowUpdateRequest{
			Identity: map[string]any{"id": json.Number("11")},
			Patch:    map[string]any{"kind": "test"},
		})

		httpErr := rowWriteTestHTTPError(t, err)
		assert.Equal(t, http.StatusBadRequest, httpErr.HTTPCode)
		assert.Equal(t, verrors.VegaBackend_Resource_RowWrite_PrimaryKeyUnavailable, httpErr.BaseError.ErrorCode)
	})

	t.Run("requires every primary key in the identity", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		env := newRowWriteTestEnv(ctrl)
		resource := rowWriteTestResource()
		env.expectResource(resource)

		_, err := env.service.UpdateTableRow(context.Background(), resource.ID, &interfaces.TableRowUpdateRequest{
			Identity: map[string]any{"name": "no key"},
			Patch:    map[string]any{"kind": "test"},
		})

		httpErr := rowWriteTestHTTPError(t, err)
		assert.Equal(t, http.StatusBadRequest, httpErr.HTTPCode)
		assert.Equal(t, verrors.VegaBackend_Resource_RowWrite_InvalidPayload, httpErr.BaseError.ErrorCode)
	})

	t.Run("rejects an update without a patch", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		env := newRowWriteTestEnv(ctrl)
		resource := rowWriteTestResource()
		env.expectResource(resource)

		_, err := env.service.UpdateTableRow(context.Background(), resource.ID, &interfaces.TableRowUpdateRequest{
			Identity: map[string]any{"id": json.Number("11")},
		})

		httpErr := rowWriteTestHTTPError(t, err)
		assert.Equal(t, http.StatusBadRequest, httpErr.HTTPCode)
		assert.Equal(t, verrors.VegaBackend_Resource_RowWrite_InvalidPayload, httpErr.BaseError.ErrorCode)
	})
}

func TestResourceDataServiceDeleteTableRow(t *testing.T) {
	t.Run("deletes one row and its local index document", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		env := newRowWriteTestEnv(ctrl)
		resource := rowWriteTestIndexedResource()
		env.expectResource(resource)
		env.expectCatalog()
		store := &rowWriteTestStore{
			queryResults: [][]map[string]any{{{"id": int64(11), "kind": "ship"}}},
			deleteRow: func(identity map[string]any) (int64, error) {
				assert.Equal(t, map[string]any{"id": json.Number("11")}, identity)
				return 1, nil
			},
		}
		env.expectConnector(store)
		env.lim.EXPECT().DeleteDocument(gomock.Any(), "index-1", rowWriteTestDocumentID(t, int64(11))).Return(nil)

		result, err := env.service.DeleteTableRow(context.Background(), resource.ID, &interfaces.TableRowDeleteRequest{
			Identity: map[string]any{"id": json.Number("11")},
		})

		require.NoError(t, err)
		assert.Equal(t, int64(1), result.AffectedRows)
	})

	t.Run("returns not found when the row disappeared", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		env := newRowWriteTestEnv(ctrl)
		resource := rowWriteTestIndexedResource()
		env.expectResource(resource)
		env.expectCatalog()
		store := &rowWriteTestStore{
			queryResults: [][]map[string]any{{{"id": int64(11), "kind": "ship"}}},
			deleteRow:    func(map[string]any) (int64, error) { return 0, nil },
		}
		env.expectConnector(store)
		env.rs.EXPECT().InternalUpdateLocalIndexState(gomock.Any(), gomock.Any(), "resource-1",
			interfaces.ResourceLocalIndexStatusStale, "index-1", "").Return(true, nil)

		_, err := env.service.DeleteTableRow(context.Background(), resource.ID, &interfaces.TableRowDeleteRequest{
			Identity: map[string]any{"id": json.Number("11")},
		})

		httpErr := rowWriteTestHTTPError(t, err)
		assert.Equal(t, http.StatusNotFound, httpErr.HTTPCode)
		assert.Equal(t, verrors.VegaBackend_Resource_RowNotFound, httpErr.BaseError.ErrorCode)
	})

	t.Run("rejects a stale expected value without deleting", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		env := newRowWriteTestEnv(ctrl)
		resource := rowWriteTestResource()
		env.expectResource(resource)
		env.expectCatalog()
		store := &rowWriteTestStore{queryResults: [][]map[string]any{{{"id": int64(11), "kind": "changed"}}}}
		env.expectConnector(store)

		_, err := env.service.DeleteTableRow(context.Background(), resource.ID, &interfaces.TableRowDeleteRequest{
			Identity: map[string]any{"id": json.Number("11")},
			Expected: map[string]any{"kind": "ship"},
		})

		httpErr := rowWriteTestHTTPError(t, err)
		assert.Equal(t, http.StatusConflict, httpErr.HTTPCode)
		assert.Equal(t, verrors.VegaBackend_Resource_RowConflict, httpErr.BaseError.ErrorCode)
	})
}

func TestExpectedValueMatches(t *testing.T) {
	datetime := func(text string) time.Time {
		parsed, err := filter_condition.ParseTemporalValue(interfaces.DataType_Datetime, text, common.ServerTimeZone())
		require.NoError(t, err)
		return parsed.(time.Time)
	}
	dateValue := time.Date(2024, 1, 2, 0, 0, 0, 0, time.UTC)

	cases := []struct {
		name     string
		property *interfaces.Property
		current  any
		expected any
		match    bool
	}{
		{name: "integer", property: &interfaces.Property{Type: interfaces.DataType_Integer}, current: int64(3), expected: json.Number("3"), match: true},
		{name: "different integer", property: &interfaces.Property{Type: interfaces.DataType_Integer}, current: int64(3), expected: json.Number("4")},
		{name: "float", property: &interfaces.Property{Type: interfaces.DataType_Float}, current: float64(1.5), expected: json.Number("1.5"), match: true},
		{name: "boolean from tinyint", property: &interfaces.Property{Type: interfaces.DataType_Boolean}, current: int64(1), expected: true, match: true},
		{name: "boolean false", property: &interfaces.Property{Type: interfaces.DataType_Boolean}, current: int64(0), expected: false, match: true},
		{name: "decimal by value", property: &interfaces.Property{Type: interfaces.DataType_Decimal}, current: "1.50", expected: json.Number("1.5"), match: true},
		{name: "date from driver", property: &interfaces.Property{Type: interfaces.DataType_Date}, current: dateValue, expected: "2024-01-02", match: true},
		{name: "datetime instant", property: &interfaces.Property{Type: interfaces.DataType_Datetime}, current: datetime("2024-01-02 10:00:00"), expected: "2024-01-02 10:00:00", match: true},
		{name: "timestamp instant", property: &interfaces.Property{Type: interfaces.DataType_Timestamp}, current: datetime("2024-01-02 10:00:00"), expected: "2024-01-02 10:00:00", match: true},
		{name: "time text", property: &interfaces.Property{Type: interfaces.DataType_Time}, current: "10:00:00", expected: "10:00:00", match: true},
		{name: "json key order", property: &interfaces.Property{Type: interfaces.DataType_Json}, current: `{"a":1,"b":2}`, expected: `{"b":2,"a":1}`, match: true},
		{name: "different json", property: &interfaces.Property{Type: interfaces.DataType_Json}, current: `{"a":1}`, expected: `{"a":2}`},
		{name: "string", property: &interfaces.Property{Type: interfaces.DataType_String}, current: "ship", expected: "ship", match: true},
		{name: "null matches null", property: &interfaces.Property{Type: interfaces.DataType_String}, current: nil, expected: nil, match: true},
		{name: "missing value does not match", property: &interfaces.Property{Type: interfaces.DataType_String}, current: nil, expected: "ship"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.match, expectedValueMatches(tc.property, tc.current, tc.expected))
		})
	}
}

// readOnlyTableStore implements TableConnector only; row writes must be rejected.
type readOnlyTableStore struct {
	interfaces.TableConnector
}

func (s *readOnlyTableStore) Connect(context.Context) error { return nil }
func (s *readOnlyTableStore) Close(context.Context) error   { return nil }
