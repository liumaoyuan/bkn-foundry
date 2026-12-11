// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package catalog_ddl

import (
	"context"
	"errors"
	"net/http"
	"testing"

	"github.com/openbkn-ai/bkn-foundry/comm-go/rest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	verrors "github.com/openbkn-ai/bkn-foundry/vega/vega-backend/server/errors"
	"github.com/openbkn-ai/bkn-foundry/vega/vega-backend/server/interfaces"
	mock_interfaces "github.com/openbkn-ai/bkn-foundry/vega/vega-backend/server/interfaces/mock"
)

// fakeDDLConnector embeds the table connector contract so the test only needs
// to implement the DDL and lifecycle methods the service actually calls.
type fakeDDLConnector struct {
	interfaces.TableConnector

	connectErr         error
	createNamespaceErr error
	createTableErr     error

	connected            bool
	closed               bool
	createdNamespace     string
	createdTable         *interfaces.DDLTableDefinition
	namespaceIfNotExists bool
}

func (f *fakeDDLConnector) Connect(context.Context) error {
	if f.connectErr != nil {
		return f.connectErr
	}
	f.connected = true
	return nil
}

func (f *fakeDDLConnector) Close(context.Context) error {
	f.closed = true
	f.connected = false
	return nil
}

func (f *fakeDDLConnector) CreateNamespace(_ context.Context, namespace string, ifNotExists bool) error {
	f.createdNamespace = namespace
	f.namespaceIfNotExists = ifNotExists
	return f.createNamespaceErr
}

func (f *fakeDDLConnector) DropNamespace(context.Context, string) error { return nil }

func (f *fakeDDLConnector) CreateTable(_ context.Context, table *interfaces.DDLTableDefinition,
	_ bool,
) error {
	f.createdTable = table
	return f.createTableErr
}

func (f *fakeDDLConnector) DropTable(context.Context, string, string) error { return nil }

func (f *fakeDDLConnector) AddColumn(context.Context, string, string,
	*interfaces.DDLColumnDefinition,
) error {
	return nil
}

type ddlServiceMocks struct {
	service *catalogDDLService
	cs      *mock_interfaces.MockCatalogService
	cf      *mock_interfaces.MockConnectorFactory
	dts     *mock_interfaces.MockDiscoverTaskService
}

func newDDLServiceMocks(t *testing.T) ddlServiceMocks {
	t.Helper()
	ctrl := gomock.NewController(t)
	mocks := ddlServiceMocks{
		cs:  mock_interfaces.NewMockCatalogService(ctrl),
		cf:  mock_interfaces.NewMockConnectorFactory(ctrl),
		dts: mock_interfaces.NewMockDiscoverTaskService(ctrl),
	}
	mocks.service = &catalogDDLService{cs: mocks.cs, cf: mocks.cf, dts: mocks.dts}
	return mocks
}

func expectAllowedPhysicalCatalog(mocks ddlServiceMocks) {
	mocks.cs.EXPECT().CheckCatalogPermission(gomock.Any(), "catalog-1", gomock.Any(), false).
		Return(true, nil, nil)
	mocks.cs.EXPECT().InternalGetByID(gomock.Any(), "catalog-1", true).
		Return(&interfaces.Catalog{
			ID:            "catalog-1",
			Type:          interfaces.CatalogTypePhysical,
			Enabled:       true,
			ConnectorType: interfaces.ConnectorTypeMariaDB,
		}, nil)
}

func validTableRequest() *interfaces.CatalogDDLTableCreateRequest {
	nullable := false
	return &interfaces.CatalogDDLTableCreateRequest{
		Namespace: "shop",
		Name:      "orders",
		Columns: []*interfaces.CatalogDDLColumnRequest{
			{Name: "id", Type: interfaces.DataType_LargeInteger, Nullable: &nullable,
				PrimaryKey: true, AutoIncrement: true},
			{Name: "amount", Type: interfaces.DataType_Decimal, Precision: 12, Scale: 2},
		},
	}
}

func requireHTTPErrorCode(t *testing.T, err error, status int, code string) {
	t.Helper()
	var httpErr *rest.HTTPError
	require.ErrorAs(t, err, &httpErr)
	assert.Equal(t, status, httpErr.HTTPCode)
	assert.Equal(t, code, httpErr.BaseError.ErrorCode)
}

func TestCatalogDDLServiceCreateTable(t *testing.T) {
	t.Run("creates table and queues full sync", func(t *testing.T) {
		mocks := newDDLServiceMocks(t)
		expectAllowedPhysicalCatalog(mocks)
		connector := &fakeDDLConnector{}
		mocks.cf.EXPECT().CreateConnectorInstance(gomock.Any(), interfaces.ConnectorTypeMariaDB, gomock.Any()).
			Return(connector, nil)
		mocks.dts.EXPECT().InternalCreate(gomock.Any(), &interfaces.CreateDiscoverTaskRequest{
			CatalogID:   "catalog-1",
			TriggerType: interfaces.DiscoverTaskTriggerManual,
			Strategy:    interfaces.DiscoverStrategyFullSync,
		}).Return("task-1", nil)

		result, err := mocks.service.CreateTable(context.Background(), "catalog-1", validTableRequest())
		require.NoError(t, err)

		require.NotNil(t, result)
		assert.Equal(t, "catalog-1", result.CatalogID)
		assert.Equal(t, interfaces.CatalogDDLObjectTable, result.ObjectType)
		assert.Equal(t, "shop", result.Namespace)
		assert.Equal(t, "orders", result.Table)
		assert.Equal(t, "task-1", result.DiscoverTaskID)
		assert.Empty(t, result.Warning)

		require.NotNil(t, connector.createdTable)
		assert.Equal(t, "shop", connector.createdTable.Namespace)
		require.Len(t, connector.createdTable.Columns, 2)
		assert.True(t, connector.createdTable.Columns[0].AutoIncrement)
		assert.False(t, connector.createdTable.Columns[0].Nullable)
		assert.Equal(t, 12, connector.createdTable.Columns[1].Precision)
		assert.Equal(t, 2, connector.createdTable.Columns[1].Scale)
		assert.True(t, connector.closed)
	})

	t.Run("reports warning when sync task cannot be queued", func(t *testing.T) {
		mocks := newDDLServiceMocks(t)
		expectAllowedPhysicalCatalog(mocks)
		connector := &fakeDDLConnector{}
		mocks.cf.EXPECT().CreateConnectorInstance(gomock.Any(), interfaces.ConnectorTypeMariaDB, gomock.Any()).
			Return(connector, nil)
		mocks.dts.EXPECT().InternalCreate(gomock.Any(), gomock.Any()).
			Return("", errors.New("queue down"))

		result, err := mocks.service.CreateTable(context.Background(), "catalog-1", validTableRequest())
		require.NoError(t, err)
		assert.Empty(t, result.DiscoverTaskID)
		assert.NotEmpty(t, result.Warning)
	})

	t.Run("rejects invalid column before touching the catalog", func(t *testing.T) {
		mocks := newDDLServiceMocks(t)
		request := validTableRequest()
		request.Columns[1].Type = "hstore"

		_, err := mocks.service.CreateTable(context.Background(), "catalog-1", request)
		requireHTTPErrorCode(t, err, http.StatusBadRequest,
			verrors.VegaBackend_CatalogDDL_InvalidParameter_Type)
	})

	t.Run("maps connector refusal to HTTP error", func(t *testing.T) {
		mocks := newDDLServiceMocks(t)
		expectAllowedPhysicalCatalog(mocks)
		connector := &fakeDDLConnector{
			createTableErr: interfaces.NewCatalogDDLError(interfaces.CatalogDDLTargetNotAllowed,
				"namespace", "namespace", "system database cannot be modified", nil),
		}
		mocks.cf.EXPECT().CreateConnectorInstance(gomock.Any(), interfaces.ConnectorTypeMariaDB, gomock.Any()).
			Return(connector, nil)

		_, err := mocks.service.CreateTable(context.Background(), "catalog-1", validTableRequest())
		requireHTTPErrorCode(t, err, http.StatusBadRequest,
			verrors.VegaBackend_CatalogDDL_InvalidParameter_Target)
	})
}

func TestCatalogDDLServiceDropTable(t *testing.T) {
	t.Run("requires exact confirm name", func(t *testing.T) {
		mocks := newDDLServiceMocks(t)

		_, err := mocks.service.DropTable(context.Background(), "catalog-1",
			&interfaces.CatalogDDLTableDropRequest{
				Namespace: "shop", Name: "orders", ConfirmName: "order",
			})
		requireHTTPErrorCode(t, err, http.StatusBadRequest,
			verrors.VegaBackend_CatalogDDL_InvalidParameter_ConfirmName)
	})

	t.Run("drops table after authorization", func(t *testing.T) {
		mocks := newDDLServiceMocks(t)
		expectAllowedPhysicalCatalog(mocks)
		connector := &fakeDDLConnector{}
		mocks.cf.EXPECT().CreateConnectorInstance(gomock.Any(), interfaces.ConnectorTypeMariaDB, gomock.Any()).
			Return(connector, nil)
		mocks.dts.EXPECT().InternalCreate(gomock.Any(), gomock.Any()).Return("task-2", nil)

		result, err := mocks.service.DropTable(context.Background(), "catalog-1",
			&interfaces.CatalogDDLTableDropRequest{
				Namespace: "shop", Name: "orders", ConfirmName: "orders",
			})
		require.NoError(t, err)
		assert.Equal(t, "orders", result.Table)
		assert.Equal(t, "task-2", result.DiscoverTaskID)
	})
}

func TestCatalogDDLServiceCreateNamespace(t *testing.T) {
	t.Run("rejects built-in catalog", func(t *testing.T) {
		mocks := newDDLServiceMocks(t)
		mocks.cs.EXPECT().CheckCatalogPermission(gomock.Any(), "catalog-1", gomock.Any(), false).
			Return(true, nil, nil)
		mocks.cs.EXPECT().InternalGetByID(gomock.Any(), "catalog-1", true).
			Return(&interfaces.Catalog{ID: "catalog-1", Builtin: true,
				Type: interfaces.CatalogTypePhysical, Enabled: true}, nil)

		_, err := mocks.service.CreateNamespace(context.Background(), "catalog-1",
			&interfaces.CatalogDDLNamespaceCreateRequest{Namespace: "shop"})
		requireHTTPErrorCode(t, err, http.StatusForbidden, rest.PublicError_Forbidden)
	})

	t.Run("rejects non-physical catalog", func(t *testing.T) {
		mocks := newDDLServiceMocks(t)
		mocks.cs.EXPECT().CheckCatalogPermission(gomock.Any(), "catalog-1", gomock.Any(), false).
			Return(true, nil, nil)
		mocks.cs.EXPECT().InternalGetByID(gomock.Any(), "catalog-1", true).
			Return(&interfaces.Catalog{ID: "catalog-1", Type: interfaces.CatalogTypeLogical,
				Enabled: true}, nil)

		_, err := mocks.service.CreateNamespace(context.Background(), "catalog-1",
			&interfaces.CatalogDDLNamespaceCreateRequest{Namespace: "shop"})
		requireHTTPErrorCode(t, err, http.StatusBadRequest,
			verrors.VegaBackend_Catalog_InvalidParameter_Type)
	})

	t.Run("rejects disabled catalog", func(t *testing.T) {
		mocks := newDDLServiceMocks(t)
		mocks.cs.EXPECT().CheckCatalogPermission(gomock.Any(), "catalog-1", gomock.Any(), false).
			Return(true, nil, nil)
		mocks.cs.EXPECT().InternalGetByID(gomock.Any(), "catalog-1", true).
			Return(&interfaces.Catalog{ID: "catalog-1", Type: interfaces.CatalogTypePhysical,
				Enabled: false}, nil)

		_, err := mocks.service.CreateNamespace(context.Background(), "catalog-1",
			&interfaces.CatalogDDLNamespaceCreateRequest{Namespace: "shop"})
		requireHTTPErrorCode(t, err, http.StatusConflict, verrors.VegaBackend_Catalog_IsDisabled)
	})

	t.Run("denied permission never loads the catalog", func(t *testing.T) {
		mocks := newDDLServiceMocks(t)
		mocks.cs.EXPECT().CheckCatalogPermission(gomock.Any(), "catalog-1", gomock.Any(), false).
			Return(false, nil, nil)

		_, err := mocks.service.CreateNamespace(context.Background(), "catalog-1",
			&interfaces.CatalogDDLNamespaceCreateRequest{Namespace: "shop"})
		requireHTTPErrorCode(t, err, http.StatusForbidden, rest.PublicError_Forbidden)
	})

	t.Run("creates namespace and reports connector forbidden", func(t *testing.T) {
		mocks := newDDLServiceMocks(t)
		expectAllowedPhysicalCatalog(mocks)
		connector := &fakeDDLConnector{
			createNamespaceErr: &interfaces.SourceForbiddenError{
				Detail: "create namespace privilege denied (source error 1044)",
			},
		}
		mocks.cf.EXPECT().CreateConnectorInstance(gomock.Any(), interfaces.ConnectorTypeMariaDB, gomock.Any()).
			Return(connector, nil)

		_, err := mocks.service.CreateNamespace(context.Background(), "catalog-1",
			&interfaces.CatalogDDLNamespaceCreateRequest{Namespace: "shop", IfNotExists: true})
		requireHTTPErrorCode(t, err, http.StatusForbidden,
			verrors.VegaBackend_CatalogDDL_SourceForbidden)
		assert.True(t, connector.closed)
	})
}

func TestCatalogDDLServiceConnectorSelection(t *testing.T) {
	t.Run("rejects connector without DDL capability", func(t *testing.T) {
		mocks := newDDLServiceMocks(t)
		expectAllowedPhysicalCatalog(mocks)
		mocks.cf.EXPECT().CreateConnectorInstance(gomock.Any(), interfaces.ConnectorTypeMariaDB, gomock.Any()).
			Return(&fakeNonDDLConnector{}, nil)

		_, err := mocks.service.CreateTable(context.Background(), "catalog-1", validTableRequest())
		requireHTTPErrorCode(t, err, http.StatusBadRequest,
			verrors.VegaBackend_CatalogDDL_UnsupportedConnector)
	})

	t.Run("maps connect refusal to forbidden", func(t *testing.T) {
		mocks := newDDLServiceMocks(t)
		expectAllowedPhysicalCatalog(mocks)
		connector := &fakeDDLConnector{
			connectErr: &interfaces.SourceForbiddenError{Detail: "connect privilege denied"},
		}
		mocks.cf.EXPECT().CreateConnectorInstance(gomock.Any(), interfaces.ConnectorTypeMariaDB, gomock.Any()).
			Return(connector, nil)

		_, err := mocks.service.CreateTable(context.Background(), "catalog-1", validTableRequest())
		requireHTTPErrorCode(t, err, http.StatusForbidden,
			verrors.VegaBackend_CatalogDDL_SourceForbidden)
		assert.True(t, connector.closed)
	})
}

// fakeNonDDLConnector implements only the base Connector contract.
type fakeNonDDLConnector struct {
	interfaces.Connector
	closed bool
}

func (f *fakeNonDDLConnector) Connect(context.Context) error { return nil }
func (f *fakeNonDDLConnector) Close(context.Context) error   { f.closed = true; return nil }
