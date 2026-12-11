// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

// Package catalog_ddl provides structured database DDL for physical catalogs.
// It intentionally accepts definitions rather than SQL text: identifiers,
// types, defaults and destructive confirmations are validated here, and
// connectors only render the closed set of accepted operations.
package catalog_ddl

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"

	"github.com/openbkn-ai/bkn-foundry/comm-go/logger"
	"github.com/openbkn-ai/bkn-foundry/comm-go/otel/otellog"
	"github.com/openbkn-ai/bkn-foundry/comm-go/rest"

	"github.com/openbkn-ai/bkn-foundry/vega/vega-backend/server/common"
	verrors "github.com/openbkn-ai/bkn-foundry/vega/vega-backend/server/errors"
	"github.com/openbkn-ai/bkn-foundry/vega/vega-backend/server/interfaces"
	"github.com/openbkn-ai/bkn-foundry/vega/vega-backend/server/logics/catalog"
	"github.com/openbkn-ai/bkn-foundry/vega/vega-backend/server/logics/connector/factory"
	"github.com/openbkn-ai/bkn-foundry/vega/vega-backend/server/logics/discover_task"
)

var (
	ddlServiceOnce sync.Once
	ddlService     interfaces.CatalogDDLService
)

type catalogDDLService struct {
	appSetting *common.AppSetting
	cs         interfaces.CatalogService
	cf         interfaces.ConnectorFactory
	dts        interfaces.DiscoverTaskService
}

// NewCatalogDDLService creates or returns the singleton CatalogDDLService.
func NewCatalogDDLService(appSetting *common.AppSetting) interfaces.CatalogDDLService {
	ddlServiceOnce.Do(func() {
		ddlService = &catalogDDLService{
			appSetting: appSetting,
			cs:         catalog.NewCatalogService(appSetting),
			cf:         factory.NewConnectorFactory(appSetting),
			dts:        discover_task.NewDiscoverTaskService(appSetting),
		}
	})
	return ddlService
}

// CreateNamespace creates a database (MariaDB/MySQL) or schema (PostgreSQL).
// Namespace-level changes need both catalog modify and resource-manage rights
// because they add or remove a whole data scope.
func (s *catalogDDLService) CreateNamespace(ctx context.Context, catalogID string,
	request *interfaces.CatalogDDLNamespaceCreateRequest) (*interfaces.CatalogDDLResult, error) {
	namespace, err := validateDDLNamespaceRequest(request)
	if err != nil {
		return nil, catalogDDLHTTPError(ctx, err)
	}

	connector, ddl, err := s.ddlConnector(ctx, catalogID, []string{
		interfaces.OPERATION_TYPE_MODIFY, interfaces.OPERATION_TYPE_RESOURCE_MANAGE,
	})
	if err != nil {
		return nil, err
	}
	defer closeDDLConnector(ctx, connector)

	if err := ddl.CreateNamespace(ctx, namespace, request.IfNotExists); err != nil {
		otellog.LogError(ctx, "Create catalog namespace failed", err)
		return nil, catalogDDLHTTPError(ctx, err)
	}
	return s.finish(ctx, catalogID, &interfaces.CatalogDDLResult{
		CatalogID:  catalogID,
		ObjectType: interfaces.CatalogDDLObjectNamespace,
		Namespace:  namespace,
	}), nil
}

// DropNamespace drops a database or schema after exact-name confirmation.
func (s *catalogDDLService) DropNamespace(ctx context.Context, catalogID string,
	request *interfaces.CatalogDDLNamespaceDropRequest) (*interfaces.CatalogDDLResult, error) {
	if request == nil {
		return nil, catalogDDLHTTPError(ctx, interfaces.NewCatalogDDLError(
			interfaces.CatalogDDLInvalidNamespace, "", "", "request body is required", nil))
	}
	namespace, err := validateDDLNamespaceName(request.Namespace)
	if err != nil {
		return nil, catalogDDLHTTPError(ctx, err)
	}
	if err := confirmDDLTarget("namespace", namespace, request.ConfirmName, namespace); err != nil {
		return nil, catalogDDLHTTPError(ctx, err)
	}

	connector, ddl, err := s.ddlConnector(ctx, catalogID, []string{
		interfaces.OPERATION_TYPE_MODIFY, interfaces.OPERATION_TYPE_RESOURCE_MANAGE,
	})
	if err != nil {
		return nil, err
	}
	defer closeDDLConnector(ctx, connector)

	if err := ddl.DropNamespace(ctx, namespace); err != nil {
		otellog.LogError(ctx, "Drop catalog namespace failed", err)
		return nil, catalogDDLHTTPError(ctx, err)
	}
	return s.finish(ctx, catalogID, &interfaces.CatalogDDLResult{
		CatalogID:  catalogID,
		ObjectType: interfaces.CatalogDDLObjectNamespace,
		Namespace:  namespace,
	}), nil
}

// CreateTable creates a table from validated definitions.
func (s *catalogDDLService) CreateTable(ctx context.Context, catalogID string,
	request *interfaces.CatalogDDLTableCreateRequest) (*interfaces.CatalogDDLResult, error) {
	definition, err := buildDDLTableDefinition(request)
	if err != nil {
		return nil, catalogDDLHTTPError(ctx, err)
	}

	connector, ddl, err := s.ddlConnector(ctx, catalogID, []string{
		interfaces.OPERATION_TYPE_RESOURCE_MANAGE,
	})
	if err != nil {
		return nil, err
	}
	defer closeDDLConnector(ctx, connector)

	if err := ddl.CreateTable(ctx, definition, request.IfNotExists); err != nil {
		otellog.LogError(ctx, "Create catalog table failed", err)
		return nil, catalogDDLHTTPError(ctx, err)
	}
	return s.finish(ctx, catalogID, &interfaces.CatalogDDLResult{
		CatalogID:  catalogID,
		ObjectType: interfaces.CatalogDDLObjectTable,
		Namespace:  definition.Namespace,
		Table:      definition.Name,
	}), nil
}

// DropTable drops a table after exact-name confirmation.
func (s *catalogDDLService) DropTable(ctx context.Context, catalogID string,
	request *interfaces.CatalogDDLTableDropRequest) (*interfaces.CatalogDDLResult, error) {
	if request == nil {
		return nil, catalogDDLHTTPError(ctx, interfaces.NewCatalogDDLError(
			interfaces.CatalogDDLInvalidTable, "", "", "request body is required", nil))
	}
	namespace, err := validateDDLNamespaceName(request.Namespace)
	if err != nil {
		return nil, catalogDDLHTTPError(ctx, err)
	}
	table, err := validateDDLTableName(request.Name)
	if err != nil {
		return nil, catalogDDLHTTPError(ctx, err)
	}
	if err := confirmDDLTarget("table", table, request.ConfirmName, table); err != nil {
		return nil, catalogDDLHTTPError(ctx, err)
	}

	connector, ddl, err := s.ddlConnector(ctx, catalogID, []string{
		interfaces.OPERATION_TYPE_RESOURCE_MANAGE,
	})
	if err != nil {
		return nil, err
	}
	defer closeDDLConnector(ctx, connector)

	if err := ddl.DropTable(ctx, namespace, table); err != nil {
		otellog.LogError(ctx, "Drop catalog table failed", err)
		return nil, catalogDDLHTTPError(ctx, err)
	}
	return s.finish(ctx, catalogID, &interfaces.CatalogDDLResult{
		CatalogID:  catalogID,
		ObjectType: interfaces.CatalogDDLObjectTable,
		Namespace:  namespace,
		Table:      table,
	}), nil
}

// AddColumn appends one column to an existing table.
func (s *catalogDDLService) AddColumn(ctx context.Context, catalogID string,
	request *interfaces.CatalogDDLColumnAddRequest) (*interfaces.CatalogDDLResult, error) {
	if request == nil {
		return nil, catalogDDLHTTPError(ctx, interfaces.NewCatalogDDLError(
			interfaces.CatalogDDLInvalidColumn, "", "", "request body is required", nil))
	}
	namespace, err := validateDDLNamespaceName(request.Namespace)
	if err != nil {
		return nil, catalogDDLHTTPError(ctx, err)
	}
	table, err := validateDDLTableName(request.Table)
	if err != nil {
		return nil, catalogDDLHTTPError(ctx, err)
	}
	column, err := buildDDLColumnDefinition(request.Column, table, false)
	if err != nil {
		return nil, catalogDDLHTTPError(ctx, err)
	}

	connector, ddl, err := s.ddlConnector(ctx, catalogID, []string{
		interfaces.OPERATION_TYPE_RESOURCE_MANAGE,
	})
	if err != nil {
		return nil, err
	}
	defer closeDDLConnector(ctx, connector)

	if err := ddl.AddColumn(ctx, namespace, table, column); err != nil {
		otellog.LogError(ctx, "Add catalog table column failed", err)
		return nil, catalogDDLHTTPError(ctx, err)
	}
	return s.finish(ctx, catalogID, &interfaces.CatalogDDLResult{
		CatalogID:  catalogID,
		ObjectType: interfaces.CatalogDDLObjectTable,
		Namespace:  namespace,
		Table:      table,
		Column:     column.Name,
	}), nil
}

// finish queues a full-sync discovery task so the catalog metadata reflects the
// schema change. A task-creation failure never reports the DDL as failed: the
// change is already applied and cannot be rolled back safely.
func (s *catalogDDLService) finish(ctx context.Context, catalogID string,
	result *interfaces.CatalogDDLResult,
) *interfaces.CatalogDDLResult {
	taskID, err := s.dts.InternalCreate(ctx, &interfaces.CreateDiscoverTaskRequest{
		CatalogID:   catalogID,
		TriggerType: interfaces.DiscoverTaskTriggerManual,
		Strategy:    interfaces.DiscoverStrategyFullSync,
	})
	if err != nil {
		logger.Warnf("Create discover task after catalog DDL failed, catalogID: %s, error: %v", catalogID, err)
		result.Warning = "The change was applied, but the metadata synchronization task could not be created."
		return result
	}
	result.DiscoverTaskID = taskID
	return result
}

// ddlConnector authorizes the catalog operation, loads connection settings and
// returns a connected connector with DDL capability. The caller owns closing
// the returned connector.
func (s *catalogDDLService) ddlConnector(ctx context.Context, catalogID string,
	operations []string,
) (interfaces.Connector, interfaces.TableDDLConnector, error) {
	catalogID = strings.TrimSpace(catalogID)
	if catalogID == "" {
		return nil, nil, rest.NewHTTPError(ctx, http.StatusBadRequest, verrors.VegaBackend_InvalidParameter_ID).
			WithErrorDetails("catalog id is required")
	}

	allowed, _, err := s.cs.CheckCatalogPermission(ctx, catalogID, operations, false)
	if err != nil {
		return nil, nil, err
	}
	if !allowed {
		return nil, nil, rest.NewHTTPError(ctx, http.StatusForbidden, rest.PublicError_Forbidden)
	}

	catalogData, err := s.cs.InternalGetByID(ctx, catalogID, true)
	if err != nil {
		otellog.LogError(ctx, "Get catalog for DDL failed", err)
		return nil, nil, rest.NewHTTPError(ctx, http.StatusInternalServerError,
			verrors.VegaBackend_Catalog_InternalError_GetFailed).
			WithErrorDetails(fmt.Sprintf("failed to get catalog: %v", err))
	}
	if catalogData == nil {
		return nil, nil, rest.NewHTTPError(ctx, http.StatusNotFound, verrors.VegaBackend_Catalog_NotFound)
	}
	if catalogData.Builtin {
		return nil, nil, rest.NewHTTPError(ctx, http.StatusForbidden, rest.PublicError_Forbidden).
			WithErrorDetails("built-in catalogs are restricted to the built-in administrator")
	}
	if catalogData.Type != interfaces.CatalogTypePhysical {
		return nil, nil, rest.NewHTTPError(ctx, http.StatusBadRequest,
			verrors.VegaBackend_Catalog_InvalidParameter_Type).
			WithErrorDetails("DDL only supports physical catalogs")
	}
	if !catalogData.Enabled {
		return nil, nil, rest.NewHTTPError(ctx, http.StatusConflict, verrors.VegaBackend_Catalog_IsDisabled).
			WithErrorDetails("catalog is disabled")
	}

	connector, err := s.cf.CreateConnectorInstance(ctx, catalogData.ConnectorType, catalogData.ConnectorCfg)
	if err != nil {
		otellog.LogError(ctx, "Create connector for DDL failed", err)
		return nil, nil, ddlConnectorCreationError(ctx, err)
	}
	if err := connector.Connect(ctx); err != nil {
		_ = connector.Close(ctx)
		otellog.LogError(ctx, "Connect DDL connector failed", err)
		var sourceForbidden *interfaces.SourceForbiddenError
		if errors.As(err, &sourceForbidden) {
			return nil, nil, rest.NewHTTPError(ctx, http.StatusForbidden,
				verrors.VegaBackend_CatalogDDL_SourceForbidden).
				WithErrorDetails(sourceForbidden.Detail)
		}
		return nil, nil, rest.NewHTTPError(ctx, http.StatusInternalServerError,
			verrors.VegaBackend_CatalogDDL_InternalError).
			WithErrorDetails(fmt.Sprintf("failed to connect to data source: %v", err))
	}

	ddl, ok := connector.(interfaces.TableDDLConnector)
	if !ok {
		_ = connector.Close(ctx)
		return nil, nil, rest.NewHTTPError(ctx, http.StatusBadRequest,
			verrors.VegaBackend_CatalogDDL_UnsupportedConnector).
			WithErrorDetails(fmt.Sprintf("connector %s does not support DDL", catalogData.ConnectorType))
	}
	return connector, ddl, nil
}

func closeDDLConnector(ctx context.Context, connector interfaces.Connector) {
	if connector == nil {
		return
	}
	if err := connector.Close(ctx); err != nil {
		logger.Warnf("Close DDL connector failed: %v", err)
	}
}

// ddlConnectorCreationError mirrors the row-write path so entitlement and
// disabled-connector failures keep their existing status codes.
func ddlConnectorCreationError(ctx context.Context, err error) error {
	if errors.Is(err, factory.ErrConnectorEntitlementDenied) {
		return rest.NewHTTPError(ctx, http.StatusForbidden,
			verrors.VegaBackend_Connector_EntitlementDenied).WithErrorDetails(err.Error())
	}
	if errors.Is(err, factory.ErrConnectorDisabled) {
		return rest.NewHTTPError(ctx, http.StatusConflict,
			verrors.VegaBackend_Connector_Disabled).WithErrorDetails(err.Error())
	}
	return rest.NewHTTPError(ctx, http.StatusInternalServerError,
		verrors.VegaBackend_CatalogDDL_InternalError).
		WithErrorDetails(fmt.Sprintf("failed to create connector: %v", err))
}

// catalogDDLHTTPError maps typed DDL and source failures to stable HTTP errors.
func catalogDDLHTTPError(ctx context.Context, err error) error {
	var httpErr *rest.HTTPError
	if errors.As(err, &httpErr) {
		return httpErr
	}

	var ddlErr *interfaces.CatalogDDLError
	if errors.As(err, &ddlErr) {
		code := verrors.VegaBackend_CatalogDDL_InvalidParameter
		switch ddlErr.Reason {
		case interfaces.CatalogDDLInvalidNamespace:
			code = verrors.VegaBackend_CatalogDDL_InvalidParameter_Namespace
		case interfaces.CatalogDDLInvalidTable:
			code = verrors.VegaBackend_CatalogDDL_InvalidParameter_Table
		case interfaces.CatalogDDLInvalidColumn:
			code = verrors.VegaBackend_CatalogDDL_InvalidParameter_Column
		case interfaces.CatalogDDLUnsupportedType:
			code = verrors.VegaBackend_CatalogDDL_InvalidParameter_Type
		case interfaces.CatalogDDLConfirmMismatch:
			code = verrors.VegaBackend_CatalogDDL_InvalidParameter_ConfirmName
		case interfaces.CatalogDDLTargetNotAllowed:
			code = verrors.VegaBackend_CatalogDDL_InvalidParameter_Target
		case interfaces.CatalogDDLUnsupportedConnector:
			return rest.NewHTTPError(ctx, http.StatusBadRequest,
				verrors.VegaBackend_CatalogDDL_UnsupportedConnector).
				WithErrorDetails(ddlErr.Error())
		}
		return rest.NewHTTPError(ctx, http.StatusBadRequest, code).WithErrorDetails(ddlErr.Error())
	}

	var sourceForbidden *interfaces.SourceForbiddenError
	if errors.As(err, &sourceForbidden) {
		return rest.NewHTTPError(ctx, http.StatusForbidden,
			verrors.VegaBackend_CatalogDDL_SourceForbidden).
			WithErrorDetails(sourceForbidden.Detail)
	}
	return rest.NewHTTPError(ctx, http.StatusInternalServerError,
		verrors.VegaBackend_CatalogDDL_InternalError).WithErrorDetails(err.Error())
}
