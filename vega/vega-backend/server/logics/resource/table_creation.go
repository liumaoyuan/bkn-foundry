// Copyright openbkn.ai
//
// Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

package resource

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/openbkn-ai/bkn-foundry/comm-go/rest"

	verrors "github.com/openbkn-ai/bkn-foundry/vega/vega-backend/server/errors"
	"github.com/openbkn-ai/bkn-foundry/vega/vega-backend/server/interfaces"
	"github.com/openbkn-ai/bkn-foundry/vega/vega-backend/server/logics/connector/factory"
)

type physicalTableRef struct {
	catalogID string
	schema    string
	table     string
}

// autoPhysicalTableName derives the system-owned physical table name from a
// generated resource ID. Resource IDs are validated to be identifier-safe, so
// only the UUID separators need to be removed.
func autoPhysicalTableName(resourceID string) string {
	return "res_" + strings.ReplaceAll(strings.ToLower(resourceID), "-", "")
}

// createPhysicalTable creates the source table and returns the dialect-quoted
// source identifier stored on the resource.
func (rs *resourceService) createPhysicalTable(ctx context.Context, ref physicalTableRef,
	properties []*interfaces.Property, primaryKeys []string) (string, error) {
	catalog, err := rs.cs.InternalGetByID(ctx, ref.catalogID, true)
	if err != nil {
		return "", err
	}
	if catalog == nil {
		return "", rest.NewHTTPError(ctx, http.StatusNotFound, verrors.VegaBackend_Resource_CatalogNotFound)
	}
	if catalog.Type != interfaces.CatalogTypePhysical {
		return "", rest.NewHTTPError(ctx, http.StatusBadRequest,
			verrors.VegaBackend_Resource_TableCreate_Unsupported).
			WithErrorDetails("physical tables can only be created in physical catalogs")
	}
	if !catalog.Enabled {
		return "", rest.NewHTTPError(ctx, http.StatusConflict, verrors.VegaBackend_Catalog_IsDisabled).
			WithErrorDetails("catalog is disabled")
	}

	connector, err := rs.cf.CreateConnectorInstance(ctx, catalog.ConnectorType, catalog.ConnectorCfg)
	if err != nil {
		return "", tableConnectorCreationError(ctx, err)
	}
	defer func() { _ = connector.Close(ctx) }()

	if err := connector.Connect(ctx); err != nil {
		return "", tableSourceError(ctx, "connect to data source", err)
	}

	tableConnector, ok := connector.(interfaces.TableConnector)
	if !ok {
		return "", rest.NewHTTPError(ctx, http.StatusBadRequest,
			verrors.VegaBackend_Resource_TableCreate_Unsupported).
			WithErrorDetails(fmt.Sprintf("connector %s does not support table operations", catalog.ConnectorType))
	}
	ddlConnector, ok := connector.(interfaces.TableDDLConnector)
	if !ok {
		return "", rest.NewHTTPError(ctx, http.StatusBadRequest,
			verrors.VegaBackend_Resource_TableCreate_Unsupported).
			WithErrorDetails(fmt.Sprintf("connector %s does not support table creation", catalog.ConnectorType))
	}
	if err := ddlConnector.CreateTable(ctx, ref.schema, ref.table, properties, primaryKeys); err != nil {
		var unsupported *interfaces.UnsupportedOperationError
		if errors.As(err, &unsupported) {
			return "", rest.NewHTTPError(ctx, http.StatusBadRequest,
				verrors.VegaBackend_Resource_TableCreate_Unsupported).
				WithErrorDetails(unsupported.Error())
		}
		return "", tableSourceError(ctx, "create physical table", err)
	}

	return tableConnector.BuildSourceIdentifier(&interfaces.TableMeta{
		Database: ref.schema,
		Schema:   ref.schema,
		Name:     ref.table,
	}), nil
}

// dropPhysicalTable compensates a table created before the resource metadata
// was persisted. It is best-effort and only used on the failure path.
func (rs *resourceService) dropPhysicalTable(ctx context.Context, ref physicalTableRef) error {
	catalog, err := rs.cs.InternalGetByID(ctx, ref.catalogID, true)
	if err != nil {
		return err
	}
	if catalog == nil {
		return rest.NewHTTPError(ctx, http.StatusNotFound, verrors.VegaBackend_Resource_CatalogNotFound)
	}
	connector, err := rs.cf.CreateConnectorInstance(ctx, catalog.ConnectorType, catalog.ConnectorCfg)
	if err != nil {
		return err
	}
	defer func() { _ = connector.Close(ctx) }()
	if err := connector.Connect(ctx); err != nil {
		return err
	}
	ddlConnector, ok := connector.(interfaces.TableDDLConnector)
	if !ok {
		return fmt.Errorf("connector %s does not support table cleanup", catalog.ConnectorType)
	}
	return ddlConnector.DropTable(ctx, ref.schema, ref.table)
}

func tableConnectorCreationError(ctx context.Context, err error) error {
	if errors.Is(err, factory.ErrConnectorUnavailable) {
		return rest.NewHTTPError(ctx, http.StatusBadRequest,
			verrors.VegaBackend_Resource_TableCreate_Unsupported).WithErrorDetails(err.Error())
	}
	if errors.Is(err, factory.ErrConnectorEntitlementDenied) {
		return rest.NewHTTPError(ctx, http.StatusForbidden, verrors.VegaBackend_Connector_EntitlementDenied).
			WithErrorDetails(err.Error())
	}
	if errors.Is(err, factory.ErrConnectorDisabled) {
		return rest.NewHTTPError(ctx, http.StatusConflict, verrors.VegaBackend_Connector_Disabled).
			WithErrorDetails(err.Error())
	}
	return rest.NewHTTPError(ctx, http.StatusInternalServerError,
		verrors.VegaBackend_Resource_InternalError_CreateFailed).
		WithErrorDetails(fmt.Sprintf("failed to create connector: %v", err))
}

func tableSourceError(ctx context.Context, action string, err error) error {
	var sourceForbidden *interfaces.SourceForbiddenError
	if errors.As(err, &sourceForbidden) {
		return rest.NewHTTPError(ctx, http.StatusForbidden,
			verrors.VegaBackend_Resource_SourceWriteForbidden).WithErrorDetails(sourceForbidden.Detail)
	}
	return rest.NewHTTPError(ctx, http.StatusInternalServerError,
		verrors.VegaBackend_Resource_InternalError_CreateFailed).
		WithErrorDetails(fmt.Sprintf("failed to %s: %v", action, err))
}
