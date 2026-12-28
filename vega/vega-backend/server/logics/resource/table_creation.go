// Copyright openbkn.ai
//
// Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

package resource

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"regexp"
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
	comment   string
	names     []string
}

// autoPhysicalTableName derives the system-owned physical table name from a
// generated resource ID. Resource IDs are validated to be identifier-safe, so
// only the UUID separators need to be removed.
func autoPhysicalTableName(resourceID string) string {
	return "res_" + strings.ReplaceAll(strings.ToLower(resourceID), "-", "")
}

var (
	invalidTableCode = regexp.MustCompile("[^a-z0-9]+")
	generatedModelID = regexp.MustCompile("^(ot_|rt_)?[a-f0-9]{32}$")
	regexpResourceKey = regexp.MustCompile("^[0-9a-f]{32}$")
)

// Derive every allowed identifier from server-owned metadata. UUIDv7's low
// bits vary even for tables provisioned in the same millisecond.
func physicalTableNames(id, owner string) []string {
	if owner == "" {
		return []string{autoPhysicalTableName(id)}
	}
	prefix, fallback := "o_", "object"
	if strings.HasPrefix(owner, "relation:") {
		prefix, fallback = "r_", "relation"
		owner = strings.TrimPrefix(owner, "relation:")
	}
	code := strings.Trim(invalidTableCode.ReplaceAllString(strings.ToLower(owner), "_"), "_")
	if code == "" || generatedModelID.MatchString(strings.ReplaceAll(strings.ToLower(owner), "-", "")) {
		code = fallback
	}
	key := strings.ReplaceAll(strings.ToLower(id), "-", "")
	if !regexpResourceKey.MatchString(key) {
		return nil
	}
	names := make([]string, 0, 4)
	for _, size := range []int{12, 16, 24, 32} {
		stem := strings.TrimRight(code[:min(len(code), 63-len(prefix)-1-size)], "_")
		names = append(names, prefix+stem+"_"+key[len(key)-size:])
	}
	return names
}

// createPhysicalTable creates the source table and returns the dialect-quoted
// source identifier stored on the resource.
func (rs *resourceService) createPhysicalTable(ctx context.Context, ref *physicalTableRef,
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
	if len(ref.names) == 0 {
		return "", unsupportedResourceUpdateError(ctx, "missing physical table identifier")
	}
	for _, name := range ref.names {
		ref.table = name
		if creator, ok := connector.(interfaces.ObjectTableCreator); ok && ref.comment != "" {
			err = creator.CreateObjectTable(ctx, ref.schema, name, properties, primaryKeys, ref.comment)
		} else {
			err = ddlConnector.CreateTable(ctx, ref.schema, name, properties, primaryKeys)
		}
		if !errors.Is(err, interfaces.ErrTableExists) {
			break
		}
	}
	if err != nil {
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

const (
	ownerNetwork = "bkn_owner_kn_id"
	ownerObject  = "bkn_owner_object_type_id"
)

// Only the internal object mutation can supply ObjectSync. Construct the full
// request from the current resource so tags, features and unmapped fields survive.
func (rs *resourceService) prepareObjectSync(ctx context.Context, current *interfaces.Resource, req *interfaces.ResourceRequest) ([]*interfaces.Property, error) {
	change := req.ObjectSync
	if current.Category != interfaces.ResourceCategoryTable || current.Builtin || !current.Enabled || current.Schema == "" ||
		change.Network == "" || change.Object == "" || current.SourceMetadata[ownerNetwork] != change.Network || current.SourceMetadata[ownerObject] != change.Object {
		return nil, unsupportedResourceUpdateError(ctx, "resource is not an enabled table owned by this object type")
	}
	if current.UpdateTime != req.ExpectedUpdateTime {
		return nil, rest.NewHTTPError(ctx, http.StatusConflict, verrors.VegaBackend_Resource_UpdateConflict)
	}
	allowed, _, err := rs.cs.CheckCatalogPermission(ctx, current.CatalogID, []string{interfaces.OPERATION_TYPE_RESOURCE_MANAGE}, true)
	if err != nil {
		return nil, err
	}
	if !allowed {
		return nil, rest.NewHTTPError(ctx, http.StatusForbidden, rest.PublicError_Forbidden)
	}
	req.Category, req.CatalogID, req.Enabled = current.Category, current.CatalogID, current.Enabled
	req.Name, req.Description, req.Tags = current.Name, current.Description, current.Tags
	if change.Name != nil {
		req.Name = *change.Name
	}
	if change.Description != nil {
		req.Description = *change.Description
	}
	if len(change.Fields) == 0 {
		return nil, nil
	}
	fields := make(map[string]*interfaces.Property)
	for _, p := range current.SchemaDefinition {
		if p == nil {
			return nil, unsupportedResourceUpdateError(ctx, "invalid resource schema")
		}
		copyField := *p
		fields[p.Name] = &copyField
		req.SchemaDefinition = append(req.SchemaDefinition, &copyField)
	}
	var additions []*interfaces.Property
	seen := map[string]bool{}
	for _, patch := range change.Fields {
		if strings.TrimSpace(patch.Name) == "" || seen[patch.Name] || patch.Type == "" {
			return nil, unsupportedResourceUpdateError(ctx, "invalid or duplicate object field")
		}
		seen[patch.Name] = true
		field := fields[patch.Name]
		if field == nil {
			if !patch.Add {
				return nil, unsupportedResourceUpdateError(ctx, "mapped column is missing")
			}
			field = &interfaces.Property{Name: patch.Name, OriginalName: patch.Name, Type: patch.Type, DisplayName: patch.Name}
			req.SchemaDefinition = append(req.SchemaDefinition, field)
			additions = append(additions, field)
		} else if field.Type != patch.Type || patch.Add {
			return nil, unsupportedResourceUpdateError(ctx, "column already exists or has incompatible type")
		}
		if patch.DisplayName != nil {
			field.DisplayName = *patch.DisplayName
		}
		if patch.Description != nil {
			field.Description = *patch.Description
		}
	}
	return additions, nil
}

type objectTableExtender interface {
	interfaces.TableConnector
	AddObjectColumns(context.Context, string, string, []*interfaces.Property) error
}

// The guarded metadata update already holds the resource row lock. DDL can
// commit independently, so a retry must also check the physical column types.
func (rs *resourceService) extendObjectTable(ctx context.Context, resource *interfaces.Resource, additions []*interfaces.Property) error {
	catalog, err := rs.cs.InternalGetByID(ctx, resource.CatalogID, true)
	if err != nil {
		return err
	}
	if catalog == nil || !catalog.Enabled || catalog.Type != interfaces.CatalogTypePhysical {
		return unsupportedResourceUpdateError(ctx, "physical catalog unavailable")
	}
	connector, err := rs.cf.CreateConnectorInstance(ctx, catalog.ConnectorType, catalog.ConnectorCfg)
	if err != nil {
		return tableConnectorCreationError(ctx, err)
	}
	defer func() { _ = connector.Close(ctx) }()
	ddl, ok := connector.(objectTableExtender)
	if !ok {
		return unsupportedResourceUpdateError(ctx, "connector does not support adding columns")
	}
	owner, _ := resource.SourceMetadata[ownerObject].(string)
	table := ownedTableName(resource, owner, ddl)
	if table == "" {
		return unsupportedResourceUpdateError(ctx, "physical table identifier changed")
	}
	if err := connector.Connect(ctx); err != nil {
		return tableSourceError(ctx, "connect to data source", err)
	}
	if err := ddl.AddObjectColumns(ctx, resource.Schema, table, additions); err != nil {
		return tableSourceError(ctx, "add object columns", err)
	}
	return nil
}

func ownedTableName(resource *interfaces.Resource, owner string, ddl objectTableExtender) string {
	names := append(physicalTableNames(resource.ID, owner), autoPhysicalTableName(resource.ID))
	for _, name := range names {
		identifier := ddl.BuildSourceIdentifier(&interfaces.TableMeta{Database: resource.Schema, Schema: resource.Schema, Name: name})
		if identifier == resource.SourceIdentifier {
			return name
		}
	}
	return ""
}

// BKN creates object tables from logical types. The first discovery supplies
// native types that were unknown at build time. Adjust only the comparison
// baseline so discovery still persists those types for future drift checks.
func discoveryBaselineFingerprint(current, discovered *interfaces.Resource) (string, error) {
	network, _ := current.SourceMetadata[ownerNetwork].(string)
	object, _ := current.SourceMetadata[ownerObject].(string)
	if current.Category != interfaces.ResourceCategoryTable || network == "" || object == "" {
		return ResourceIndexConfigFingerprint(current)
	}
	baseline, err := BuildIndexConfigContract(current)
	if err != nil {
		return "", err
	}
	columns := make(map[string]*interfaces.Property, len(discovered.SchemaDefinition))
	for _, column := range discovered.SchemaDefinition {
		if column != nil {
			columns[column.Name] = column
		}
	}
	for i := range baseline.Fields {
		field := &baseline.Fields[i]
		column := columns[field.Name]
		if field.OriginalType == "" && column != nil &&
			column.OriginalName == field.OriginalName && column.Type == field.Type {
			field.OriginalType = column.OriginalType
		}
	}
	return IndexConfigFingerprint(baseline)
}

// Discovery updates physical information (including OriginalDescription).
// User-facing labels and descriptions belong to the managed resource.
func preserveObjectTableLabels(current, discovered *interfaces.Resource) {
	discovered.Description = current.Description
	existing := make(map[string]*interfaces.Property, len(current.SchemaDefinition))
	for _, field := range current.SchemaDefinition {
		if field != nil {
			existing[field.Name] = field
		}
	}
	for _, field := range discovered.SchemaDefinition {
		if field == nil {
			continue
		}
		if old := existing[field.Name]; old != nil && old.OriginalName == field.OriginalName {
			field.DisplayName = old.DisplayName
			field.Description = old.Description
		}
	}
}
