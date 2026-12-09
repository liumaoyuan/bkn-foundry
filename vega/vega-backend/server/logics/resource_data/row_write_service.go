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
	"fmt"
	"math/big"
	"net/http"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/openbkn-ai/bkn-foundry/comm-go/logger"
	"github.com/openbkn-ai/bkn-foundry/comm-go/otel/otellog"
	"github.com/openbkn-ai/bkn-foundry/comm-go/otel/oteltrace"
	"github.com/openbkn-ai/bkn-foundry/comm-go/rest"
	"go.opentelemetry.io/otel/codes"

	"github.com/openbkn-ai/bkn-foundry/vega/vega-backend/server/common"
	verrors "github.com/openbkn-ai/bkn-foundry/vega/vega-backend/server/errors"
	"github.com/openbkn-ai/bkn-foundry/vega/vega-backend/server/interfaces"
	"github.com/openbkn-ai/bkn-foundry/vega/vega-backend/server/logics/filter_condition"
	"github.com/openbkn-ai/bkn-foundry/vega/vega-backend/server/logics/local_index"
	resourcelogic "github.com/openbkn-ai/bkn-foundry/vega/vega-backend/server/logics/resource"
)

// CreateTableRow inserts one row into a table resource through its write
// connector. A successful source write is never reported as failed because the
// managed local index could not be refreshed; the index is marked stale instead.
func (rds *resourceDataService) CreateTableRow(ctx context.Context, resourceID string,
	request *interfaces.TableRowCreateRequest) (*interfaces.TableRowWriteResult, error) {
	resource, err := rds.tableRowResource(ctx, resourceID)
	if err != nil {
		return nil, err
	}
	if request == nil || len(request.Values) == 0 {
		return nil, rowWriteHTTPError(ctx, interfaces.NewRowWriteError(interfaces.RowWriteEmptyValues, "", nil),
			verrors.VegaBackend_Resource_InternalError_CreateFailed)
	}

	ctx, span := oteltrace.StartNamedInternalSpan(ctx, "Create table row")
	defer span.End()

	connector, writer, err := rds.tableRowWriter(ctx, resource)
	if err != nil {
		return nil, err
	}
	defer func() { _ = connector.Close(ctx) }()

	identity, err := writer.InsertRow(ctx, resource, request.Values)
	if err != nil {
		otellog.LogError(ctx, "Insert table row failed", err)
		return nil, rowWriteHTTPError(ctx, err, verrors.VegaBackend_Resource_InternalError_CreateFailed)
	}

	rds.syncInsertedRowToLocalIndex(ctx, resource, identity)
	span.SetStatus(codes.Ok, "")
	return &interfaces.TableRowWriteResult{AffectedRows: 1, Identity: identity}, nil
}

// UpdateTableRow updates one row selected by its complete primary key. The
// expected values, when present, are checked against the source row inside the
// read-then-write window; this is not an atomic compare-and-set.
func (rds *resourceDataService) UpdateTableRow(ctx context.Context, resourceID string,
	request *interfaces.TableRowUpdateRequest) (*interfaces.TableRowWriteResult, error) {
	resource, err := rds.tableRowResource(ctx, resourceID)
	if err != nil {
		return nil, err
	}
	if request == nil {
		return nil, rowWriteHTTPError(ctx, interfaces.NewRowWriteError(interfaces.RowWriteEmptyPatch, "", nil),
			verrors.VegaBackend_Resource_InternalError_UpdateFailed)
	}
	if len(request.Patch) == 0 {
		return nil, rowWriteHTTPError(ctx, interfaces.NewRowWriteError(interfaces.RowWriteEmptyPatch, "", nil),
			verrors.VegaBackend_Resource_InternalError_UpdateFailed)
	}
	identity, expected, err := rds.prepareRowWriteTarget(ctx, resource, request.Identity, request.Expected)
	if err != nil {
		return nil, err
	}

	ctx, span := oteltrace.StartNamedInternalSpan(ctx, "Update table row")
	defer span.End()

	current, err := rds.readTableSourceRow(ctx, resource, identity)
	if err != nil {
		return nil, err
	}
	if err := matchExpectedRow(ctx, expected, current); err != nil {
		return nil, err
	}

	connector, writer, err := rds.tableRowWriter(ctx, resource)
	if err != nil {
		return nil, err
	}
	defer func() { _ = connector.Close(ctx) }()

	affected, err := writer.UpdateRow(ctx, resource, identity, request.Patch)
	if err != nil {
		otellog.LogError(ctx, "Update table row failed", err)
		return nil, rowWriteHTTPError(ctx, err, verrors.VegaBackend_Resource_InternalError_UpdateFailed)
	}

	// MySQL reports changed rows, so zero affected rows can be a no-op update.
	rds.syncUpdatedRowToLocalIndex(ctx, resource, identity)
	span.SetStatus(codes.Ok, "")
	return &interfaces.TableRowWriteResult{AffectedRows: affected}, nil
}

// DeleteTableRow deletes one row selected by its complete primary key.
func (rds *resourceDataService) DeleteTableRow(ctx context.Context, resourceID string,
	request *interfaces.TableRowDeleteRequest) (*interfaces.TableRowWriteResult, error) {
	resource, err := rds.tableRowResource(ctx, resourceID)
	if err != nil {
		return nil, err
	}
	if request == nil {
		return nil, rowWriteHTTPError(ctx, interfaces.NewRowWriteError(interfaces.RowWriteIdentityIncomplete, "", nil),
			verrors.VegaBackend_Resource_InternalError_DeleteFailed)
	}
	identity, expected, err := rds.prepareRowWriteTarget(ctx, resource, request.Identity, request.Expected)
	if err != nil {
		return nil, err
	}

	ctx, span := oteltrace.StartNamedInternalSpan(ctx, "Delete table row")
	defer span.End()

	current, err := rds.readTableSourceRow(ctx, resource, identity)
	if err != nil {
		return nil, err
	}
	if err := matchExpectedRow(ctx, expected, current); err != nil {
		return nil, err
	}

	connector, writer, err := rds.tableRowWriter(ctx, resource)
	if err != nil {
		return nil, err
	}
	defer func() { _ = connector.Close(ctx) }()

	affected, err := writer.DeleteRow(ctx, resource, identity)
	if err != nil {
		otellog.LogError(ctx, "Delete table row failed", err)
		return nil, rowWriteHTTPError(ctx, err, verrors.VegaBackend_Resource_InternalError_DeleteFailed)
	}
	if affected > 1 {
		// The pre-read guarantees one match; a larger count means the key metadata
		// no longer identifies a row, and part of the delete already happened.
		rds.markTableLocalIndexStale(ctx, resource, "delete affected more than one row")
		return nil, rest.NewHTTPError(ctx, http.StatusConflict, verrors.VegaBackend_Resource_RowConflict).
			WithErrorDetails("delete matched more than one row; verify the resource primary key metadata")
	}
	if affected == 0 {
		rds.markTableLocalIndexStale(ctx, resource, "row disappeared before delete")
		return nil, rest.NewHTTPError(ctx, http.StatusNotFound, verrors.VegaBackend_Resource_RowNotFound).
			WithErrorDetails("row no longer exists")
	}

	rds.removeDeletedRowFromLocalIndex(ctx, resource, current)
	span.SetStatus(codes.Ok, "")
	return &interfaces.TableRowWriteResult{AffectedRows: affected}, nil
}

// tableRowResource authorizes and loads a writable table resource.
func (rds *resourceDataService) tableRowResource(ctx context.Context, resourceID string) (*interfaces.Resource, error) {
	if err := rds.rs.CheckResourcePermission(ctx, resourceID, interfaces.OPERATION_TYPE_DATA_WRITE); err != nil {
		return nil, err
	}
	resource, err := rds.rs.InternalGetByID(ctx, nil, resourceID)
	if err != nil {
		otellog.LogError(ctx, "Get resource for row write failed", err)
		return nil, rest.NewHTTPError(ctx, http.StatusInternalServerError, verrors.VegaBackend_Resource_InternalError_GetFailed).
			WithErrorDetails(fmt.Sprintf("failed to get resource: %v", err))
	}
	if resource == nil {
		return nil, rest.NewHTTPError(ctx, http.StatusNotFound, verrors.VegaBackend_Resource_NotFound).
			WithErrorDetails(fmt.Sprintf("resource %s not found", resourceID))
	}
	if resource.Category != interfaces.ResourceCategoryTable {
		return nil, rest.NewHTTPError(ctx, http.StatusBadRequest, verrors.VegaBackend_Resource_InternalError_InvalidCategory).
			WithErrorDetails(fmt.Sprintf("row writes require a table resource, got %q", resource.Category))
	}
	if _, err := resourcelogic.EnsureResourceQueryable(ctx, resource); err != nil {
		return nil, err
	}
	return resource, nil
}

// tableRowWriter connects to the resource catalog and requires write capability.
// The caller owns closing the returned connector.
func (rds *resourceDataService) tableRowWriter(ctx context.Context, resource *interfaces.Resource) (interfaces.Connector, interfaces.TableWriteConnector, error) {
	catalog, err := rds.cs.InternalGetByID(ctx, resource.CatalogID, true)
	if err != nil {
		otellog.LogError(ctx, "Get catalog for row write failed", err)
		return nil, nil, rest.NewHTTPError(ctx, http.StatusInternalServerError, verrors.VegaBackend_Resource_InternalError).
			WithErrorDetails(fmt.Sprintf("failed to get catalog: %v", err))
	}
	if catalog == nil {
		return nil, nil, rest.NewHTTPError(ctx, http.StatusNotFound, verrors.VegaBackend_Resource_CatalogNotFound).
			WithErrorDetails(fmt.Sprintf("catalog %s not found", resource.CatalogID))
	}
	if !catalog.Enabled {
		return nil, nil, rest.NewHTTPError(ctx, http.StatusConflict, verrors.VegaBackend_Catalog_IsDisabled).
			WithErrorDetails("catalog is disabled")
	}

	connector, err := rds.cf.CreateConnectorInstance(ctx, catalog.ConnectorType, catalog.ConnectorCfg)
	if err != nil {
		otellog.LogError(ctx, "Create connector for row write failed", err)
		return nil, nil, connectorCreationError(ctx, err)
	}
	if err := connector.Connect(ctx); err != nil {
		_ = connector.Close(ctx)
		otellog.LogError(ctx, "Connect row write connector failed", err)
		var sourceForbidden *interfaces.SourceForbiddenError
		if errors.As(err, &sourceForbidden) {
			return nil, nil, rest.NewHTTPError(ctx, http.StatusForbidden, verrors.VegaBackend_Resource_SourceWriteForbidden).
				WithErrorDetails(sourceForbidden.Detail)
		}
		return nil, nil, rest.NewHTTPError(ctx, http.StatusInternalServerError, verrors.VegaBackend_Resource_InternalError).
			WithErrorDetails(fmt.Sprintf("failed to connect to data source: %v", err))
	}

	writer, ok := connector.(interfaces.TableWriteConnector)
	if !ok {
		_ = connector.Close(ctx)
		return nil, nil, rest.NewHTTPError(ctx, http.StatusBadRequest, verrors.VegaBackend_Resource_RowWrite_UnsupportedConnector).
			WithErrorDetails(fmt.Sprintf("connector %s does not support row writes", catalog.ConnectorType))
	}
	return connector, writer, nil
}

// prepareRowWriteTarget resolves the primary key metadata, canonicalizes the
// identity to logical field names and validates expected fields before any
// source read or write.
func (rds *resourceDataService) prepareRowWriteTarget(ctx context.Context, resource *interfaces.Resource,
	identity map[string]any, expected map[string]any,
) (map[string]any, map[string]*expectedRowField, error) {
	primary, err := resolvePrimaryKeyProperties(resource)
	if err != nil {
		return nil, nil, rowWriteHTTPError(ctx, err, verrors.VegaBackend_Resource_InternalError)
	}
	canonicalIdentity, err := canonicalRowWriteIdentity(resource, primary, identity)
	if err != nil {
		return nil, nil, rowWriteHTTPError(ctx, err, verrors.VegaBackend_Resource_InternalError)
	}
	canonicalExpected, err := canonicalExpectedFields(resource, expected)
	if err != nil {
		return nil, nil, rowWriteHTTPError(ctx, err, verrors.VegaBackend_Resource_InternalError)
	}
	return canonicalIdentity, canonicalExpected, nil
}

// resolvePrimaryKeyProperties maps the resolved key names to schema properties.
func resolvePrimaryKeyProperties(resource *interfaces.Resource) ([]*interfaces.Property, error) {
	names, ok := interfaces.ResolvePrimaryKeyFields(resource)
	if !ok {
		return nil, interfaces.NewRowWriteError(interfaces.RowWritePrimaryKeyUnavailable, "", nil)
	}
	byName, byOriginal := indexSchemaProperties(resource.SchemaDefinition)
	primary := make([]*interfaces.Property, 0, len(names))
	for _, name := range names {
		property := byName[name]
		if property == nil {
			property = byOriginal[name]
		}
		if property == nil {
			return nil, interfaces.NewRowWriteError(interfaces.RowWritePrimaryKeyUnavailable, name, nil)
		}
		primary = append(primary, property)
	}
	if len(primary) == 0 {
		return nil, interfaces.NewRowWriteError(interfaces.RowWritePrimaryKeyUnavailable, "", nil)
	}
	return primary, nil
}

// indexSchemaProperties indexes schema fields by logical name and, for
// discovered metadata, by source column name.
func indexSchemaProperties(schema []*interfaces.Property) (map[string]*interfaces.Property, map[string]*interfaces.Property) {
	byName := make(map[string]*interfaces.Property, len(schema))
	byOriginal := make(map[string]*interfaces.Property, len(schema))
	for _, property := range schema {
		if property == nil || property.Name == "" {
			continue
		}
		if _, exists := byName[property.Name]; !exists {
			byName[property.Name] = property
		}
		original := strings.TrimSpace(property.OriginalName)
		if original == "" || original == property.Name {
			continue
		}
		if _, exists := byName[original]; exists {
			continue
		}
		if _, exists := byOriginal[original]; !exists {
			byOriginal[original] = property
		}
	}
	return byName, byOriginal
}

// canonicalRowWriteIdentity requires every primary key and rejects any other
// field so the pre-read can only select a single identified row.
func canonicalRowWriteIdentity(resource *interfaces.Resource, primary []*interfaces.Property,
	identity map[string]any) (map[string]any, error) {
	if len(identity) == 0 {
		return nil, interfaces.NewRowWriteError(interfaces.RowWriteIdentityIncomplete, "", nil)
	}
	byName, byOriginal := indexSchemaProperties(resource.SchemaDefinition)
	primaryFields := make(map[string]struct{}, len(primary))
	for _, property := range primary {
		primaryFields[property.Name] = struct{}{}
	}
	for name := range identity {
		property := byName[strings.TrimSpace(name)]
		if property == nil {
			property = byOriginal[strings.TrimSpace(name)]
		}
		if property == nil {
			return nil, interfaces.NewRowWriteError(interfaces.RowWriteUnknownField, name, nil)
		}
		if _, isPrimary := primaryFields[property.Name]; !isPrimary {
			return nil, interfaces.NewRowWriteError(interfaces.RowWriteIdentityNonKey, property.Name, nil)
		}
	}

	canonical := make(map[string]any, len(primary))
	for _, property := range primary {
		value, exists := identity[property.Name]
		if !exists && property.OriginalName != "" {
			value, exists = identity[property.OriginalName]
		}
		if !exists || value == nil {
			return nil, interfaces.NewRowWriteError(interfaces.RowWriteIdentityIncomplete, property.Name, nil)
		}
		canonical[property.Name] = value
	}
	return canonical, nil
}

// expectedRowField carries the schema property of an expected value.
type expectedRowField struct {
	property *interfaces.Property
	value    any
}

// canonicalExpectedFields resolves expected field names and rejects fields that
// are not part of the resource schema.
func canonicalExpectedFields(resource *interfaces.Resource, expected map[string]any) (map[string]*expectedRowField, error) {
	if len(expected) == 0 {
		return nil, nil
	}
	byName, byOriginal := indexSchemaProperties(resource.SchemaDefinition)
	fields := make(map[string]*expectedRowField, len(expected))
	for name, value := range expected {
		property := byName[strings.TrimSpace(name)]
		if property == nil {
			property = byOriginal[strings.TrimSpace(name)]
		}
		if property == nil {
			return nil, interfaces.NewRowWriteError(interfaces.RowWriteUnknownField, name, nil)
		}
		fields[property.Name] = &expectedRowField{property: property, value: value}
	}
	return fields, nil
}

// readTableSourceRow reads exactly one row from the source by complete primary
// key. The managed local index is bypassed because writes are checked against
// the source of truth.
func (rds *resourceDataService) readTableSourceRow(ctx context.Context, resource *interfaces.Resource,
	identity map[string]any) (map[string]any, error) {
	ignoreLocalIndex := true
	params := &interfaces.ResourceDataQueryParams{
		Paging:           interfaces.PagingRequest{Mode: interfaces.PagingModeSingle, Limit: 2},
		FilterCondCfg:    equalityFilterCondition(identity),
		IgnoreLocalIndex: &ignoreLocalIndex,
	}
	entries, _, err := rds.query(ctx, resource, params)
	if err != nil {
		return nil, err
	}
	switch len(entries) {
	case 0:
		return nil, rest.NewHTTPError(ctx, http.StatusNotFound, verrors.VegaBackend_Resource_RowNotFound).
			WithErrorDetails("no row matches the complete primary key")
	case 1:
		return entries[0], nil
	default:
		return nil, rest.NewHTTPError(ctx, http.StatusConflict, verrors.VegaBackend_Resource_RowConflict).
			WithErrorDetails("the complete primary key matches more than one row")
	}
}

// equalityFilterCondition ANDs equality conditions in a stable field order.
func equalityFilterCondition(identity map[string]any) *interfaces.FilterCondCfg {
	names := make([]string, 0, len(identity))
	for name := range identity {
		names = append(names, name)
	}
	sort.Strings(names)

	condition := &interfaces.FilterCondCfg{Operation: filter_condition.OperationAnd}
	condition.SubConds = make([]*interfaces.FilterCondCfg, 0, len(names))
	for _, name := range names {
		condition.SubConds = append(condition.SubConds, &interfaces.FilterCondCfg{
			Name:      name,
			Operation: filter_condition.OperationEqual,
			ValueOptCfg: interfaces.ValueOptCfg{
				ValueFrom: interfaces.ValueFrom_Const,
				Value:     identity[name],
			},
		})
	}
	return condition
}

// matchExpectedRow rejects a write when the source row changed since the caller
// read it.
func matchExpectedRow(ctx context.Context, expected map[string]*expectedRowField, current map[string]any) error {
	if len(expected) == 0 {
		return nil
	}
	names := make([]string, 0, len(expected))
	for name := range expected {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		field := expected[name]
		if expectedValueMatches(field.property, current[name], field.value) {
			continue
		}
		return rest.NewHTTPError(ctx, http.StatusConflict, verrors.VegaBackend_Resource_RowConflict).
			WithErrorDetails(fmt.Sprintf("expected field %q does not match the source row", name))
	}
	return nil
}

// expectedValueMatches compares a source value and an expected JSON value by
// field type, so numbers, temporal values and JSON compare by meaning.
func expectedValueMatches(property *interfaces.Property, current, expected any) bool {
	if property == nil {
		return fmt.Sprint(current) == fmt.Sprint(expected)
	}
	if current == nil || expected == nil {
		return current == nil && expected == nil
	}

	switch property.Type {
	case interfaces.DataType_Integer, interfaces.DataType_UnsignedInteger, interfaces.DataType_LargeInteger:
		if want, ok := common.NumberAsInt64(expected); ok {
			if got, ok := common.NumberAsInt64(current); ok {
				return want == got
			}
		}
	case interfaces.DataType_Float:
		if want, ok := common.NumberAsFloat64(expected); ok {
			if got, ok := common.NumberAsFloat64(current); ok {
				return want == got
			}
		}
	case interfaces.DataType_Boolean:
		if want, ok := rowWriteBoolean(expected); ok {
			if got, ok := rowWriteBoolean(current); ok {
				return want == got
			}
		}
	case interfaces.DataType_Decimal:
		if want, ok := rowWriteDecimal(expected); ok {
			if got, ok := rowWriteDecimal(current); ok {
				return want.Cmp(got) == 0
			}
		}
	case interfaces.DataType_Date, interfaces.DataType_Time, interfaces.DataType_Datetime, interfaces.DataType_Timestamp:
		if equal, ok := rowWriteTemporalEqual(property.Type, current, expected); ok {
			return equal
		}
	case interfaces.DataType_Json:
		if equal, ok := rowWriteJSONEqual(current, expected); ok {
			return equal
		}
	}
	return rowWriteValueText(current) == rowWriteValueText(expected)
}

func rowWriteValueText(value any) string {
	if text, ok := value.([]byte); ok {
		return string(text)
	}
	if number, ok := value.(json.Number); ok {
		return number.String()
	}
	return fmt.Sprint(value)
}

func rowWriteBoolean(value any) (bool, bool) {
	switch typed := value.(type) {
	case bool:
		return typed, true
	case string:
		parsed, err := strconv.ParseBool(strings.TrimSpace(typed))
		return parsed, err == nil
	}
	if number, ok := common.NumberAsInt64(value); ok && (number == 0 || number == 1) {
		return number == 1, true
	}
	return false, false
}

func rowWriteDecimal(value any) (*big.Rat, bool) {
	var text string
	switch typed := value.(type) {
	case string:
		text = typed
	case []byte:
		text = string(typed)
	case json.Number:
		text = typed.String()
	case float64:
		text = strconv.FormatFloat(typed, 'f', -1, 64)
	case float32:
		text = strconv.FormatFloat(float64(typed), 'f', -1, 64)
	default:
		if number, ok := common.NumberAsInt64(value); ok {
			text = strconv.FormatInt(number, 10)
		} else {
			return nil, false
		}
	}
	decimal, ok := new(big.Rat).SetString(strings.TrimSpace(text))
	return decimal, ok
}

// rowWriteTemporalEqual compares by meaning. datetime/timestamp compare absolute
// instants; date/time compare their canonical calendar text.
func rowWriteTemporalEqual(fieldType string, current, expected any) (bool, bool) {
	parseType := fieldType
	if fieldType == interfaces.DataType_Timestamp {
		// TIMESTAMP shares the datetime input contract.
		parseType = interfaces.DataType_Datetime
	}
	parsed, err := filter_condition.ParseTemporalValue(parseType, expected, common.ServerTimeZone())
	if err != nil {
		return false, false
	}

	switch fieldType {
	case interfaces.DataType_Date, interfaces.DataType_Time:
		text, ok := parsed.(string)
		if !ok {
			return false, false
		}
		layout := time.DateOnly
		if fieldType == interfaces.DataType_Time {
			layout = common.TimeLayout
		}
		return rowWriteCalendarText(current, layout) == text, true
	default:
		want, ok := parsed.(time.Time)
		if !ok {
			return false, false
		}
		got, ok := current.(time.Time)
		if !ok {
			return false, false
		}
		return got.Equal(want), true
	}
}

// rowWriteCalendarText renders a temporal source value with the canonical layout.
func rowWriteCalendarText(value any, layout string) string {
	switch typed := value.(type) {
	case time.Time:
		return typed.Format(layout)
	case []byte:
		return string(typed)
	case string:
		return typed
	default:
		return fmt.Sprint(value)
	}
}

// rowWriteJSONEqual compares decoded JSON values regardless of key order.
func rowWriteJSONEqual(current, expected any) (bool, bool) {
	currentValue, ok := rowWriteDecodedJSON(current)
	if !ok {
		return false, false
	}
	expectedValue, ok := rowWriteDecodedJSON(expected)
	if !ok {
		return false, false
	}
	return reflect.DeepEqual(currentValue, expectedValue), true
}

func rowWriteDecodedJSON(value any) (any, bool) {
	var text string
	switch typed := value.(type) {
	case string:
		text = typed
	case []byte:
		text = string(typed)
	default:
		return value, true
	}
	var decoded any
	if err := common.UnmarshalPreciseJSON([]byte(text), &decoded); err != nil {
		return nil, false
	}
	return decoded, true
}

// syncInsertedRowToLocalIndex indexes the row read back from the source so
// defaults and generated columns match a build task document.
func (rds *resourceDataService) syncInsertedRowToLocalIndex(ctx context.Context, resource *interfaces.Resource,
	identity map[string]any) {
	if !resourcelogic.HasAvailableLocalIndex(resource) {
		return
	}
	if len(identity) == 0 {
		rds.markTableLocalIndexStale(ctx, resource, "inserted row identity is unknown")
		return
	}
	if local_index.GeneratedFields(resource.SchemaDefinition) != nil {
		rds.markTableLocalIndexStale(ctx, resource, "generated fields cannot be rebuilt for a row write")
		return
	}
	row, err := rds.readTableSourceRow(ctx, resource, identity)
	if err != nil {
		rds.markTableLocalIndexStale(ctx, resource, fmt.Sprintf("read inserted row: %v", err))
		return
	}
	rds.indexTableSourceRow(ctx, resource, row)
}

// syncUpdatedRowToLocalIndex re-reads the updated row and replaces its document.
func (rds *resourceDataService) syncUpdatedRowToLocalIndex(ctx context.Context, resource *interfaces.Resource,
	identity map[string]any) {
	if !resourcelogic.HasAvailableLocalIndex(resource) {
		return
	}
	if local_index.GeneratedFields(resource.SchemaDefinition) != nil {
		rds.markTableLocalIndexStale(ctx, resource, "generated fields cannot be rebuilt for a row write")
		return
	}
	row, err := rds.readTableSourceRow(ctx, resource, identity)
	if err != nil {
		rds.markTableLocalIndexStale(ctx, resource, fmt.Sprintf("read updated row: %v", err))
		return
	}
	rds.indexTableSourceRow(ctx, resource, row)
}

// indexTableSourceRow writes one source row to the managed local index using
// the build task document identity and normalization.
func (rds *resourceDataService) indexTableSourceRow(ctx context.Context, resource *interfaces.Resource,
	row map[string]any) {
	keyFields := localIndexKeyFields(resource)
	if len(keyFields) == 0 {
		rds.markTableLocalIndexStale(ctx, resource, "local index key fields are unavailable")
		return
	}
	keyValues, err := local_index.ExtractKeyValues(keyFields, row)
	if err != nil {
		rds.markTableLocalIndexStale(ctx, resource, fmt.Sprintf("extract local index key values: %v", err))
		return
	}
	docID, err := local_index.GenerateDocumentID(keyValues)
	if err != nil {
		rds.markTableLocalIndexStale(ctx, resource, fmt.Sprintf("generate local index document ID: %v", err))
		return
	}
	// The same normalization as build tasks keeps the indexed document shape stable.
	if err := local_index.NormalizeDocumentFields(row, resource.SchemaDefinition, nil); err != nil {
		rds.markTableLocalIndexStale(ctx, resource, fmt.Sprintf("normalize local index document: %v", err))
		return
	}
	if _, err := rds.lim.IndexDocuments(ctx, resource.LocalIndexName, map[string]map[string]any{docID: row}); err != nil {
		rds.markTableLocalIndexStale(ctx, resource, fmt.Sprintf("index row: %v", err))
	}
}

// removeDeletedRowFromLocalIndex removes the document built from the deleted
// row. Deleting one document does not require regenerating derived fields.
func (rds *resourceDataService) removeDeletedRowFromLocalIndex(ctx context.Context, resource *interfaces.Resource,
	row map[string]any) {
	if !resourcelogic.HasAvailableLocalIndex(resource) {
		return
	}
	keyFields := localIndexKeyFields(resource)
	if len(keyFields) == 0 {
		rds.markTableLocalIndexStale(ctx, resource, "local index key fields are unavailable")
		return
	}
	keyValues, err := local_index.ExtractKeyValues(keyFields, row)
	if err != nil {
		rds.markTableLocalIndexStale(ctx, resource, fmt.Sprintf("extract local index key values: %v", err))
		return
	}
	docID, err := local_index.GenerateDocumentID(keyValues)
	if err != nil {
		rds.markTableLocalIndexStale(ctx, resource, fmt.Sprintf("generate local index document ID: %v", err))
		return
	}
	if err := rds.lim.DeleteDocument(ctx, resource.LocalIndexName, docID); err != nil {
		rds.markTableLocalIndexStale(ctx, resource, fmt.Sprintf("delete local index document: %v", err))
	}
}

func localIndexKeyFields(resource *interfaces.Resource) []string {
	if resource.IndexConfig == nil {
		return nil
	}
	return resource.IndexConfig.PrimaryKeyFields
}

// markTableLocalIndexStale makes queries fall back to the source after the
// managed index could not be kept consistent with a row write. The index name
// and sync mark are preserved for diagnostics and later rebuilds.
func (rds *resourceDataService) markTableLocalIndexStale(ctx context.Context, resource *interfaces.Resource, reason string) {
	logger.Warnf("Mark local index stale after table row write, resourceID: %s, indexName: %s, reason: %s",
		resource.ID, resource.LocalIndexName, reason)
	if _, err := rds.rs.InternalUpdateLocalIndexState(ctx, nil, resource.ID,
		interfaces.ResourceLocalIndexStatusStale, resource.LocalIndexName, resource.SyncMark); err != nil {
		logger.Errorf("Mark local index stale failed, resourceID: %s, error: %v", resource.ID, err)
	}
}

// rowWriteHTTPError maps typed connector and request failures to stable HTTP
// errors, and classifies everything else as an internal failure.
func rowWriteHTTPError(ctx context.Context, err error, internalCode string) error {
	var writeErr *interfaces.RowWriteError
	if errors.As(err, &writeErr) {
		code := verrors.VegaBackend_Resource_RowWrite_InvalidPayload
		if writeErr.Reason == interfaces.RowWritePrimaryKeyUnavailable {
			code = verrors.VegaBackend_Resource_RowWrite_PrimaryKeyUnavailable
		}
		return rest.NewHTTPError(ctx, http.StatusBadRequest, code).WithErrorDetails(writeErr.Error())
	}
	var sourceForbidden *interfaces.SourceForbiddenError
	if errors.As(err, &sourceForbidden) {
		return rest.NewHTTPError(ctx, http.StatusForbidden, verrors.VegaBackend_Resource_SourceWriteForbidden).
			WithErrorDetails(sourceForbidden.Detail)
	}
	var httpErr *rest.HTTPError
	if errors.As(err, &httpErr) {
		return httpErr
	}
	return rest.NewHTTPError(ctx, http.StatusInternalServerError, internalCode).WithErrorDetails(err.Error())
}
