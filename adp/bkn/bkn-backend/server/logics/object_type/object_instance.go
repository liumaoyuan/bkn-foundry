// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package object_type

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"strconv"
	"strings"

	"github.com/openbkn-ai/bkn-foundry/comm-go/i18n"
	"github.com/openbkn-ai/bkn-foundry/comm-go/otel/oteltrace"
	"github.com/openbkn-ai/bkn-foundry/comm-go/rest"

	berrors "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/errors"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces/data_type"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/logics/permission"
)

// objectInstanceQueryLimit reads one matching instance plus, at most, one more row: the second row
// is only used to tell a duplicate primary key apart from a unique one.
const objectInstanceQueryLimit = 2

func instanceConflictDetail(ctx context.Context, name string, templateData map[string]any) string {
	return i18n.Translate(rest.GetLanguageByCtx(ctx), "BknBackend.ObjectType.InstanceConflict.Detail."+name, templateData)
}

func instanceNotFoundDetail(ctx context.Context, name string, templateData map[string]any) string {
	return i18n.Translate(rest.GetLanguageByCtx(ctx), "BknBackend.ObjectType.InstanceNotFound.Detail."+name, templateData)
}

// UpdateObjectInstanceProperties writes property values back into the one object instance the
// caller's primary-key values select. The property names are object-model names; they are mapped
// to dataset fields here so callers never need to know the dataset layout.
//
// The write is guarded twice: the caller needs modify permission on the object type (checked
// here), and vega-backend authorizes data_write on the dataset when the patch arrives. The
// expected-value check narrows the read-then-write window; it is not an atomic compare-and-set.
func (ots *objectTypeService) UpdateObjectInstanceProperties(ctx context.Context, knID string, branch string,
	otID string, request *interfaces.ObjectInstancePropertyUpdateRequest) (*interfaces.ObjectInstancePropertyUpdateResult, error) {
	ctx, span := oteltrace.StartNamedInternalSpan(ctx, "update object instance properties")
	defer span.End()

	if request == nil {
		return nil, rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_ObjectType_InvalidParameter).
			WithErrorDetails(invalidParameterDetail(ctx, "InstancePropertiesRequired", nil))
	}
	branch = strings.TrimSpace(branch)
	if branch == "" {
		branch = strings.TrimSpace(request.Branch)
	}
	if branch == "" {
		branch = interfaces.MAIN_BRANCH
	}

	if err := permission.ValidateKNChildAuthorizationIDs(ctx, knID, []string{otID}); err != nil {
		return nil, err
	}
	_, exists, err := ots.CheckObjectTypeExistByID(ctx, knID, branch, otID)
	if err != nil {
		return nil, err
	}
	if !exists {
		return nil, rest.NewHTTPError(ctx, http.StatusNotFound, berrors.BknBackend_ObjectType_ObjectTypeNotFound)
	}
	if err := ots.ps.CheckPermission(ctx,
		interfaces.KNChildPermissionResource(interfaces.RESOURCE_TYPE_OBJECT_TYPE, knID, otID),
		[]string{interfaces.OPERATION_TYPE_MODIFY}); err != nil {
		return nil, err
	}

	objectType, err := ots.ota.GetObjectTypeByID(ctx, nil, knID, branch, otID)
	if err != nil {
		return nil, err
	}
	objectTypeName := objectType.OTName
	if objectTypeName == "" {
		objectTypeName = objectType.OTID
	}
	invalid := func(name string, data map[string]any) error {
		return rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_ObjectType_InvalidParameter).
			WithErrorDetails(invalidParameterDetail(ctx, name, data))
	}
	conflict := func(name string, data map[string]any) error {
		return rest.NewHTTPError(ctx, http.StatusConflict, berrors.BknBackend_ObjectType_InstanceConflict).
			WithErrorDetails(instanceConflictDetail(ctx, name, data))
	}

	if len(request.Properties) == 0 {
		return nil, invalid("InstancePropertiesRequired", map[string]any{"objectType": objectTypeName})
	}

	capability, err := ots.instanceCapability(ctx, knID, branch, objectType)
	if err != nil {
		return nil, err
	}

	properties := make(map[string]*interfaces.DataProperty, len(objectType.DataProperties))
	for _, property := range objectType.DataProperties {
		if property != nil && strings.TrimSpace(property.Name) != "" {
			properties[property.Name] = property
		}
	}
	primaryKeySet := make(map[string]struct{}, len(objectType.PrimaryKeys))
	for _, primaryKey := range objectType.PrimaryKeys {
		primaryKeySet[primaryKey] = struct{}{}
	}
	if len(objectType.PrimaryKeys) == 0 {
		return nil, invalid("InstancePrimaryKeyUnsupported", map[string]any{"objectType": objectTypeName})
	}

	// Every requested property must be a writable data property. Changing a primary key would
	// leave the stored document ID pointing at an identity the object model no longer describes.
	for name := range request.Properties {
		if _, known := properties[name]; !known {
			return nil, invalid("InstancePropertyNotFound",
				map[string]any{"objectType": objectTypeName, "property": name})
		}
		if _, isPrimaryKey := primaryKeySet[name]; isPrimaryKey {
			return nil, invalid("InstancePrimaryKeyImmutable",
				map[string]any{"objectType": objectTypeName, "property": name})
		}
	}
	for name := range request.ExpectedCurrentValues {
		if _, updated := request.Properties[name]; !updated {
			return nil, invalid("InstanceExpectedPropertyMismatch",
				map[string]any{"objectType": objectTypeName, "property": name})
		}
	}

	outputFields := make([]string, 0, len(request.Properties)+len(objectType.PrimaryKeys))
	addOutputField := func(field string) {
		for _, existing := range outputFields {
			if existing == field {
				return
			}
		}
		outputFields = append(outputFields, field)
	}

	subConditions := make([]map[string]any, 0, len(objectType.PrimaryKeys))
	primaryKeyParts := make([]string, 0, len(objectType.PrimaryKeys))
	identity := make(map[string]any, len(objectType.PrimaryKeys))
	for _, primaryKey := range objectType.PrimaryKeys {
		value, present := request.PrimaryKeyValues[primaryKey]
		if !present || isBlankInstanceValue(value) {
			return nil, invalid("InstancePrimaryKeyRequired",
				map[string]any{"objectType": objectTypeName, "key": primaryKey})
		}
		property := properties[primaryKey]
		normalized, normErr := normalizeInstanceValue(instancePropertyType(property), value)
		if normErr != nil {
			return nil, invalid("InstancePrimaryKeyInvalid",
				map[string]any{"objectType": objectTypeName, "key": primaryKey})
		}
		field := instancePropertySourceField(property, primaryKey)
		subConditions = append(subConditions, map[string]any{
			"field":      field,
			"operation":  "==",
			"value":      normalized,
			"value_from": "const",
		})
		addOutputField(field)
		identity[field] = normalized
		primaryKeyParts = append(primaryKeyParts, fmt.Sprintf("%s=%v", primaryKey, value))
	}
	for key := range request.PrimaryKeyValues {
		if _, known := primaryKeySet[key]; !known {
			return nil, invalid("InstancePrimaryKeyUnknown",
				map[string]any{"objectType": objectTypeName, "key": key})
		}
	}

	patch := make(map[string]any, len(request.Properties))
	updatedValues := make(map[string]any, len(request.Properties))
	previousFields := make(map[string]string, len(request.Properties))
	for name, value := range request.Properties {
		property := properties[name]
		normalized, normErr := normalizeInstanceValue(instancePropertyType(property), value)
		if normErr != nil {
			return nil, invalid("InstancePropertyValueInvalid", map[string]any{
				"objectType": objectTypeName,
				"property":   name,
				"type":       instancePropertyType(property),
			})
		}
		field := instancePropertySourceField(property, name)
		patch[field] = normalized
		updatedValues[name] = normalized
		previousFields[name] = field
		addOutputField(field)
	}

	var filter map[string]any
	if len(subConditions) == 1 {
		filter = subConditions[0]
	} else {
		filter = map[string]any{"operation": "and", "sub_conditions": subConditions}
	}

	response, err := ots.vbs.QueryResourceData(ctx, capability.DataSource.ID, &interfaces.ResourceDataQueryParams{
		FilterCondition: filter,
		Paging: interfaces.ResourceDataPagingRequest{
			Mode:  "single",
			Limit: objectInstanceQueryLimit,
		},
		OutputFields: outputFields,
	})
	if err != nil {
		span.RecordError(err)
		return nil, rest.NewHTTPError(ctx, http.StatusInternalServerError, berrors.BknBackend_ObjectType_InternalError).
			WithErrorDetails(err.Error())
	}
	if response == nil || len(response.Entries) == 0 {
		return nil, rest.NewHTTPError(ctx, http.StatusNotFound, berrors.BknBackend_ObjectType_InstanceNotFound).
			WithErrorDetails(instanceNotFoundDetail(ctx, "InstanceMissing", map[string]any{
				"objectType": objectTypeName,
				"key":        strings.Join(primaryKeyParts, "|"),
			}))
	}
	if len(response.Entries) > 1 {
		return nil, conflict("InstanceDuplicated", map[string]any{
			"objectType": objectTypeName,
			"key":        strings.Join(primaryKeyParts, "|"),
			"count":      len(response.Entries),
		})
	}

	instance := response.Entries[0]
	docID, _ := instance["_id"].(string)
	if capability.ResourceCategory == resourceCategoryDataset && strings.TrimSpace(docID) == "" {
		return nil, invalid("InstanceNotWritable", map[string]any{"objectType": objectTypeName})
	}

	expectedSource := make(map[string]any, len(request.ExpectedCurrentValues))
	for name, expected := range request.ExpectedCurrentValues {
		property := properties[name]
		current := instance[previousFields[name]]
		if !instanceValuesEqual(instancePropertyType(property), current, expected) {
			return nil, conflict("InstanceExpectedValueMismatch", map[string]any{
				"objectType": objectTypeName,
				"property":   name,
				"current":    formatInstanceValue(current),
				"expected":   formatInstanceValue(expected),
			})
		}
		// The store compares against the raw stored values, so the expected value
		// is normalized to the declared type just like the patch.
		normalized, _ := normalizeInstanceValue(instancePropertyType(property), expected)
		expectedSource[previousFields[name]] = normalized
	}

	store, err := instanceStoreFor(ctx, ots.vbs, capability)
	if err != nil {
		return nil, err
	}
	instanceID, err := store.Update(ctx, capability, docID, identity, patch, expectedSource)
	if err != nil {
		span.RecordError(err)
		return nil, ots.instanceWriteError(ctx, err, objectTypeName,
			strings.Join(primaryKeyParts, "|"),
			berrors.BknBackend_ObjectType_InternalError_UpdateInstancePropertyFailed)
	}
	if strings.TrimSpace(instanceID) != "" {
		docID = instanceID
	}

	previousValues := make(map[string]any, len(request.Properties))
	for name := range request.Properties {
		previousValues[name] = instance[previousFields[name]]
	}

	return &interfaces.ObjectInstancePropertyUpdateResult{
		InstanceID:        docID,
		PrimaryKeyValues:  request.PrimaryKeyValues,
		UpdatedProperties: updatedValues,
		PreviousValues:    previousValues,
	}, nil
}

func instancePropertyType(property *interfaces.DataProperty) string {
	if property == nil {
		return ""
	}
	return property.Type
}

// instancePropertySourceField returns the dataset field a property maps to. A property without a
// mapped field is read from the field of the same name, which is how sample data reads it too.
func instancePropertySourceField(property *interfaces.DataProperty, fallback string) string {
	if property != nil && property.MappedField != nil && strings.TrimSpace(property.MappedField.Name) != "" {
		return property.MappedField.Name
	}
	return fallback
}

func isBlankInstanceValue(value any) bool {
	switch typed := value.(type) {
	case nil:
		return true
	case string:
		return strings.TrimSpace(typed) == ""
	default:
		return false
	}
}

// normalizeInstanceValue coerces a caller-supplied value to the shape the declared property type
// expects. Values arrive from JSON, so numbers are usually json.Number rather than float64.
func normalizeInstanceValue(propertyType string, value any) (any, error) {
	if value == nil {
		return nil, nil
	}
	switch strings.ToLower(strings.TrimSpace(propertyType)) {
	case data_type.DATATYPE_INTEGER, data_type.DATATYPE_UNSIGNED_INTEGER, data_type.INT,
		data_type.BIGINT, "long":
		return normalizeInstanceInteger(value)
	case data_type.DATATYPE_FLOAT, data_type.DATATYPE_DECIMAL, data_type.DOUBLE,
		data_type.REAL, data_type.NUMBER, data_type.NUMERIC:
		return normalizeInstanceFloat(value)
	case data_type.DATATYPE_BOOLEAN, "bool":
		return normalizeInstanceBool(value)
	case data_type.DATATYPE_STRING, data_type.DATATYPE_KEYWORD, data_type.DATATYPE_TEXT,
		data_type.DATATYPE_DATE, data_type.DATATYPE_DATETIME, data_type.DATATYPE_TIMESTAMP,
		data_type.DATATYPE_TIME, data_type.DATATYPE_IP, data_type.DATATYPE_BINARY:
		return normalizeInstanceString(value)
	default:
		return value, nil
	}
}

func normalizeInstanceInteger(value any) (any, error) {
	switch typed := value.(type) {
	case json.Number:
		if parsed, err := typed.Int64(); err == nil {
			return parsed, nil
		}
		parsed, err := typed.Float64()
		if err != nil || parsed != math.Trunc(parsed) {
			return nil, fmt.Errorf("value is not an integer")
		}
		return int64(parsed), nil
	case float64:
		if typed != math.Trunc(typed) {
			return nil, fmt.Errorf("value is not an integer")
		}
		return int64(typed), nil
	case float32:
		if float64(typed) != math.Trunc(float64(typed)) {
			return nil, fmt.Errorf("value is not an integer")
		}
		return int64(typed), nil
	case int:
		return int64(typed), nil
	case int32:
		return int64(typed), nil
	case int64:
		return typed, nil
	case string:
		parsed, err := strconv.ParseInt(strings.TrimSpace(typed), 10, 64)
		if err != nil {
			return nil, err
		}
		return parsed, nil
	default:
		return nil, fmt.Errorf("unsupported integer value type %T", value)
	}
}

// normalizeInstanceFloat keeps a JSON or textual literal as json.Number so a decimal is written
// with the precision it was sent with; only Go floats are turned into float64.
func normalizeInstanceFloat(value any) (any, error) {
	switch typed := value.(type) {
	case json.Number:
		if _, err := typed.Float64(); err != nil {
			return nil, err
		}
		return typed, nil
	case string:
		trimmed := strings.TrimSpace(typed)
		if _, err := strconv.ParseFloat(trimmed, 64); err != nil {
			return nil, err
		}
		return json.Number(trimmed), nil
	case float64:
		return typed, nil
	case float32:
		return float64(typed), nil
	case int:
		return float64(typed), nil
	case int64:
		return float64(typed), nil
	default:
		return nil, fmt.Errorf("unsupported float value type %T", value)
	}
}

func normalizeInstanceBool(value any) (any, error) {
	switch typed := value.(type) {
	case bool:
		return typed, nil
	case string:
		parsed, err := strconv.ParseBool(strings.TrimSpace(typed))
		if err != nil {
			return nil, err
		}
		return parsed, nil
	default:
		return nil, fmt.Errorf("unsupported boolean value type %T", value)
	}
}

func normalizeInstanceString(value any) (any, error) {
	typed, ok := value.(string)
	if !ok {
		return nil, fmt.Errorf("unsupported string value type %T", value)
	}
	return typed, nil
}

// instanceValuesEqual compares a stored value with an expected one under the declared type. Both
// sides may arrive in different JSON shapes (json.Number, float64, string), so they are parsed to
// the type before comparing.
func instanceValuesEqual(propertyType string, current, expected any) bool {
	if current == nil || expected == nil {
		return current == nil && expected == nil
	}
	var (
		currentValue  any
		expectedValue any
		currentErr    error
		expectedErr   error
	)
	switch strings.ToLower(strings.TrimSpace(propertyType)) {
	case data_type.DATATYPE_INTEGER, data_type.DATATYPE_UNSIGNED_INTEGER, data_type.INT,
		data_type.BIGINT, "long":
		currentValue, currentErr = normalizeInstanceInteger(current)
		expectedValue, expectedErr = normalizeInstanceInteger(expected)
	case data_type.DATATYPE_FLOAT, data_type.DATATYPE_DECIMAL, data_type.DOUBLE,
		data_type.REAL, data_type.NUMBER, data_type.NUMERIC:
		currentValue, currentErr = instanceFloat64(current)
		expectedValue, expectedErr = instanceFloat64(expected)
	case data_type.DATATYPE_BOOLEAN, "bool":
		currentValue, currentErr = normalizeInstanceBool(current)
		expectedValue, expectedErr = normalizeInstanceBool(expected)
	default:
		return fmt.Sprint(current) == fmt.Sprint(expected)
	}
	if currentErr != nil || expectedErr != nil {
		return false
	}
	return currentValue == expectedValue
}

func instanceFloat64(value any) (float64, error) {
	switch typed := value.(type) {
	case json.Number:
		return typed.Float64()
	case float64:
		return typed, nil
	case float32:
		return float64(typed), nil
	case int:
		return float64(typed), nil
	case int64:
		return float64(typed), nil
	case string:
		return strconv.ParseFloat(strings.TrimSpace(typed), 64)
	default:
		return 0, fmt.Errorf("unsupported float value type %T", value)
	}
}

func formatInstanceValue(value any) string {
	if value == nil {
		return "null"
	}
	return fmt.Sprint(value)
}

// vegaForbiddenHTTPError maps a Vega refusal to the public 403. Vega's
// caller-safe detail is attached when it classified one, so a source privilege
// failure is actionable instead of a bare forbidden.
func vegaForbiddenHTTPError(ctx context.Context, statusErr *interfaces.VegaStatusError) error {
	httpErr := rest.NewHTTPError(ctx, http.StatusForbidden, rest.PublicError_Forbidden)
	if statusErr != nil && statusErr.Cause != "" {
		httpErr = httpErr.WithErrorDetails(statusErr.Cause)
	}
	return httpErr
}

// instanceWriteError maps a store failure onto the instance API's status
// semantics. vega-backend is the authority on the row: its 404, 409 and 403
// mean the same thing here, while a 400 means the payload no longer matches the
// resource (for example after a schema change) and must not be retried blindly.
func (ots *objectTypeService) instanceWriteError(ctx context.Context, err error,
	objectTypeName, key string, internalCode string) error {

	if errors.Is(err, errInstanceDocumentIDUnavailable) {
		return rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_ObjectType_InvalidParameter).
			WithErrorDetails(invalidParameterDetail(ctx, "InstanceNotWritable",
				map[string]any{"objectType": objectTypeName}))
	}
	var statusErr *interfaces.VegaStatusError
	if errors.As(err, &statusErr) {
		switch statusErr.HTTPStatus {
		case http.StatusNotFound:
			return rest.NewHTTPError(ctx, http.StatusNotFound, berrors.BknBackend_ObjectType_InstanceNotFound).
				WithErrorDetails(instanceNotFoundDetail(ctx, "InstanceMissing", map[string]any{
					"objectType": objectTypeName, "key": key,
				}))
		case http.StatusConflict:
			return rest.NewHTTPError(ctx, http.StatusConflict, berrors.BknBackend_ObjectType_InstanceConflict).
				WithErrorDetails(instanceConflictDetail(ctx, "InstanceWriteConflict", map[string]any{
					"objectType": objectTypeName, "key": key,
				}))
		case http.StatusForbidden:
			return vegaForbiddenHTTPError(ctx, statusErr)
		case http.StatusBadRequest:
			return rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_ObjectType_InvalidParameter).
				WithErrorDetails(invalidParameterDetail(ctx, "InstanceWriteRejected",
					map[string]any{"objectType": objectTypeName}))
		}
	}
	return rest.NewHTTPError(ctx, http.StatusInternalServerError, internalCode).WithErrorDetails(err.Error())
}
