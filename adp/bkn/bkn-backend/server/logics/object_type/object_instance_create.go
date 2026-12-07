// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package object_type

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/google/uuid"

	"github.com/openbkn-ai/bkn-foundry/comm-go/otel/oteltrace"
	"github.com/openbkn-ai/bkn-foundry/comm-go/rest"

	berrors "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/errors"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/logics/permission"
)

// CreateObjectInstance writes a new document into the dataset behind an object type. The document
// ID is generated here because the dataset has no identity of its own: primary keys are the object
// model's identity, so an existing primary key is treated as a conflict rather than an upsert.
func (ots *objectTypeService) CreateObjectInstance(ctx context.Context, knID string, branch string,
	otID string, request *interfaces.ObjectInstanceCreateRequest) (*interfaces.ObjectInstanceCreateResult, error) {
	ctx, span := oteltrace.StartNamedInternalSpan(ctx, "create object instance")
	defer span.End()

	if request == nil {
		return nil, rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_ObjectType_InvalidParameter).
			WithErrorDetails(invalidParameterDetail(ctx, "InstanceCreatePropertiesRequired", nil))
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
	if _, exists, err := ots.CheckObjectTypeExistByID(ctx, knID, branch, otID); err != nil {
		return nil, err
	} else if !exists {
		return nil, rest.NewHTTPError(ctx, http.StatusNotFound, berrors.BknBackend_ObjectType_ObjectTypeNotFound)
	}
	// Creating an instance is a modification of the object type's data.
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
		return nil, invalid("InstanceCreatePropertiesRequired", map[string]any{"objectType": objectTypeName})
	}

	dataSource := objectType.DataSource
	if dataSource == nil || strings.TrimSpace(dataSource.ID) == "" ||
		dataSource.Type != interfaces.DATA_SOURCE_TYPE_RESOURCE {
		sourceType := ""
		if dataSource != nil {
			sourceType = dataSource.Type
		}
		return nil, invalid("InstanceDataSourceNotSupported",
			map[string]any{"objectType": objectTypeName, "type": sourceType})
	}

	properties := make(map[string]*interfaces.DataProperty, len(objectType.DataProperties))
	for _, property := range objectType.DataProperties {
		if property != nil && strings.TrimSpace(property.Name) != "" {
			properties[property.Name] = property
		}
	}
	if len(objectType.PrimaryKeys) == 0 {
		return nil, invalid("InstancePrimaryKeyUnsupported", map[string]any{"objectType": objectTypeName})
	}

	for name := range request.Properties {
		if _, known := properties[name]; !known {
			return nil, invalid("InstancePropertyNotFound",
				map[string]any{"objectType": objectTypeName, "property": name})
		}
	}

	document := make(map[string]any, len(request.Properties))
	normalizedValues := make(map[string]any, len(request.Properties))
	subConditions := make([]map[string]any, 0, len(objectType.PrimaryKeys))
	primaryKeyValues := make(map[string]any, len(objectType.PrimaryKeys))
	primaryKeyParts := make([]string, 0, len(objectType.PrimaryKeys))
	for _, primaryKey := range objectType.PrimaryKeys {
		value, present := request.Properties[primaryKey]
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
		document[instancePropertySourceField(property, primaryKey)] = normalized
		normalizedValues[primaryKey] = normalized
		primaryKeyValues[primaryKey] = normalized
		subConditions = append(subConditions, map[string]any{
			"field":      instancePropertySourceField(property, primaryKey),
			"operation":  "==",
			"value":      normalized,
			"value_from": "const",
		})
		primaryKeyParts = append(primaryKeyParts, fmt.Sprintf("%s=%v", primaryKey, value))
	}
	for name, value := range request.Properties {
		if _, isPrimaryKey := primaryKeyValues[name]; isPrimaryKey {
			continue
		}
		property := properties[name]
		normalized, normErr := normalizeInstanceValue(instancePropertyType(property), value)
		if normErr != nil {
			return nil, invalid("InstancePropertyValueInvalid", map[string]any{
				"objectType": objectTypeName,
				"property":   name,
				"type":       instancePropertyType(property),
			})
		}
		document[instancePropertySourceField(property, name)] = normalized
		normalizedValues[name] = normalized
	}

	var filter map[string]any
	if len(subConditions) == 1 {
		filter = subConditions[0]
	} else {
		filter = map[string]any{"operation": "and", "sub_conditions": subConditions}
	}
	outputFields := make([]string, 0, len(objectType.PrimaryKeys))
	for _, primaryKey := range objectType.PrimaryKeys {
		outputFields = append(outputFields, instancePropertySourceField(properties[primaryKey], primaryKey))
	}
	response, err := ots.vbs.QueryResourceData(ctx, dataSource.ID, &interfaces.ResourceDataQueryParams{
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
	if response != nil && len(response.Entries) > 0 {
		return nil, conflict("InstanceExists", map[string]any{
			"objectType": objectTypeName,
			"key":        strings.Join(primaryKeyParts, "|"),
		})
	}

	generatedID, genErr := uuid.NewV7()
	if genErr != nil {
		span.RecordError(genErr)
		return nil, rest.NewHTTPError(ctx, http.StatusInternalServerError,
			berrors.BknBackend_ObjectType_InternalError_CreateInstanceFailed).
			WithErrorDetails(genErr.Error())
	}
	docID := generatedID.String()
	if err := ots.vbs.WriteDatasetDocument(ctx, dataSource.ID, docID, document); err != nil {
		var statusErr *interfaces.VegaStatusError
		if errors.As(err, &statusErr) && statusErr.HTTPStatus == http.StatusForbidden {
			return nil, rest.NewHTTPError(ctx, http.StatusForbidden, rest.PublicError_Forbidden)
		}
		span.RecordError(err)
		return nil, rest.NewHTTPError(ctx, http.StatusInternalServerError,
			berrors.BknBackend_ObjectType_InternalError_CreateInstanceFailed).
			WithErrorDetails(err.Error())
	}

	return &interfaces.ObjectInstanceCreateResult{
		InstanceID:       docID,
		PrimaryKeyValues: primaryKeyValues,
		Properties:       normalizedValues,
	}, nil
}
