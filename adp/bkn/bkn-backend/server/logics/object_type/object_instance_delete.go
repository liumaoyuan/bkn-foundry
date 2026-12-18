// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package object_type

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/openbkn-ai/bkn-foundry/comm-go/otel/oteltrace"
	"github.com/openbkn-ai/bkn-foundry/comm-go/rest"

	berrors "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/errors"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
)

// DeleteObjectInstance physically deletes one instance selected by its complete
// primary key. A request never deletes more than one row: a primary key that
// matches several stored rows is refused instead of guessing.
func (ots *objectTypeService) DeleteObjectInstance(ctx context.Context, knID string, branch string,
	otID string, request *interfaces.ObjectInstanceDeleteRequest) (*interfaces.ObjectInstanceDeleteResult, error) {

	ctx, span := oteltrace.StartNamedInternalSpan(ctx, "delete object instance")
	defer span.End()

	if request == nil {
		return nil, rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_ObjectType_InvalidParameter).
			WithErrorDetails(invalidParameterDetail(ctx, "InstanceDeleteRequestRequired", nil))
	}
	branch = strings.TrimSpace(branch)
	if branch == "" {
		branch = strings.TrimSpace(request.Branch)
	}
	if branch == "" {
		branch = interfaces.MAIN_BRANCH
	}

	objectType, err := ots.loadWritableObjectType(ctx, knID, branch, otID)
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

	identity := make(map[string]any, len(objectType.PrimaryKeys))
	subConditions := make([]map[string]any, 0, len(objectType.PrimaryKeys))
	primaryKeyParts := make([]string, 0, len(objectType.PrimaryKeys))
	outputFields := make([]string, 0, len(objectType.PrimaryKeys)+len(request.ExpectedCurrentValues))
	outputFieldSet := make(map[string]struct{}, cap(outputFields))
	addOutputField := func(field string) {
		if _, exists := outputFieldSet[field]; exists {
			return
		}
		outputFieldSet[field] = struct{}{}
		outputFields = append(outputFields, field)
	}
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
		identity[field] = normalized
		subConditions = append(subConditions, map[string]any{
			"field":      field,
			"operation":  "==",
			"value":      normalized,
			"value_from": "const",
		})
		addOutputField(field)
		primaryKeyParts = append(primaryKeyParts, fmt.Sprintf("%s=%v", primaryKey, value))
	}
	for key := range request.PrimaryKeyValues {
		if _, known := primaryKeySet[key]; !known {
			return nil, invalid("InstancePrimaryKeyUnknown",
				map[string]any{"objectType": objectTypeName, "key": key})
		}
	}
	for name := range request.ExpectedCurrentValues {
		if _, known := properties[name]; !known {
			return nil, invalid("InstancePropertyNotFound",
				map[string]any{"objectType": objectTypeName, "property": name})
		}
		addOutputField(instancePropertySourceField(properties[name], name))
	}

	// The worker cannot look up a deleted row. Only request declared properties.
	for _, p := range objectType.DataProperties {
		if p != nil && p.Name != "" {
			addOutputField(instancePropertySourceField(p, p.Name))
		}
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
	if !capability.validWriteTarget(instance, identity, docID) {
		return nil, invalid("InstanceNotWritable", map[string]any{"objectType": objectTypeName})
	}

	expectedSource := make(map[string]any, len(request.ExpectedCurrentValues))
	for name, expected := range request.ExpectedCurrentValues {
		property := properties[name]
		current := instance[instancePropertySourceField(property, name)]
		if !instanceValuesEqual(instancePropertyType(property), current, expected) {
			return nil, conflict("InstanceExpectedValueMismatch", map[string]any{
				"objectType": objectTypeName,
				"property":   name,
				"current":    formatInstanceValue(current),
				"expected":   formatInstanceValue(expected),
			})
		}
		normalized, _ := normalizeInstanceValue(instancePropertyType(property), expected)
		expectedSource[instancePropertySourceField(property, name)] = normalized
	}

	store, err := instanceStoreFor(ctx, ots.vbs, capability)
	if err != nil {
		return nil, err
	}
	// Use the start of the delete as the cleanup cutoff. The same key could already
	// be reused by the time the storage service returns a successful response.
	deleteStarted := time.Now().UnixMilli()
	if err := store.Delete(ctx, capability, docID, identity, expectedSource); err != nil {
		span.RecordError(err)
		return nil, ots.instanceWriteError(ctx, err, objectTypeName,
			strings.Join(primaryKeyParts, "|"),
			berrors.BknBackend_ObjectType_InternalError_DeleteInstanceFailed)
	}

	before := normalizedIdentity(capability, identity)
	for name, field := range capability.WritableFields {
		if value, ok := instance[field]; ok {
			before[name] = value
		}
	}
	return &interfaces.ObjectInstanceDeleteResult{
		EventWarning:     ots.publishInstance(ctx, interfaces.RuleTriggerEvent{
			KNID: knID, Branch: branch, ObjectTypeID: otID, Event: interfaces.RULE_TRIGGER_EVENT_DELETE,
			InstanceIdentity: normalizedIdentity(capability, identity), Before: before, CreateTime: deleteStarted,
		}),
		InstanceID:       docID,
		PrimaryKeyValues: request.PrimaryKeyValues,
	}, nil
}
