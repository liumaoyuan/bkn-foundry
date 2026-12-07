// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package object_type

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/openbkn-ai/bkn-foundry/comm-go/rest"

	berrors "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/errors"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
)

const (
	// instanceCapabilityTTL bounds how long a derived capability is reused. An
	// object type change invalidates it explicitly; the TTL covers resource
	// changes made in vega-backend, which BKN is never told about.
	instanceCapabilityTTL = 30 * time.Second

	resourceCategoryTable   = "table"
	resourceCategoryDataset = "dataset"
)

// InstanceCapability describes what the generic instance engine may do with an
// object type. It is derived from the object model and its backing resource, so
// callers never need to know whether the data lives in a dataset or a table.
type InstanceCapability struct {
	ObjectTypeID     string
	DataSource       *interfaces.ResourceInfo
	ResourceCategory string
	CanRead          bool
	CanCreate        bool
	CanUpdate        bool
	CanDelete        bool
	// IdentityFields are the object-model primary key names in declaration order.
	IdentityFields []string
	// IdentitySourceFields maps each identity field to the resource field it is
	// stored in, in the same order as IdentityFields.
	IdentitySourceFields []string
	// WritableFields maps a non-key object-model property to its resource field.
	WritableFields map[string]string
	// FieldTypes maps every object-model property to its declared type.
	FieldTypes map[string]string
	// PrimaryKeyFields are the resource's primary key fields as vega reports them.
	// Row writes require them; the object model's keys decide the values sent.
	PrimaryKeyFields []string
}

type instanceCapabilityEntry struct {
	capability *InstanceCapability
	expiresAt  time.Time
}

func instanceCapabilityKey(knID, branch, otID string) string {
	return knID + "/" + branch + "/" + otID
}

// instanceCapability returns the cached capability for an object type, building
// it on first use. Callers pass the object type they already loaded, so the
// expensive part is the backing resource lookup.
func (ots *objectTypeService) instanceCapability(ctx context.Context, knID, branch string,
	objectType *interfaces.ObjectType) (*InstanceCapability, error) {

	key := instanceCapabilityKey(knID, branch, objectType.OTID)
	if capability, ok := ots.cachedInstanceCapability(key); ok {
		return capability, nil
	}

	capability, err := ots.buildInstanceCapability(ctx, objectType)
	if err != nil {
		return nil, err
	}
	ots.storeInstanceCapability(key, capability)
	return capability, nil
}

// InvalidateInstanceCapability drops the cached capability for one object type.
// It is called after the object model changes, so the next instance operation
// sees the new properties or data source without a restart.
func (ots *objectTypeService) InvalidateInstanceCapability(knID, branch, otID string) {
	ots.instanceCapMu.Lock()
	delete(ots.instanceCapCache, instanceCapabilityKey(knID, branch, otID))
	ots.instanceCapMu.Unlock()
}

// invalidateInstanceCapabilities drops every cached capability in one branch,
// which is what a whole-branch delete or restore needs.
func (ots *objectTypeService) invalidateInstanceCapabilities(knID, branch string) {
	prefix := instanceCapabilityKey(knID, branch, "")
	ots.instanceCapMu.Lock()
	for key := range ots.instanceCapCache {
		if strings.HasPrefix(key, prefix) {
			delete(ots.instanceCapCache, key)
		}
	}
	ots.instanceCapMu.Unlock()
}

func (ots *objectTypeService) cachedInstanceCapability(key string) (*InstanceCapability, bool) {
	ots.instanceCapMu.RLock()
	entry, ok := ots.instanceCapCache[key]
	ots.instanceCapMu.RUnlock()
	if !ok || entry.capability == nil || time.Now().After(entry.expiresAt) {
		return nil, false
	}
	return entry.capability, true
}

func (ots *objectTypeService) storeInstanceCapability(key string, capability *InstanceCapability) {
	ots.instanceCapMu.Lock()
	if ots.instanceCapCache == nil {
		ots.instanceCapCache = make(map[string]instanceCapabilityEntry)
	}
	ots.instanceCapCache[key] = instanceCapabilityEntry{
		capability: capability,
		expiresAt:  time.Now().Add(instanceCapabilityTTL),
	}
	ots.instanceCapMu.Unlock()
}

func (ots *objectTypeService) buildInstanceCapability(ctx context.Context,
	objectType *interfaces.ObjectType) (*InstanceCapability, error) {

	objectTypeName := objectType.OTName
	if objectTypeName == "" {
		objectTypeName = objectType.OTID
	}
	invalid := func(name string, data map[string]any) error {
		return rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_ObjectType_InvalidParameter).
			WithErrorDetails(invalidParameterDetail(ctx, name, data))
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

	resource, err := ots.vbs.GetResourceByID(ctx, dataSource.ID)
	if err != nil {
		var statusErr *interfaces.VegaStatusError
		if errors.As(err, &statusErr) && statusErr.HTTPStatus == http.StatusForbidden {
			return nil, vegaForbiddenHTTPError(ctx, statusErr)
		}
		return nil, rest.NewHTTPError(ctx, http.StatusInternalServerError,
			berrors.BknBackend_ObjectType_InternalError).WithErrorDetails(err.Error())
	}
	if resource == nil {
		return nil, invalid("ResourceNotFound",
			map[string]any{"objectType": objectTypeName, "resource": dataSource.ID})
	}

	category := strings.TrimSpace(resource.Category)
	if category != resourceCategoryTable && category != resourceCategoryDataset {
		return nil, invalid("InstanceResourceCategoryUnsupported", map[string]any{
			"objectType": objectTypeName,
			"category":   category,
		})
	}

	if len(objectType.PrimaryKeys) == 0 {
		return nil, invalid("InstancePrimaryKeyUnsupported", map[string]any{"objectType": objectTypeName})
	}

	properties := make(map[string]*interfaces.DataProperty, len(objectType.DataProperties))
	fieldTypes := make(map[string]string, len(objectType.DataProperties))
	writable := make(map[string]string, len(objectType.DataProperties))
	for _, property := range objectType.DataProperties {
		if property == nil || strings.TrimSpace(property.Name) == "" {
			continue
		}
		properties[property.Name] = property
		fieldTypes[property.Name] = property.Type
	}
	primaryKeys := make(map[string]struct{}, len(objectType.PrimaryKeys))
	identitySourceFields := make([]string, 0, len(objectType.PrimaryKeys))
	for _, primaryKey := range objectType.PrimaryKeys {
		primaryKeys[primaryKey] = struct{}{}
		identitySourceFields = append(identitySourceFields,
			instancePropertySourceField(properties[primaryKey], primaryKey))
	}
	for name, property := range properties {
		if _, isPrimaryKey := primaryKeys[name]; isPrimaryKey {
			continue
		}
		writable[name] = instancePropertySourceField(property, name)
	}

	primaryKeyFields := resolveVegaPrimaryKeyFields(resource)
	if category == resourceCategoryTable && len(primaryKeyFields) == 0 {
		return nil, invalid("InstancePrimaryKeyMetadataUnavailable",
			map[string]any{"objectType": objectTypeName, "resource": dataSource.ID})
	}

	return &InstanceCapability{
		ObjectTypeID:         objectType.OTID,
		DataSource:           dataSource,
		ResourceCategory:     category,
		CanRead:              true,
		CanCreate:            true,
		CanUpdate:            true,
		CanDelete:            true,
		IdentityFields:       append([]string(nil), objectType.PrimaryKeys...),
		IdentitySourceFields: identitySourceFields,
		WritableFields:       writable,
		FieldTypes:           fieldTypes,
		PrimaryKeyFields:     primaryKeyFields,
	}, nil
}

// resolveVegaPrimaryKeyFields mirrors vega-backend's own precedence: explicit
// index configuration first, then the discovered source metadata.
func resolveVegaPrimaryKeyFields(resource *interfaces.VegaResource) []string {
	if resource == nil {
		return nil
	}
	if resource.IndexConfig != nil {
		if names := uniqueNonEmptyStrings(resource.IndexConfig.PrimaryKeyFields); len(names) > 0 {
			return names
		}
	}
	if resource.SourceMetadata == nil {
		return nil
	}
	switch keys := resource.SourceMetadata["primary_keys"].(type) {
	case []string:
		return uniqueNonEmptyStrings(keys)
	case []any:
		names := make([]string, 0, len(keys))
		for _, key := range keys {
			if text, ok := key.(string); ok {
				names = append(names, text)
			}
		}
		return uniqueNonEmptyStrings(names)
	default:
		return nil
	}
}

func uniqueNonEmptyStrings(names []string) []string {
	seen := make(map[string]struct{}, len(names))
	result := make([]string, 0, len(names))
	for _, name := range names {
		name = strings.TrimSpace(name)
		if name == "" {
			continue
		}
		if _, exists := seen[name]; exists {
			continue
		}
		seen[name] = struct{}{}
		result = append(result, name)
	}
	return result
}
