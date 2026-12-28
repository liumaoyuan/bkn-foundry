// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package object_type

import (
	"context"
	"errors"
	ms "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/logics/managed_storage"
	"net/http"
	"strings"
	"time"

	"github.com/openbkn-ai/bkn-foundry/comm-go/rest"

	berrors "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/errors"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/logics/permission"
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

	if err := ots.ensureManualInstanceDataSource(ctx, knID, branch, objectType); err != nil {
		return nil, err
	}
	key := instanceCapabilityKey(knID, branch, objectType.OTID)
	if capability, ok := ots.cachedInstanceCapability(key); ok && capability.matchesModel(objectType) {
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
	var resource *interfaces.VegaResource
	if source := objectType.DataSource; source != nil && strings.TrimSpace(source.ID) != "" && source.Type == interfaces.DATA_SOURCE_TYPE_RESOURCE {
		var err error
		resource, err = ots.vbs.GetResourceByID(ctx, source.ID)
		if err != nil {
			var statusErr *interfaces.VegaStatusError
			if errors.As(err, &statusErr) && statusErr.HTTPStatus == http.StatusForbidden {
				return nil, vegaForbiddenHTTPError(ctx, statusErr)
			}
			return nil, rest.NewHTTPError(ctx, http.StatusInternalServerError,
				berrors.BknBackend_ObjectType_InternalError).WithErrorDetails(err.Error())
		}
	}
	return InstanceCapabilityForResource(ctx, objectType, resource)
}

// InstanceCapabilityForResource applies the same key and mapping rules to
// import preflight and live writes, without populating the capability cache.
func InstanceCapabilityForResource(ctx context.Context, objectType *interfaces.ObjectType, resource *interfaces.VegaResource) (*InstanceCapability, error) {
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

	columns := map[string]string{}
	for _, c := range resource.SchemaDefinition {
		if c == nil {
			continue
		}
		columns[c.Name] = c.Name
		if c.OriginalName != "" {
			columns[c.OriginalName] = c.Name
		}
	}
	seenFields := map[string]bool{}
	properties := make(map[string]*interfaces.DataProperty, len(objectType.DataProperties))
	fieldTypes := make(map[string]string, len(objectType.DataProperties))
	writable := make(map[string]string, len(objectType.DataProperties))
	for _, property := range objectType.DataProperties {
		if property == nil || strings.TrimSpace(property.Name) == "" {
			continue
		}
		field := instancePropertySourceField(property, property.Name)
		if seenFields[field] || properties[property.Name] != nil || (len(columns) > 0 && columns[field] != field) {
			return nil, invalid("InstancePropertyNotFound", map[string]any{"objectType": objectTypeName, "property": property.Name})
		}
		seenFields[field] = true
		properties[property.Name] = property
		fieldTypes[property.Name] = property.Type
	}
	primaryKeys := make(map[string]struct{}, len(objectType.PrimaryKeys))
	identitySourceFields := make([]string, 0, len(objectType.PrimaryKeys))
	for _, primaryKey := range objectType.PrimaryKeys {
		if _, duplicate := primaryKeys[primaryKey]; duplicate || properties[primaryKey] == nil {
			return nil, invalid("InstancePrimaryKeyUnsupported", map[string]any{"objectType": objectTypeName})
		}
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

	if category == resourceCategoryTable {
		keys := map[string]bool{}
		for _, raw := range primaryKeyFields {
			name := raw
			if columns[raw] != "" {
				name = columns[raw]
			}
			keys[strings.ToLower(name)] = true
		}
		valid := len(keys) == len(identitySourceFields)
		for _, name := range identitySourceFields {
			valid = valid && keys[strings.ToLower(name)]
		}
		if !valid {
			return nil, invalid("InstancePrimaryKeyUnsupported", map[string]any{"objectType": objectTypeName})
		}
	}
	return &InstanceCapability{
		ObjectTypeID:         objectType.OTID,
		DataSource:           dataSource,
		ResourceCategory:     category,
		CanRead:              true,
		CanCreate:            true,
		CanUpdate:            len(writable) > 0,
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

func (ots *objectTypeService) loadWritableObjectType(ctx context.Context, knID, branch, otID string) (*interfaces.ObjectType, error) {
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

	if objectType == nil {
		return nil, rest.NewHTTPError(ctx, http.StatusNotFound, berrors.BknBackend_ObjectType_ObjectTypeNotFound)
	}
	return objectType, nil
}

func (ots *objectTypeService) GetInstanceEditorSchema(ctx context.Context, knID, branch, otID string) (*interfaces.InstanceEditorSchema, error) {
	ot, err := ots.loadWritableObjectType(ctx, knID, branch, otID)
	if err != nil {
		return nil, err
	}
	cap, err := ots.instanceCapability(ctx, knID, branch, ot)
	if err != nil {
		return nil, err
	}
	schema := &interfaces.InstanceEditorSchema{ObjectTypeID: otID, ObjectTypeName: ot.OTName, PrimaryKeys: cap.IdentityFields,
		CanCreate: cap.CanCreate, CanUpdate: cap.CanUpdate, CanDelete: cap.CanDelete}
	for _, p := range ot.DataProperties {
		if p == nil || strings.TrimSpace(p.Name) == "" {
			continue
		}
		_, editable := cap.WritableFields[p.Name]
		automatic := !editable && ms.AutoKey(ctx, ot, p.Name)
		schema.Fields = append(schema.Fields, interfaces.InstanceEditorField{AutoGenerated: automatic, Name: p.Name, DisplayName: p.DisplayName, Type: p.Type, PrimaryKey: !editable, Required: !editable && !automatic, Editable: editable})
	}
	return schema, nil
}

// Never reuse stale resource bindings after a concurrent object model update.
func (c *InstanceCapability) matchesModel(ot *interfaces.ObjectType) bool {
	if ot.DataSource == nil || ot.DataSource.ID != c.DataSource.ID || ot.DataSource.Type != c.DataSource.Type || len(ot.DataProperties) != len(c.FieldTypes) || len(ot.PrimaryKeys) != len(c.IdentityFields) {
		return false
	}
	fields := make(map[string]string, len(c.FieldTypes))
	for i, name := range ot.PrimaryKeys {
		if c.IdentityFields[i] != name {
			return false
		}
		fields[name] = c.IdentitySourceFields[i]
	}
	for k, v := range c.WritableFields {
		fields[k] = v
	}
	for _, p := range ot.DataProperties {
		if p == nil || fields[p.Name] != instancePropertySourceField(p, p.Name) || c.FieldTypes[p.Name] != p.Type {
			return false
		}
		delete(fields, p.Name)
	}
	return len(fields) == 0
}

// Vega treats commas in document IDs as separators on deletion. A single-instance
// write must never select multiple documents or a row with a different primary key.
func (c *InstanceCapability) validWriteTarget(row, identity map[string]any, docID string) bool {
	if c.ResourceCategory == resourceCategoryDataset &&
		(strings.TrimSpace(docID) == "" || strings.Contains(docID, ",")) {
		return false
	}
	for i, field := range c.IdentitySourceFields {
		if value, present := row[field]; present && !instanceValuesEqual(c.FieldTypes[c.IdentityFields[i]], value, identity[field]) {
			return false
		}
	}
	return true
}
