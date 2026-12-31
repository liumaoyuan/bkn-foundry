// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package object_type

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"

	"github.com/openbkn-ai/bkn-foundry/comm-go/rest"

	berrors "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/errors"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces/data_type"
	ms "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/logics/managed_storage"
)

const manualInstanceResourceNamePrefix = "实例存储 · "

var registeredKNProxyMutationPublisher struct {
	sync.RWMutex
	publisher interfaces.KNProxyMutationPublisher
}

// RegisterKNProxyMutationPublisher connects the knowledge network's proxy
// publication lifecycle to the object-type package without introducing an
// import cycle. Main-branch instance storage bindings must be published before
// ontology-query can read them through the managed proxy.
func RegisterKNProxyMutationPublisher(publisher interfaces.KNProxyMutationPublisher) {
	registeredKNProxyMutationPublisher.Lock()
	registeredKNProxyMutationPublisher.publisher = publisher
	registeredKNProxyMutationPublisher.Unlock()
}

func (ots *objectTypeService) knProxyMutationPublisher() interfaces.KNProxyMutationPublisher {
	if ots.knp != nil {
		return ots.knp
	}
	registeredKNProxyMutationPublisher.RLock()
	defer registeredKNProxyMutationPublisher.RUnlock()
	return registeredKNProxyMutationPublisher.publisher
}

// ensureManualInstanceDataSource gives an unbound object type a platform-owned
// dataset on first write. The deterministic ID makes retries idempotent, while
// the returned binding still goes through the normal object-model publication
// path so ontology-query receives the same proxy grants as any imported table.
func (ots *objectTypeService) ensureManualInstanceDataSource(ctx context.Context,
	knID, branch string, objectType *interfaces.ObjectType) error {
	if objectType == nil || hasConfiguredDataSource(objectType.DataSource) {
		return nil
	}

	ots.manualInstanceMu.Lock()
	defer ots.manualInstanceMu.Unlock()
	if hasConfiguredDataSource(objectType.DataSource) {
		return nil
	}

	// An unbound managed object may have lost its binding. Never replace its
	// physical table with a different dataset during an instance write.
	target, err := ms.Network(ctx, knID, branch)
	if err != nil {
		return err
	}
	if target.Generation != "" {
		return ms.Problem(ctx, "missing_resource")
	}
	if err := ots.ensureManualInstanceCatalog(ctx); err != nil {
		return err
	}
	resource, err := manualInstanceResourceRequest(ctx, knID, branch, objectType)
	if err != nil {
		return err
	}
	created := false
	existing, err := ots.vbs.GetResourceByID(ctx, resource.ID)
	if err != nil {
		return mapManualInstanceResourceReadError(ctx, err)
	}
	if existing == nil {
		if err := ots.vbs.CreateResource(ctx, resource); err != nil {
			// Another request may have created the deterministic resource after
			// our lookup. Re-read before surfacing the original failure.
			existing, lookupErr := ots.vbs.GetResourceByID(ctx, resource.ID)
			if lookupErr == nil && existing != nil {
				resource = existing
			} else {
				return rest.NewHTTPError(ctx, http.StatusInternalServerError,
					berrors.BknBackend_ObjectType_InternalError).WithErrorDetails(err.Error())
			}
		} else {
			created = true
		}
	} else {
		resource = existing
	}

	if resource == nil || strings.TrimSpace(resource.ID) == "" {
		return rest.NewHTTPError(ctx, http.StatusInternalServerError,
			berrors.BknBackend_ObjectType_InternalError).WithErrorDetails("manual instance resource is missing")
	}
	if strings.TrimSpace(resource.Category) != "" &&
		strings.TrimSpace(resource.Category) != resourceCategoryDataset {
		return rest.NewHTTPError(ctx, http.StatusBadRequest,
			berrors.BknBackend_ObjectType_InvalidParameter).
			WithErrorDetails(invalidParameterDetail(ctx, "InstanceResourceCategoryUnsupported", map[string]any{
				"objectType": objectType.OTID,
				"category":   resource.Category,
			}))
	}
	if strings.TrimSpace(resource.Name) == "" {
		resource.Name = manualInstanceResourceName(objectType)
	}

	previousDataSource := objectType.DataSource
	objectType.DataSource = &interfaces.ResourceInfo{
		ID:   resource.ID,
		Name: resource.Name,
		Type: interfaces.DATA_SOURCE_TYPE_RESOURCE,
	}
	if objectType.KNID == "" {
		objectType.KNID = knID
	}
	if objectType.Branch == "" {
		objectType.Branch = branch
	}

	if err := ots.publishManualInstanceBinding(ctx, objectType); err != nil {
		objectType.DataSource = previousDataSource
		if created {
			_ = ots.vbs.DeleteResource(context.WithoutCancel(ctx), resource.ID)
		}
		return err
	}
	ots.InvalidateInstanceCapability(knID, branch, objectType.OTID)
	return nil
}

func hasConfiguredDataSource(dataSource *interfaces.ResourceInfo) bool {
	return dataSource != nil && strings.TrimSpace(dataSource.ID) != ""
}

func (ots *objectTypeService) ensureManualInstanceCatalog(ctx context.Context) error {
	catalogCtx := context.WithValue(ctx, interfaces.ACCOUNT_INFO_KEY, interfaces.AccountInfo{
		ID:   interfaces.ADMIN_ACCOUNT_ID,
		Type: interfaces.ADMIN_ACCOUNT_TYPE,
	})
	catalog, err := ots.vbs.GetCatalogByID(catalogCtx, interfaces.BKN_INSTANCE_CATALOG_ID)
	if err != nil {
		return rest.NewHTTPError(ctx, http.StatusInternalServerError,
			berrors.BknBackend_ObjectType_InternalError).WithErrorDetails(err.Error())
	}
	if catalog != nil {
		return nil
	}
	_, createErr := ots.vbs.CreateCatalog(catalogCtx, &interfaces.CatalogRequest{
		ID:          interfaces.BKN_INSTANCE_CATALOG_ID,
		Name:        interfaces.BKN_INSTANCE_CATALOG_NAME,
		Description: "BKN 手动实例存储的逻辑命名空间",
		Tags:        []string{"BKN", "manual-instance"},
		Enabled:     true,
		Builtin:     false,
	})
	if createErr == nil {
		return nil
	}
	// A concurrent initializer may have won the create race.
	if catalog, lookupErr := ots.vbs.GetCatalogByID(catalogCtx,
		interfaces.BKN_INSTANCE_CATALOG_ID); lookupErr == nil && catalog != nil {
		return nil
	}
	return rest.NewHTTPError(ctx, http.StatusInternalServerError,
		berrors.BknBackend_ObjectType_InternalError).WithErrorDetails(createErr.Error())
}

func (ots *objectTypeService) publishManualInstanceBinding(ctx context.Context,
	objectType *interfaces.ObjectType) error {
	change := &interfaces.KN{
		KNID:        objectType.KNID,
		Branch:      objectType.Branch,
		ObjectTypes: []*interfaces.ObjectType{objectType},
	}
	mutate := func(mutationCtx context.Context, tx *sql.Tx) error {
		// The data source was just created for this object type. Avoid strict
		// external validation here so an unrelated tool reference cannot block
		// the local manual-instance path.
		return ots.UpdateObjectType(mutationCtx, tx, objectType, false)
	}
	if publisher := ots.knProxyMutationPublisher(); publisher != nil {
		return publisher.PublishKNChildMutation(ctx, change, interfaces.ImportMode_Overwrite, mutate)
	}
	return mutate(ctx, nil)
}

func mapManualInstanceResourceReadError(ctx context.Context, err error) error {
	var statusErr *interfaces.VegaStatusError
	if errors.As(err, &statusErr) && statusErr.HTTPStatus == http.StatusForbidden {
		return vegaForbiddenHTTPError(ctx, statusErr)
	}
	return rest.NewHTTPError(ctx, http.StatusInternalServerError,
		berrors.BknBackend_ObjectType_InternalError).WithErrorDetails(err.Error())
}

func manualInstanceResourceID(knID, branch string, objectType *interfaces.ObjectType) string {
	identity := knID + "\x00" + branch + "\x00" + objectType.OTID + "\x00" +
		strconv.FormatInt(objectType.CreateTime, 10)
	sum := sha256.Sum256([]byte(identity))
	return "bkn_manual_instance_" + hex.EncodeToString(sum[:8])
}

func manualInstanceResourceName(objectType *interfaces.ObjectType) string {
	name := strings.TrimSpace(objectType.OTName)
	if name == "" {
		name = strings.TrimSpace(objectType.OTID)
	}
	value := manualInstanceResourceNamePrefix + name
	runes := []rune(value)
	if len(runes) > interfaces.OBJECT_NAME_MAX_LENGTH {
		value = string(runes[:interfaces.OBJECT_NAME_MAX_LENGTH])
	}
	return value
}

func manualInstanceResourceRequest(ctx context.Context, knID, branch string, objectType *interfaces.ObjectType) (
	*interfaces.VegaResource, error) {

	objectTypeName := objectType.OTName
	if strings.TrimSpace(objectTypeName) == "" {
		objectTypeName = objectType.OTID
	}
	invalid := func(name string) error {
		return rest.NewHTTPError(ctx, http.StatusBadRequest,
			berrors.BknBackend_ObjectType_InvalidParameter).
			WithErrorDetails(invalidParameterDetail(ctx, name, map[string]any{
				"objectType": objectTypeName,
			}))
	}
	if len(objectType.PrimaryKeys) == 0 {
		return nil, invalid("InstancePrimaryKeyUnsupported")
	}

	properties := make(map[string]*interfaces.DataProperty, len(objectType.DataProperties))
	schema := make([]*interfaces.Property, 0, len(objectType.DataProperties))
	seenSourceFields := make(map[string]struct{}, len(objectType.DataProperties))
	for _, property := range objectType.DataProperties {
		if property == nil || strings.TrimSpace(property.Name) == "" {
			continue
		}
		if properties[property.Name] != nil {
			return nil, invalid("InstancePropertyNotFound")
		}
		sourceField := strings.TrimSpace(instancePropertySourceField(property, property.Name))
		if sourceField == "" {
			return nil, invalid("InstancePropertyNotFound")
		}
		if _, duplicate := seenSourceFields[sourceField]; duplicate {
			return nil, invalid("InstancePropertyNotFound")
		}
		properties[property.Name] = property
		seenSourceFields[sourceField] = struct{}{}
		schema = append(schema, manualInstanceResourceProperty(property, sourceField, len(schema)))
	}

	seenPrimaryKeys := make(map[string]struct{}, len(objectType.PrimaryKeys))
	for _, primaryKey := range objectType.PrimaryKeys {
		if _, duplicate := seenPrimaryKeys[primaryKey]; duplicate {
			return nil, invalid("InstancePrimaryKeyUnsupported")
		}
		if properties[primaryKey] == nil {
			return nil, invalid("InstancePrimaryKeyUnsupported")
		}
		seenPrimaryKeys[primaryKey] = struct{}{}
	}
	if len(schema) == 0 {
		return nil, invalid("InstancePropertyNotFound")
	}

	return &interfaces.VegaResource{
		ID:               manualInstanceResourceID(knID, branch, objectType),
		CatalogID:        interfaces.BKN_INSTANCE_CATALOG_ID,
		Name:             manualInstanceResourceName(objectType),
		Description:      "知识网络对象类的手动实例存储",
		Category:         resourceCategoryDataset,
		Tags:             []string{"BKN", "manual-instance"},
		SchemaDefinition: schema,
		IndexConfig: &interfaces.VegaResourceIndexConfig{
			DefaultFulltextAnalyzer: "standard",
		},
	}, nil
}

func manualInstanceResourceProperty(property *interfaces.DataProperty, sourceField string,
	index int) *interfaces.Property {

	propertyType := manualInstanceDatasetType(property.Type)
	result := &interfaces.Property{
		Name:         sourceField,
		Type:         propertyType,
		DisplayName:  strings.TrimSpace(property.DisplayName),
		OriginalName: sourceField,
		Description:  property.Comment,
	}
	if result.DisplayName == "" {
		result.DisplayName = property.Name
	}
	switch strings.ToLower(propertyType) {
	case data_type.DATATYPE_STRING, data_type.DATATYPE_KEYWORD, data_type.DATATYPE_IP:
		result.Features = append(result.Features, interfaces.PropertyFeature{
			FeatureName: fmt.Sprintf("keyword_%d", index),
			DisplayName: sourceField,
			FeatureType: interfaces.FieldFeatureType_Keyword,
			Description: "用于实例筛选和精确匹配",
			IsDefault:   true,
			Config: map[string]any{
				interfaces.FIELD_KEYWORD_PROPERTY_IGNORE_ABOVE: interfaces.FIELD_KEYWORD_PROPERTY_IGNORE_ABOVE_VALUE,
			},
		})
	case data_type.DATATYPE_TEXT:
		result.Features = append(result.Features,
			interfaces.PropertyFeature{
				FeatureName: fmt.Sprintf("keyword_%d", index),
				DisplayName: sourceField,
				FeatureType: interfaces.FieldFeatureType_Keyword,
				Description: "用于实例筛选和精确匹配",
				IsDefault:   true,
				Config: map[string]any{
					interfaces.FIELD_KEYWORD_PROPERTY_IGNORE_ABOVE: interfaces.FIELD_KEYWORD_PROPERTY_IGNORE_ABOVE_VALUE,
				},
			},
			interfaces.PropertyFeature{
				FeatureName: fmt.Sprintf("fulltext_%d", index),
				DisplayName: sourceField,
				FeatureType: interfaces.FieldFeatureType_Fulltext,
				Description: "用于实例全文搜索",
				IsDefault:   true,
				Config:      map[string]any{"analyzer": "standard"},
			})
	}
	return result
}

func manualInstanceDatasetType(propertyType string) string {
	switch strings.ToLower(strings.TrimSpace(propertyType)) {
	case "", "string":
		return data_type.DATATYPE_STRING
	case data_type.INT, data_type.BIGINT, "long":
		return data_type.DATATYPE_INTEGER
	case data_type.DOUBLE, data_type.REAL, data_type.NUMBER, data_type.NUMERIC:
		return data_type.DATATYPE_FLOAT
	case "bool":
		return data_type.DATATYPE_BOOLEAN
	default:
		return strings.ToLower(strings.TrimSpace(propertyType))
	}
}
