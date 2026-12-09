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

	"github.com/openbkn-ai/bkn-foundry/comm-go/rest"

	berrors "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/errors"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
)

// errInstanceDocumentIDUnavailable is returned when a dataset write needs the
// document ID the pre-read did not supply. Dataset documents are addressed by
// that ID, so the write cannot be expressed without it.
var errInstanceDocumentIDUnavailable = errors.New("dataset instance document ID is unavailable")

// InstanceStore writes one object instance to the resource behind an object
// type. Values, identity and patch are keyed by resource field names; mapping
// object-model names belongs to the caller.
type InstanceStore interface {
	// Create writes one instance and returns the dataset document ID when the
	// resource has one. A table returns an empty ID: its identity is the primary
	// key, not a generated document.
	Create(ctx context.Context, capability *InstanceCapability, values map[string]any) (string, error)
	// Update writes one instance selected by instanceID or identity. It returns
	// the document ID when the resource has one.
	Update(ctx context.Context, capability *InstanceCapability, instanceID string,
		identity, patch, expected map[string]any) (string, error)
	// Delete removes one instance selected by instanceID or identity.
	Delete(ctx context.Context, capability *InstanceCapability, instanceID string,
		identity, expected map[string]any) error
}

// instanceStoreFor selects the adapter by resource category. Capability
// derivation already restricts the category, so reaching the default branch is
// a bug in the caller's flow rather than user input.
func instanceStoreFor(ctx context.Context, vbs interfaces.VegaBackendService,
	capability *InstanceCapability) (InstanceStore, error) {

	switch capability.ResourceCategory {
	case resourceCategoryDataset:
		return datasetInstanceStore{vbs: vbs}, nil
	case resourceCategoryTable:
		return tableInstanceStore{vbs: vbs}, nil
	default:
		return nil, rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_ObjectType_InvalidParameter).
			WithErrorDetails(invalidParameterDetail(ctx, "InstanceResourceCategoryUnsupported", map[string]any{
				"objectType": capability.ObjectTypeID,
				"category":   capability.ResourceCategory,
			}))
	}
}

// buildInstanceIdentity maps object-model primary key values to the resource
// fields that identify the stored row. The order follows the capability.
func buildInstanceIdentity(capability *InstanceCapability, primaryKeyValues map[string]any) (map[string]any, error) {
	identity := make(map[string]any, len(capability.IdentityFields))
	for index, name := range capability.IdentityFields {
		value, present := primaryKeyValues[name]
		if !present || isBlankInstanceValue(value) {
			return nil, fmt.Errorf("primary key %s is missing", name)
		}
		identity[capability.IdentitySourceFields[index]] = value
	}
	return identity, nil
}

type datasetInstanceStore struct {
	vbs interfaces.VegaBackendService
}

func (s datasetInstanceStore) Create(ctx context.Context,
	capability *InstanceCapability, values map[string]any) (string, error) {

	generatedID, err := uuid.NewV7()
	if err != nil {
		return "", err
	}
	docID := generatedID.String()
	if err := s.vbs.WriteDatasetDocument(ctx, capability.DataSource.ID, docID, values); err != nil {
		return "", err
	}
	return docID, nil
}

func (s datasetInstanceStore) Update(ctx context.Context, capability *InstanceCapability,
	instanceID string, _, patch, _ map[string]any) (string, error) {

	if strings.TrimSpace(instanceID) == "" {
		return "", errInstanceDocumentIDUnavailable
	}
	if err := s.vbs.PatchDatasetDocument(ctx, capability.DataSource.ID, instanceID, patch); err != nil {
		return "", err
	}
	return instanceID, nil
}

func (s datasetInstanceStore) Delete(ctx context.Context, capability *InstanceCapability,
	instanceID string, _, _ map[string]any) error {

	if strings.TrimSpace(instanceID) == "" {
		return errInstanceDocumentIDUnavailable
	}
	return s.vbs.DeleteDatasetDocumentByID(ctx, capability.DataSource.ID, instanceID)
}

type tableInstanceStore struct {
	vbs interfaces.VegaBackendService
}

func (s tableInstanceStore) Create(ctx context.Context,
	capability *InstanceCapability, values map[string]any) (string, error) {

	_, err := s.vbs.CreateTableRow(ctx, capability.DataSource.ID,
		&interfaces.TableRowCreateRequest{Values: values})
	if err != nil {
		return "", err
	}
	return "", nil
}

func (s tableInstanceStore) Update(ctx context.Context, capability *InstanceCapability,
	_ string, identity, patch, expected map[string]any) (string, error) {

	_, err := s.vbs.UpdateTableRow(ctx, capability.DataSource.ID, &interfaces.TableRowUpdateRequest{
		Identity: identity,
		Patch:    patch,
		Expected: expected,
	})
	if err != nil {
		return "", err
	}
	return "", nil
}

func (s tableInstanceStore) Delete(ctx context.Context, capability *InstanceCapability,
	_ string, identity, expected map[string]any) error {

	_, err := s.vbs.DeleteTableRow(ctx, capability.DataSource.ID, &interfaces.TableRowDeleteRequest{
		Identity: identity,
		Expected: expected,
	})
	return err
}
