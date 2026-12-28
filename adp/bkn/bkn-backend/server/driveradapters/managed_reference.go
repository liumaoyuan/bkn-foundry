// Copyright openbkn.ai
//
// Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

package driveradapters

import (
	"context"

	i "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/logics"
	ms "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/logics/managed_storage"
)

// The many side holds the reference. Explicit mappings never enter this path.
func (r *restHandler) prepareDirectReference(ctx context.Context, rel *i.RelationType, source, target *i.ObjectType) error {
	owner, additions, err := ms.PlanDirectReference(ctx, rel, source, target)
	if err != nil {
		return err
	}
	if len(additions) == 0 {
		return nil
	}
	if owner.DataSource == nil || owner.DataSource.ID == "" {
		return ms.Problem(ctx, "protected_binding")
	}
	resource, err := logics.VBA.GetResourceByID(ctx, owner.DataSource.ID)
	if err != nil || resource == nil || resource.UpdateTime == 0 ||
		resource.SourceMetadata["bkn_owner_kn_id"] != rel.KNID || resource.SourceMetadata["bkn_owner_object_type_id"] != owner.OTID {
		return ms.Problem(ctx, "protected_binding")
	}
	change := &i.ResourceSyncRequest{ObjectVersion: owner.UpdateTime, ResourceVersion: resource.UpdateTime}
	for _, p := range additions {
		change.AddFields = append(change.AddFields, p.Name)
	}
	owner.DataProperties = append(owner.DataProperties, additions...)
	owner.ResourceSync = change
	if err := ValidateObjectType(ctx, owner, true); err != nil {
		return err
	}
	return r.updateObjectType(ctx, owner, true)
}
