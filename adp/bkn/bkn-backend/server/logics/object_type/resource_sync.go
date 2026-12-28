// Copyright openbkn.ai
//
// Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

package object_type

import (
	"context"
	"database/sql"
	"errors"
	"net/http"
	"slices"
	"strings"

	berrors "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/errors"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
	"github.com/openbkn-ai/bkn-foundry/comm-go/rest"
)

type bindingAccess interface {
	ResourceShared(context.Context, *sql.Tx, *interfaces.ObjectType) (bool, error)
	LockObjectVersion(context.Context, *sql.Tx, *interfaces.ObjectType) (int64, error)
}

func (ots *objectTypeService) ResourceShared(ctx context.Context, ot *interfaces.ObjectType) (bool, error) {
	access, ok := ots.ota.(bindingAccess)
	if !ok {
		return true, errors.New("resource usage unavailable")
	}
	return access.ResourceShared(ctx, nil, ot)
}

// A rename keeps its physical key. Only compare key membership after mapping.
func physicalKeys(ot *interfaces.ObjectType) []string {
	keys := slices.Clone(ot.PrimaryKeys)
	for i, key := range keys {
		for _, p := range ot.DataProperties {
			if p != nil && p.Name == key && p.MappedField != nil {
				keys[i] = p.MappedField.Name
				break
			}
		}
	}
	slices.Sort(keys)
	return keys
}

func planObjectResourceChange(before, after *interfaces.ObjectType, confirmation *interfaces.ResourceSyncRequest) (*interfaces.ObjectResourceChange, error) {
	if before == nil || after == nil || confirmation == nil ||
		before.KNID != after.KNID || before.Branch != after.Branch || before.OTID != after.OTID ||
		before.DataSource == nil || after.DataSource == nil || before.DataSource.ID == "" ||
		before.DataSource.ID != after.DataSource.ID || before.DataSource.Type != interfaces.DATA_SOURCE_TYPE_RESOURCE ||
		after.DataSource.Type != interfaces.DATA_SOURCE_TYPE_RESOURCE || before.UpdateTime != confirmation.ObjectVersion ||
		confirmation.ObjectVersion <= 0 || confirmation.ResourceVersion <= 0 {
		return nil, errors.New("object version or resource binding changed")
	}
	if !slices.Equal(physicalKeys(before), physicalKeys(after)) {
		return nil, errors.New("changing primary keys is not supported")
	}
	change := &interfaces.ObjectResourceChange{Network: after.KNID, Object: after.OTID, Version: confirmation.ResourceVersion}
	if before.OTName != after.OTName {
		next := after.OTName
		if strings.HasSuffix(before.DataSource.Name, "_"+before.OTName) {
			next = strings.TrimSuffix(before.DataSource.Name, before.OTName) + after.OTName
		}
		change.Name = &next
	}
	if before.Comment != after.Comment {
		change.Description = &after.Comment
	}
	previous := map[string]*interfaces.DataProperty{}
	types := map[string]string{}
	for _, p := range before.DataProperties {
		if p == nil {
			continue
		}
		types[p.Name] = p.Type
		if p.MappedField != nil {
			previous[p.MappedField.Name] = p
		}
	}
	add := map[string]bool{}
	for _, name := range confirmation.AddFields {
		if name == "" || add[name] {
			return nil, errors.New("invalid or duplicate column addition")
		}
		add[name] = true
	}
	used := map[string]bool{}
	for _, p := range after.DataProperties {
		if p == nil || p.MappedField == nil || p.MappedField.Name == "" || used[p.MappedField.Name] {
			return nil, errors.New("a unique mapping is required for each property")
		}
		name := p.MappedField.Name
		used[name] = true
		old := previous[name]
		if (old != nil && old.Type != p.Type) || (types[p.Name] != "" && types[p.Name] != p.Type) || p.MappedField.Type != p.Type {
			return nil, errors.New("changing field types is not supported")
		}
		field := interfaces.ObjectFieldChange{Name: name, Type: p.Type, Add: add[name]}
		if field.Add {
			if old != nil || name != p.Name {
				return nil, errors.New("only new same-name columns may be added")
			}
			delete(add, name)
		}
		if field.Add || (old != nil && p.DisplayName != old.DisplayName) {
			field.DisplayName = &p.DisplayName
		}
		if field.Add || (old != nil && p.Comment != old.Comment) {
			field.Description = &p.Comment
		}
		if field.Add || field.DisplayName != nil || field.Description != nil {
			change.Fields = append(change.Fields, field)
		}
	}
	if len(add) > 0 {
		return nil, errors.New("unmapped column additions")
	}
	return change, nil
}

func (ots *objectTypeService) confirmResourceSync(ctx context.Context, tx *sql.Tx, before, after *interfaces.ObjectType, confirmation *interfaces.ResourceSyncRequest) error {
	conflict := func(detail string) error {
		return rest.NewHTTPError(ctx, http.StatusConflict, berrors.BknBackend_ObjectType_InvalidParameter).WithErrorDetails(detail)
	}
	change, err := planObjectResourceChange(before, after, confirmation)
	if err != nil {
		return conflict(err.Error())
	}
	access, ok := ots.ota.(bindingAccess)
	if !ok || tx == nil {
		return conflict("cannot verify object binding")
	}
	revision, err := access.LockObjectVersion(ctx, tx, before)
	if err != nil || revision != confirmation.ObjectVersion {
		return conflict("object changed, reload before saving")
	}
	shared, err := access.ResourceShared(ctx, tx, before)
	if err != nil || shared {
		return conflict("resource is shared or ownership cannot be verified")
	}
	if change.Name == nil && change.Description == nil && len(change.Fields) == 0 {
		return nil
	}
	syncer, ok := ots.vbs.(interfaces.ObjectResourceSyncer)
	if !ok {
		return conflict("resource synchronization unavailable")
	}
	status, err := syncer.SyncObjectResource(ctx, before.DataSource.ID, change)
	if status == http.StatusForbidden {
		return rest.NewHTTPError(ctx, http.StatusForbidden, rest.PublicError_Forbidden)
	}
	if status == http.StatusConflict {
		return conflict("resource changed, review the latest version")
	}
	if err != nil || status != http.StatusOK {
		return rest.NewHTTPError(ctx, http.StatusBadGateway, berrors.BknBackend_ObjectType_InternalError).WithErrorDetails("resource synchronization failed; check the source table and permissions before retrying")
	}
	if change.Name != nil {
		after.DataSource.Name = *change.Name
	}
	return nil
}
