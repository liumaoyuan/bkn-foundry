// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package object_type

import (
	"context"
	"errors"
	berrors "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/errors"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
	"github.com/openbkn-ai/bkn-foundry/comm-go/rest"
	"net/http"
)

// WriteInstanceBatch preserves order and isolates failures. No cross-resource transaction is implied.
func WriteInstanceBatch(ctx context.Context, ots interfaces.ObjectTypeService, knID, branch, otID, action string, items []interfaces.InstanceBatchItem) interfaces.InstanceBatchResult {
	var batch interfaces.InstanceBatchResult
	for index, item := range items {
		row := interfaces.InstanceBatchOutcome{Index: index, Action: action, Status: http.StatusOK}
		var err error
		if ctx.Err() != nil {
			err = ctx.Err()
		} else {
			row.Result, err = writeInstanceItem(ctx, ots, knID, branch, otID, item, &row)
		}
		if err != nil {
			batch.Failed++
			row.Result = nil
			row.Status = http.StatusInternalServerError
			row.ErrorCode = berrors.BknBackend_ObjectType_InternalError
			var httpErr *rest.HTTPError
			if errors.As(err, &httpErr) {
				row.Status = httpErr.HTTPCode
				row.ErrorCode = httpErr.BaseError.ErrorCode
			}
		} else {
			batch.Succeeded++
			if row.Action == "create" {
				row.Status = http.StatusCreated
			}
		}
		batch.Results = append(batch.Results, row)
	}
	return batch
}

func writeInstanceItem(ctx context.Context, ots interfaces.ObjectTypeService, knID, branch, otID string, item interfaces.InstanceBatchItem, row *interfaces.InstanceBatchOutcome) (any, error) {
	invalid := func() error {
		return rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_ObjectType_InvalidParameter)
	}
	create := func(properties map[string]any) (any, error) {
		return ots.CreateObjectInstance(ctx, knID, branch, otID, &interfaces.ObjectInstanceCreateRequest{Branch: branch, Properties: properties})
	}
	switch row.Action {
	case "create":
		if item.PrimaryKeyValues != nil || item.ExpectedCurrentValues != nil || len(item.Properties) == 0 {
			return nil, invalid()
		}
		return create(item.Properties)
	case "delete":
		if item.Properties != nil || len(item.PrimaryKeyValues) == 0 {
			return nil, invalid()
		}
		return ots.DeleteObjectInstance(ctx, knID, branch, otID, &interfaces.ObjectInstanceDeleteRequest{Branch: branch, PrimaryKeyValues: item.PrimaryKeyValues, ExpectedCurrentValues: item.ExpectedCurrentValues})
	case "update", "upsert":
		if len(item.PrimaryKeyValues) == 0 || len(item.Properties) == 0 {
			return nil, invalid()
		}
		result, err := ots.UpdateObjectInstanceProperties(ctx, knID, branch, otID, &interfaces.ObjectInstancePropertyUpdateRequest{Branch: branch, PrimaryKeyValues: item.PrimaryKeyValues, Properties: item.Properties, ExpectedCurrentValues: item.ExpectedCurrentValues})
		// Only an absent instance permits insertion. Never turn a failed precondition into a create.
		var he *rest.HTTPError
		if row.Action == "upsert" && len(item.ExpectedCurrentValues) == 0 && errors.As(err, &he) && he.HTTPCode == http.StatusNotFound && he.BaseError.ErrorCode == berrors.BknBackend_ObjectType_InstanceNotFound {
			props := map[string]any{}
			for k, v := range item.PrimaryKeyValues {
				props[k] = v
			}
			for k, v := range item.Properties {
				if _, exists := props[k]; exists {
					return nil, invalid()
				}
				props[k] = v
			}
			row.Action = "create"
			return create(props)
		}
		if err == nil {
			row.Action = "update"
		}
		return result, err
	default:
		return nil, invalid()
	}
}
