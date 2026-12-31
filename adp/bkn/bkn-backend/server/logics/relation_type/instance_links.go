// Copyright openbkn.ai
//
// Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

package relation_type

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"strings"

	"github.com/openbkn-ai/bkn-foundry/comm-go/rest"

	berrors "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/errors"
	i "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/logics/object_type"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/logics/permission"
)

func linkError(ctx context.Context, status int, detail string) error {
	return rest.NewHTTPError(ctx, status, berrors.BknBackend_RelationType_InvalidParameter).WithErrorDetails(detail)
}

func linkDependencyError(ctx context.Context, err error) error {
	var status *i.VegaStatusError
	if errors.As(err, &status) && status.HTTPStatus == http.StatusForbidden {
		return rest.NewHTTPError(ctx, http.StatusForbidden, rest.PublicError_Forbidden)
	}
	if errors.As(err, &status) && (status.HTTPStatus == 400 || status.HTTPStatus == 409) {
		return linkError(ctx, status.HTTPStatus, "RelationLinkWriteRejected")
	}
	return rest.NewHTTPError(ctx, http.StatusBadGateway, berrors.BknBackend_RelationType_InternalError)
}

type linkSide struct {
	id     string
	fields map[string]string // endpoint property -> bridge column
	values map[string]any
}

func linkSides(rt *i.RelationType, mapping *i.InDirectMapping, req i.RelationLinkRequest) ([]linkSide, []string, bool) {
	sides := []linkSide{
		{rt.SourceObjectTypeID, map[string]string{}, req.Source},
		{rt.TargetObjectTypeID, map[string]string{}, req.Target},
	}
	seen := map[string]bool{}
	var columns []string
	for index, rules := range [][]i.Mapping{mapping.SourceMappingRules, mapping.TargetMappingRules} {
		if len(rules) == 0 {
			return nil, nil, false
		}
		for _, rule := range rules {
			key, col := rule.SourceProp.Name, rule.TargetProp.Name
			if index == 1 {
				key, col = col, key
			}
			if key == "" || col == "" || seen[col] || sides[index].fields[key] != "" {
				return nil, nil, false
			}
			seen[col] = true
			columns = append(columns, col)
			sides[index].fields[key] = col
		}
	}
	return sides, columns, true
}

// InstanceLinks only accepts endpoint properties. The backing resource and
// physical columns are resolved from the authorized, persisted mapping.
func (rts *relationTypeService) InstanceLinks(ctx context.Context, knID, branch, rtID, action string, req i.RelationLinkRequest) ([]i.RelationLink, error) {
	if err := permission.ValidateKNChildAuthorizationIDs(ctx, knID, []string{rtID}); err != nil {
		return nil, err
	}
	write := action == "link" || action == "unlink"
	if (!write && action != "query") || req.Offset < 0 || req.Limit < 0 || req.Limit > 500 {
		return nil, linkError(ctx, 400, "RelationLinkInvalidRequest")
	}
	ops := []string{i.OPERATION_TYPE_QUERY_DATA}
	if write {
		ops = append(ops, i.OPERATION_TYPE_MODIFY)
	}
	if err := rts.ps.CheckPermission(ctx, i.KNChildPermissionResource(i.RESOURCE_TYPE_RELATION_TYPE, knID, rtID), ops); err != nil {
		return nil, err
	}
	rt, err := rts.rta.GetRelationTypeByID(ctx, knID, branch, rtID)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return nil, rest.NewHTTPError(ctx, http.StatusInternalServerError, berrors.BknBackend_RelationType_InternalError)
	}
	if rt == nil || err != nil {
		return nil, linkError(ctx, 404, "RelationLinkNotFound")
	}
	if err := permission.ValidateKNChildAuthorizationIDs(ctx, knID, []string{rt.SourceObjectTypeID, rt.TargetObjectTypeID}); err != nil {
		return nil, err
	}
	mapping, ok := rt.MappingRules.(*i.InDirectMapping)
	if rt.Type != i.RELATION_TYPE_INDIRECT || !ok || mapping == nil || mapping.BackingDataSource == nil ||
		mapping.BackingDataSource.Type != i.DATA_SOURCE_TYPE_RESOURCE || mapping.BackingDataSource.ID == "" {
		return nil, linkError(ctx, 400, "RelationLinkInvalidMapping")
	}
	sides, columns, ok := linkSides(rt, mapping, req)
	if !ok {
		return nil, linkError(ctx, 400, "RelationLinkInvalidMapping")
	}
	// The bridge has no endpoint row predicates of its own. Never reveal
	// hidden endpoint IDs to accounts with a restricted object row scope.
	refs := []string{i.KNChildResourceID(knID, sides[0].id)}
	if sides[1].id != sides[0].id {
		refs = append(refs, i.KNChildResourceID(knID, sides[1].id))
	}
	decisions, err := rts.ps.ResolveRowFilters(ctx, refs)
	if err != nil {
		return nil, err
	}
	for n, ref := range refs {
		if n >= len(decisions) || decisions[n].ObjectTypeRef != ref || decisions[n].Predicate.Kind != "true" {
			return nil, rest.NewHTTPError(ctx, http.StatusForbidden, rest.PublicError_Forbidden)
		}
	}
	identity := map[string]any{}
	for _, side := range sides {
		ref := i.KNChildPermissionResource(i.RESOURCE_TYPE_OBJECT_TYPE, knID, side.id)
		if err := rts.ps.CheckPermission(ctx, ref, []string{i.OPERATION_TYPE_QUERY_DATA}); err != nil {
			return nil, err
		}
		keys := make([]string, 0, len(side.fields))
		for key := range side.fields {
			keys = append(keys, key)
		}
		if err := rts.ps.RequireFullPropertyAccess(ctx, ref.ID, keys); err != nil {
			return nil, err
		}
		if !write && side.values == nil {
			continue
		}
		if len(side.values) != len(keys) {
			return nil, linkError(ctx, 400, "RelationLinkMissingKey")
		}
		for key, column := range side.fields {
			value := side.values[key]
			switch v := value.(type) {
			case string:
				if strings.TrimSpace(v) == "" {
					return nil, linkError(ctx, 400, "RelationLinkMissingKey")
				}
			case json.Number, bool:
			default:
				return nil, linkError(ctx, 400, "RelationLinkMissingKey")
			}
			identity[column] = value
		}
		if write {
			ot, err := rts.ots.GetObjectTypeByID(ctx, nil, knID, branch, side.id)
			if err != nil {
				return nil, err
			}
			values, err := object_type.ResolveLinkEndpoint(ctx, rts.vbs, ot, side.values)
			if err != nil {
				return nil, err
			}
			for key, value := range values {
				identity[side.fields[key]] = value
			}
		}
	}
	id := mapping.BackingDataSource.ID
	if write {
		resource, err := rts.vbs.GetResourceByID(ctx, id)
		if err != nil {
			return nil, linkDependencyError(ctx, err)
		}
		// Only a table keyed by the complete pair can guarantee uniqueness
		// and allow deletion without touching other relationships.
		if !object_type.IsLinkTable(resource, columns) {
			return nil, linkError(ctx, 400, "RelationLinkUnsafeTable")
		}
		var result *i.TableRowWriteResult
		if action == "link" {
			result, err = rts.vbs.CreateTableRow(ctx, id, &i.TableRowCreateRequest{Values: identity})
		} else {
			result, err = rts.vbs.DeleteTableRow(ctx, id, &i.TableRowDeleteRequest{Identity: identity})
		}
		if err != nil {
			return nil, linkDependencyError(ctx, err)
		}
		if result == nil || result.AffectedRows != 1 {
			return nil, linkError(ctx, 409, "RelationLinkWriteConflict")
		}
		return []i.RelationLink{}, nil
	}
	if req.Limit == 0 {
		req.Limit = 100
	}
	order := make([]*i.SortParams, 0, len(columns))
	for _, column := range columns {
		order = append(order, &i.SortParams{Field: column, Direction: "asc"})
	}
	live := true
	page, err := rts.vbs.QueryResourceData(ctx, id, &i.ResourceDataQueryParams{
		OutputFields: columns, Sort: order, FilterCondition: object_type.LinkFilter(identity), IgnoreLocalIndex: &live,
		Paging: i.ResourceDataPagingRequest{Mode: "single", Offset: req.Offset, Limit: req.Limit},
	})
	if err != nil || page == nil {
		return nil, linkDependencyError(ctx, err)
	}
	items := make([]i.RelationLink, 0, len(page.Entries))
	for _, row := range page.Entries {
		item := i.RelationLink{Source: map[string]any{}, Target: map[string]any{}}
		for index, values := range []map[string]any{item.Source, item.Target} {
			for key, col := range sides[index].fields {
				values[key] = row[col]
			}
		}
		items = append(items, item)
	}
	return items, nil
}
