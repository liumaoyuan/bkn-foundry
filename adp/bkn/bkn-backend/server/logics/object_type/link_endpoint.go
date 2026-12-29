// Copyright openbkn.ai
//
// Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

package object_type

import (
	"context"
	"net/http"
	"slices"

	"github.com/openbkn-ai/bkn-foundry/comm-go/rest"

	berrors "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/errors"
	i "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
)

func IsLinkTable(resource *i.VegaResource, columns []string) bool {
	if resource == nil || resource.Category != resourceCategoryTable || len(columns) < 2 {
		return false
	}
	keys := resolveVegaPrimaryKeyFields(resource)
	if len(keys) != len(columns) {
		return false
	}
	for _, key := range keys {
		if !slices.Contains(columns, key) {
			return false
		}
	}
	return true
}

func LinkFilter(values map[string]any) map[string]any {
	conditions := make([]map[string]any, 0, len(values))
	for key, value := range values {
		conditions = append(conditions, map[string]any{
			"field": key, "operation": "==", "value": value, "value_from": "const",
		})
	}
	switch len(conditions) {
	case 0:
		return nil
	case 1:
		return conditions[0]
	default:
		return map[string]any{"operation": "and", "sub_conditions": conditions}
	}
}

// ResolveLinkEndpoint verifies that the complete mapping identifies one
// existing row and normalizes keys using the same rules as object writes.
func ResolveLinkEndpoint(ctx context.Context, vbs i.VegaBackendService, ot *i.ObjectType, input map[string]any) (map[string]any, error) {
	invalid := rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_RelationType_InvalidParameter).
		WithErrorDetails("RelationLinkInvalidEndpoint")
	if ot == nil || ot.DataSource == nil || ot.DataSource.ID == "" || ot.DataSource.Type != i.DATA_SOURCE_TYPE_RESOURCE || len(input) == 0 {
		return nil, invalid
	}
	values, identity := map[string]any{}, map[string]any{}
	fields := make([]string, 0, len(input))
	for _, p := range ot.DataProperties {
		if p == nil {
			continue
		}
		raw, exists := input[p.Name]
		if !exists {
			continue
		}
		value, err := normalizeInstanceValue(instancePropertyType(p), raw)
		if err != nil || isBlankInstanceValue(value) {
			return nil, invalid
		}
		field := instancePropertySourceField(p, p.Name)
		fields = append(fields, field)
		identity[field], values[p.Name] = value, value
	}
	if len(identity) != len(input) {
		return nil, invalid
	}
	live := true
	page, err := vbs.QueryResourceData(ctx, ot.DataSource.ID, &i.ResourceDataQueryParams{
		FilterCondition: LinkFilter(identity), OutputFields: fields, IgnoreLocalIndex: &live,
		Paging: i.ResourceDataPagingRequest{Mode: "single", Limit: 2},
	})
	if err != nil {
		return nil, rest.NewHTTPError(ctx, http.StatusBadGateway, berrors.BknBackend_RelationType_InternalError)
	}
	if page == nil || len(page.Entries) != 1 {
		return nil, invalid
	}
	for _, p := range ot.DataProperties {
		if p != nil {
			if value, ok := values[p.Name]; ok && !instanceValuesEqual(instancePropertyType(p), page.Entries[0][instancePropertySourceField(p, p.Name)], value) {
				return nil, invalid
			}
		}
	}
	return values, nil
}
