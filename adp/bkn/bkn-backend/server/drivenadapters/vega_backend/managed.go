// Copyright openbkn.ai
//
// Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

package vega_backend

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"slices"
	"strings"

	i "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
)

func (vba *vegaBackendAccess) InspectStorage(ctx context.Context, id, kn, owner string, repair bool) (*i.StorageCheck, int, error) {
	headers, err := vba.buildUserHeaders(ctx)
	if err != nil {
		return nil, 0, err
	}
	path := vba.baseUrl + "/resources/" + url.PathEscape(id) + "/object-storage"
	status, body, err := vba.httpClient.PostNoUnmarshal(ctx, path, headers, map[string]any{
		"kn_id": kn, "object_type_id": owner, "repair": repair,
	})
	if err != nil || status != 200 {
		return nil, status, err
	}
	var result i.StorageCheck
	if err = json.Unmarshal(body, &result); err != nil || result.State == "" {
		return nil, status, fmt.Errorf("invalid storage check result")
	}
	return &result, status, nil
}

func (vba *vegaBackendAccess) ManagedCatalog(ctx context.Context, id, schema string) bool {
	if id == "" || id == "." || id == ".." || strings.ContainsAny(id, "/,") {
		return false
	}
	headers, err := vba.buildUserHeaders(ctx)
	if err != nil {
		return false
	}
	status, data, err := vba.httpClient.GetNoUnmarshal(ctx, vba.baseUrl+"/catalogs/"+url.PathEscape(id), nil, headers)
	var result struct {
		Entries []struct {
			ID         string   `json:"id"`
			Enabled    bool     `json:"enabled"`
			Builtin    bool     `json:"built_in"`
			Type       string   `json:"type"`
			Connector  string   `json:"connector_type"`
			Operations []string `json:"operations"`
			Metadata   struct {
				Schemas []string `json:"schemas"`
			} `json:"metadata"`
		} `json:"entries"`
	}
	if err != nil || status != 200 || json.Unmarshal(data, &result) != nil || len(result.Entries) != 1 {
		return false
	}
	c := result.Entries[0]
	return c.ID == id && c.Type == "physical" && c.Enabled && !c.Builtin && (c.Connector == "mysql" || c.Connector == "mariadb") &&
		(len(c.Metadata.Schemas) == 0 || slices.Contains(c.Metadata.Schemas, schema)) &&
		(slices.Contains(c.Operations, "*") || (slices.Contains(c.Operations, "resource_manage") && slices.Contains(c.Operations, "task_manage")))
}

// ManagedPost always acts on behalf of the modelling user, including retry jobs.
func (vba *vegaBackendAccess) ManagedPost(ctx context.Context, build bool, payload any) (string, int, error) {
	headers, err := vba.buildUserHeaders(ctx)
	if err != nil {
		return "", 0, err
	}
	path := "/resources"
	if build {
		path = "/build-tasks"
	}
	status, data, err := vba.httpClient.PostNoUnmarshal(ctx, vba.baseUrl+path, headers, payload)
	var out struct {
		ID string `json:"id"`
	}
	if err != nil || status != 201 || json.Unmarshal(data, &out) != nil || out.ID == "" {
		return "", status, fmt.Errorf("managed operation on %s failed (%d)", path, status)
	}
	return out.ID, status, nil
}

func (vba *vegaBackendAccess) ManagedTask(ctx context.Context, id string) (string, error) {
	headers, err := vba.buildUserHeaders(ctx)
	if err != nil {
		return "", err
	}
	status, data, err := vba.httpClient.GetNoUnmarshal(ctx, vba.baseUrl+"/build-tasks/"+url.PathEscape(id), nil, headers)
	var out struct {
		Status string `json:"status"`
	}
	if err != nil || status != 200 || json.Unmarshal(data, &out) != nil || out.Status == "" {
		return "", fmt.Errorf("managed task unavailable")
	}
	return out.Status, nil
}
