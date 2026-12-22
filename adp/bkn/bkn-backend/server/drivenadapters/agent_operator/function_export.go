// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package agent_operator

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"strings"

	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
)

func (aoa *agentOperatorAccess) exportLegacyFunctions(ctx context.Context, boxID string, toolIDs []string) (json.RawMessage, error) {
	auth := interfaces.FunctionArchiveAuth(ctx)
	base, ok := strings.CutSuffix(aoa.agentOperatorURL, "/internal-v1")
	if auth == "" || !ok || boxID == "" || boxID == "." || boxID == ".." {
		return nil, interfaces.NewDependencyError("execution-factory", "export_toolbox",
			interfaces.DependencyUnavailable, http.StatusNotFound)
	}
	// The public API verifies the same caller's token and checks toolbox view access.
	code, data, err := aoa.httpClient.GetNoUnmarshal(ctx, base+"/v1/impex/export/toolbox/"+url.PathEscape(boxID),
		nil, map[string]string{"Authorization": auth})
	if err != nil {
		return nil, executionDependencyTransportError("export_toolbox", code, err)
	}
	if code == http.StatusNotFound && !json.Valid(data) {
		return nil, interfaces.NewDependencyError("execution-factory", "export_toolbox",
			interfaces.DependencyUnavailable, code)
	}
	if code != http.StatusOK {
		return nil, interfaces.NewDependencyError("execution-factory", "export_toolbox",
			executionDependencyKindForStatus(code), code)
	}
	return selectArchivedTools(data, boxID, toolIDs)
}

// Legacy impex exports the entire toolbox. Restrict it to the requested code
// functions and remove environment-specific settings before returning the archive.
func selectArchivedTools(data []byte, boxID string, toolIDs []string) (json.RawMessage, error) {
	invalid := interfaces.NewDependencyError("execution-factory", "export_toolbox",
		interfaces.DependencyInvalidResponse, http.StatusOK)
	var result struct {
		Toolbox struct {
			Configs []json.RawMessage `json:"configs"`
		} `json:"toolbox"`
	}
	if json.Unmarshal(data, &result) != nil || len(result.Toolbox.Configs) != 1 || len(toolIDs) == 0 {
		return nil, invalid
	}
	decoder := json.NewDecoder(bytes.NewReader(result.Toolbox.Configs[0]))
	decoder.UseNumber() // Preserve numeric defaults in the parameter schema.
	var box map[string]any
	if decoder.Decode(&box) != nil || box["box_id"] != boxID {
		return nil, invalid
	}
	switch box["metadata_type"] {
	case interfaces.EXEC_BOX_METADATA_TYPE_OPENAPI:
		return nil, nil
	case interfaces.EXEC_BOX_METADATA_TYPE_FUNCTION:
	default:
		return nil, invalid
	}
	wanted := make(map[string]bool, len(toolIDs))
	for _, id := range toolIDs {
		wanted[id] = true
	}
	tools, _ := box["tools"].([]any)
	selected := make([]map[string]any, 0, len(toolIDs))
	for _, item := range tools {
		tool, _ := item.(map[string]any)
		id, _ := tool["tool_id"].(string)
		if !wanted[id] {
			continue
		}
		meta, _ := tool["metadata"].(map[string]any)
		code, _ := tool["code"].(string)
		source, _ := tool["source_id"].(string)
		if !validArchivedTool(tool, meta, source, code) {
			return nil, invalid
		}
		if content, ok := meta["function_content"].(map[string]any); ok {
			for _, key := range []string{"inputs", "outputs"} {
				if value := content[key]; value != nil {
					tool[key] = value
				}
			}
		}
		delete(meta, "function_content")
		delete(tool, "dependencies_url")
		delete(tool, "global_parameters")
		delete(tool, "extend_info")
		selected = append(selected, tool)
		delete(wanted, id)
	}
	if len(wanted) != 0 {
		return nil, interfaces.NewDependencyError("execution-factory", "export_toolbox",
			interfaces.DependencyNotFound, http.StatusConflict)
	}
	box["tools"] = selected
	return json.Marshal(box)
}

func validArchivedTool(tool, meta map[string]any, source, code string) bool {
	_, hasSpec := meta["api_spec"].(map[string]any)
	return tool["source_type"] == "function" && tool["metadata_type"] == "function" &&
		source != "" && source == meta["version"] && hasSpec &&
		tool["script_type"] == "python" && strings.TrimSpace(code) != ""
}
