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
	"mime/multipart"
	"net/http"
	"strings"

	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
)

func functionImportResult(code, success int, err error) error {
	if err != nil {
		return executionDependencyTransportError("import_functions", code, err)
	}
	switch code {
	case success:
		return nil
	case http.StatusConflict:
		return interfaces.ErrFunctionArchiveConflict
	default:
		return interfaces.NewDependencyError("execution-factory", "import_functions",
			executionDependencyKindForStatus(code), code)
	}
}

// The network service has assigned fresh IDs to each function. Never upsert
// a toolbox, even when the network itself is being overwritten.
func (aoa *agentOperatorAccess) importLegacyFunctions(ctx context.Context, boxes []interfaces.FunctionArchive) error {
	create := make([]map[string]any, 0, len(boxes))
	for _, archive := range boxes {
		box, err := legacyFunctionDefinition(archive.BoxID, archive.Definition)
		if err != nil {
			return err
		}
		create = append(create, box)
	}
	return aoa.createLegacyFunctionBoxes(ctx, create)
}

func archiveFields(src map[string]any, keys ...string) map[string]any {
	out := make(map[string]any, len(keys))
	for _, key := range keys {
		if value, ok := src[key]; ok {
			out[key] = value
		}
	}
	return out
}

// Project only the fields used by toolbox impex. The target runtime owns the
// execution URL. Never accept a runtime or package index from the file.
func legacyFunctionDefinition(boxID string, data json.RawMessage) (map[string]any, error) {
	const runtimeURL = "http://agent-operator-integration:9000"
	invalid := interfaces.NewDependencyError("execution-factory", "import_functions", interfaces.DependencyInvalidBinding, 400)
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	var raw map[string]any
	if decoder.Decode(&raw) != nil || raw["box_id"] != boxID || raw["metadata_type"] != "function" ||
		(raw["is_internal"] != nil && raw["is_internal"] != false) {
		return nil, invalid
	}
	tools, _ := raw["tools"].([]any)
	if len(tools) == 0 {
		return nil, invalid
	}
	box := archiveFields(raw, "box_id", "box_name", "box_desc", "category_type", "category_name", "source", "status", "metadata_type")
	box["box_svc_url"] = runtimeURL
	seen := make(map[string]bool)
	versions := make(map[string]bool)
	for i, item := range tools {
		tool, _ := item.(map[string]any)
		id, _ := tool["tool_id"].(string)
		meta, _ := tool["metadata"].(map[string]any)
		source, _ := tool["source_id"].(string)
		code, _ := tool["code"].(string)
		if id == "" || seen[id] || versions[source] || !validArchivedTool(tool, meta, source, code) {
			return nil, invalid
		}
		versions[source] = true
		seen[id] = true
		clean := archiveFields(tool, "tool_id", "name", "description", "status", "use_rule", "code", "dependencies",
			"source_id", "source_type", "metadata_type", "script_type", "inputs", "outputs")
		metadata := archiveFields(meta, "version", "summary", "description", "api_spec",
			"create_time", "update_time", "create_user", "update_user")
		metadata["server_url"] = runtimeURL
		metadata["method"] = http.MethodPost
		metadata["path"] = "/api/agent-operator-integration/internal-v1/function/exec/:version"
		clean["metadata"] = metadata
		tools[i] = clean
	}
	box["tools"] = tools
	return box, nil
}

func (aoa *agentOperatorAccess) createLegacyFunctionBoxes(ctx context.Context, boxes []map[string]any) error {
	base, ok := strings.CutSuffix(aoa.agentOperatorURL, "/internal-v1")
	auth := interfaces.FunctionArchiveAuth(ctx)
	if !ok || auth == "" {
		return interfaces.NewDependencyError("execution-factory", "import_functions", interfaces.DependencyUnavailable, 0)
	}
	var body bytes.Buffer
	form := multipart.NewWriter(&body)
	if err := form.WriteField("mode", "create"); err != nil {
		return err
	}
	file, err := form.CreateFormFile("data", "functions.adp")
	if err != nil {
		return err
	}
	if err = json.NewEncoder(file).Encode(map[string]any{"toolbox": map[string]any{"configs": boxes}}); err != nil {
		return err
	}
	if err = form.Close(); err != nil {
		return err
	}
	code, _, err := aoa.httpClient.PostNoUnmarshal(ctx, base+"/v1/impex/import/toolbox",
		map[string]string{"Authorization": auth, "Content-Type": form.FormDataContentType()}, body.Bytes())
	return functionImportResult(code, http.StatusCreated, err)
}
