package common

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"

	"github.com/openbkn-ai/bkn-foundry/adp/execution-factory/operator-integration/server/infra/common"
	oerrors "github.com/openbkn-ai/bkn-foundry/adp/execution-factory/operator-integration/server/infra/errors"
	"github.com/openbkn-ai/bkn-foundry/adp/execution-factory/operator-integration/server/infra/rest"
	"github.com/openbkn-ai/bkn-foundry/adp/execution-factory/operator-integration/server/interfaces"
	"github.com/openbkn-ai/bkn-foundry/adp/execution-factory/operator-integration/server/interfaces/model"
)

// Use the originating account and the same per-resource permissions as public impex.
func (h *impexHandler) archiveBox(ctx context.Context, userID, id string) (*interfaces.ToolBoxImpexItem, error) {
	data, err := h.ComponentImpexConfig.ExportConfig(ctx, &interfaces.ExportConfigReq{
		UserID: userID, Type: interfaces.ComponentTypeToolBox, ID: id,
	})
	if err != nil {
		return nil, err
	}
	if data == nil || data.Toolbox == nil || len(data.Toolbox.Configs) != 1 || data.Toolbox.Configs[0] == nil {
		return nil, oerrors.DefaultHTTPError(ctx, http.StatusBadGateway, "invalid toolbox export")
	}
	return data.Toolbox.Configs[0], nil
}

func (h *impexHandler) ExportNetworkFunctions(c *gin.Context) {
	ctx := common.SetPublicAPIToCtx(c.Request.Context(), true)
	var request struct {
		BoxID   string   `json:"box_id"`
		ToolIDs []string `json:"tool_ids"`
	}
	if c.ShouldBindJSON(&request) != nil || request.BoxID == "" || len(request.ToolIDs) == 0 {
		rest.ReplyError(c, oerrors.DefaultHTTPError(ctx, http.StatusBadRequest, "missing function identifiers"))
		return
	}
	box, err := h.archiveBox(ctx, requestAccountID(c), request.BoxID)
	if err != nil {
		rest.ReplyError(c, err)
		return
	}
	if box.MetadataType != interfaces.MetadataTypeFunc {
		// A rule can also refer to an API tool. Its implementation stays external.
		rest.ReplyOK(c, http.StatusOK, map[string]any{"external": true})
		return
	}
	wanted := make(map[string]bool)
	for _, id := range request.ToolIDs {
		wanted[id] = true
	}
	var tools []*interfaces.ToolImpexItem
	for _, tool := range box.Tools {
		if tool == nil || !wanted[tool.ToolID] || tool.SourceType != model.SourceTypeFunction ||
			tool.Metadata == nil || strings.TrimSpace(tool.Code) == "" {
			continue
		}
		delete(wanted, tool.ToolID)
		tool.GlobalParameters = nil
		tool.ExtendInfo = nil
		tool.DependenciesURL = ""
		// The API spec carries the signature. Keep a single copy of the Python code.
		if content := tool.Metadata.FunctionContent; content != nil {
			tool.Inputs, tool.Outputs = content.Inputs, content.Outputs
		}
		tool.Metadata.FunctionContent = nil
		tools = append(tools, tool)
	}
	if len(wanted) != 0 {
		rest.ReplyError(c, oerrors.DefaultHTTPError(ctx, http.StatusConflict, "missing function definitions"))
		return
	}
	box.Tools = tools
	rest.ReplyOK(c, http.StatusOK, box)
}

// Only accept standalone code functions. Never apply an impex upsert to a partial
// toolbox: it replaces all the tools, including those belonging to other networks.
func validNetworkBox(box *interfaces.ToolBoxImpexItem) bool {
	if box == nil || box.BoxID == "" || box.IsInternal || box.MetadataType != interfaces.MetadataTypeFunc ||
		len(box.Tools) == 0 {
		return false
	}
	// The handler and package index are local infrastructure, not destinations chosen by a file.
	box.BoxSvcURL = interfaces.AOIServerURL
	seen := make(map[string]bool)
	versions := make(map[string]bool)
	for _, tool := range box.Tools {
		if tool == nil || tool.ToolID == "" || seen[tool.ToolID] || tool.SourceType != model.SourceTypeFunction ||
			tool.MetadataType != interfaces.MetadataTypeFunc || tool.Metadata == nil || tool.SourceID == "" ||
			versions[tool.SourceID] || tool.SourceID != tool.Metadata.Version || tool.Metadata.APISpec == nil ||
			strings.TrimSpace(tool.Code) == "" || tool.ScriptType != "python" {
			return false
		}
		seen[tool.ToolID] = true
		versions[tool.SourceID] = true
		tool.Metadata.ServerURL = interfaces.AOIServerURL
		tool.Metadata.Method = http.MethodPost
		tool.Metadata.Path = interfaces.GetAOIFuncExecPath()
		tool.DependenciesURL = ""
		tool.GlobalParameters = nil
		tool.ExtendInfo = nil
		tool.Metadata.FunctionContent = nil
	}
	return true
}

func (h *impexHandler) ImportNetworkFunctions(c *gin.Context) {
	ctx := common.SetPublicAPIToCtx(c.Request.Context(), true)
	userID := requestAccountID(c)
	var requested []*interfaces.ToolBoxImpexItem
	if c.ShouldBindJSON(&requested) != nil || len(requested) == 0 {
		rest.ReplyError(c, oerrors.DefaultHTTPError(ctx, http.StatusBadRequest, "invalid function archive"))
		return
	}
	create := &interfaces.ToolBoxImpexConfig{}
	seen := make(map[string]bool)
	for _, box := range requested {
		if !validNetworkBox(box) || seen[box.BoxID] {
			rest.ReplyError(c, oerrors.DefaultHTTPError(ctx, http.StatusBadRequest, "invalid function toolbox"))
			return
		}
		seen[box.BoxID] = true
		create.Configs = append(create.Configs, box)
	}
	if len(create.Configs) > 0 {
		data, err := json.Marshal(interfaces.ComponentImpexConfigModel{Toolbox: create})
		if err != nil {
			rest.ReplyError(c, oerrors.DefaultHTTPError(ctx, http.StatusBadRequest, "invalid function archive"))
			return
		}
		if err = h.ComponentImpexConfig.ImportConfig(ctx, &interfaces.ImportConfigReq{
			UserID: userID, Type: interfaces.ComponentTypeToolBox, Mode: interfaces.ImportTypeCreate, Data: data,
		}); err != nil {
			rest.ReplyError(c, err)
			return
		}
	}
	rest.ReplyOK(c, http.StatusOK, map[string]int{"created": len(create.Configs)})
}
