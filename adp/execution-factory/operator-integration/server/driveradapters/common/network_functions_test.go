package common

import (
	"testing"

	"github.com/openbkn-ai/bkn-foundry/adp/execution-factory/operator-integration/server/interfaces"
	"github.com/openbkn-ai/bkn-foundry/adp/execution-factory/operator-integration/server/interfaces/model"
)

func TestNetworkFunctionArchiveAcceptsOnlyCode(t *testing.T) {
	makeBox := func(code string) *interfaces.ToolBoxImpexItem {
		return &interfaces.ToolBoxImpexItem{
			BoxID: "box", Source: "internal", MetadataType: interfaces.MetadataTypeFunc,
			Tools: []*interfaces.ToolImpexItem{{
				ToolInfo: interfaces.ToolInfo{
					ToolID: "fn", MetadataType: interfaces.MetadataTypeFunc,
					Metadata: &interfaces.MetadataInfo{Version: "v1", APISpec: &interfaces.APISpec{}},
				},
				SourceType: model.SourceTypeFunction, SourceID: "v1",
				FunctionContent: interfaces.FunctionContent{Code: code, ScriptType: "python"},
			}},
		}
	}
	incoming := makeBox("return 1")
	if !validNetworkBox(incoming) {
		t.Fatal("valid function archive rejected")
	}
	incoming.Tools[0].SourceType = model.SourceTypeOpenAPI
	if validNetworkBox(incoming) {
		t.Fatal("an API cannot be imported as a code function")
	}
}
