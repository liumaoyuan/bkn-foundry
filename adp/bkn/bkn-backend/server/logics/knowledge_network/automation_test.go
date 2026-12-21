// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package knowledge_network

import (
	"encoding/json"
	"strings"
	"testing"

	"go.uber.org/mock/gomock"

	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
	mock_interfaces "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces/mock"
)

func TestFunctionOverwriteReplacesOnlyMatchingNetworkMounts(t *testing.T) {
	bindings := mock_interfaces.NewMockCapabilityBindingAccess(gomock.NewController(t))
	service := &knowledgeNetworkService{cba: bindings}
	kn := &interfaces.KN{KNID: "target", Branch: "main"}
	kn.Functions = []interfaces.FunctionArchive{{
		BoxID: "box", Definition: json.RawMessage(`{"box_id":"box","metadata_type":"function","status":"published",
			"tools":[{"tool_id":"fn","status":"enabled","code":"return 2"}]}`),
	}}
	bindings.EXPECT().ListBindings(gomock.Any(), interfaces.CapabilityBindingsQueryParams{
		KNID: "target", Branch: "main", CapabilityType: "function",
	}).Return([]*interfaces.CapabilityBinding{
		{ID: "prior", CapabilityType: "function", OwnerID: "prior-box", CapabilityID: "prior-fn",
			Comment: functionKey{"box", "fn"}.marker()},
		{ID: "unrelated", CapabilityType: "function", OwnerID: "other", CapabilityID: "fn"},
	}, nil)
	if err := service.prepareFunctionCopies(t.Context(), kn, true); err != nil {
		t.Fatal(err)
	}
	if len(kn.ReplacedFunctionBindings) != 1 || kn.ReplacedFunctionBindings[0] != "prior" ||
		len(kn.FunctionMounts) != 1 || kn.FunctionMounts[0].OwnerID == "prior-box" {
		t.Fatal("only the prior network-local copy should be replaced")
	}
}

func TestImportCopiesFunctionsPerNetwork(t *testing.T) {
	copyTo := func(knID string) *interfaces.AttachCapabilityEntry {
		kn := &interfaces.KN{KNID: knID, Branch: "main"}
		kn.Functions = []interfaces.FunctionArchive{{
			BoxID: "original", Definition: json.RawMessage(`{"box_id":"original","metadata_type":"function","status":"published",
				"tools":[{"tool_id":"fn","status":"enabled","code":"return 1","metadata":{"api_spec":{"default":9007199254740993}}},
				{"tool_id":"inactive","status":"disabled","code":"return 2"}]}`),
		}}
		src := &interfaces.ResourceInfo{BoxID: "original", ToolID: "fn", ID: "fn"}
		kn.ObjectTypes = []*interfaces.ObjectType{{LogicProperties: []*interfaces.LogicProperty{{DataSource: src}}}}
		action := &interfaces.ActionType{ActionSource: interfaces.ActionSource{BoxID: "original", ToolID: "fn"}}
		kn.ConceptGroups = []*interfaces.ConceptGroup{{ActionTypes: []*interfaces.ActionType{action}}}
		ref := &interfaces.RuleActionFunctionRef{BoxID: "original", ToolID: "fn"}
		kn.Rules = []*interfaces.RuleDefinition{{Branches: []*interfaces.RuleBranch{{
			Action: &interfaces.RuleAction{TargetType: interfaces.RULE_ACTION_TARGET_FUNCTION, Function: ref},
		}}}}
		service := &knowledgeNetworkService{}
		if err := service.prepareFunctionCopies(t.Context(), kn, false); err != nil {
			t.Fatal(err)
		}
		if len(kn.FunctionMounts) != 1 || len(kn.SkippedFunctionMounts) != 1 {
			t.Fatal("only active functions should be mounted")
		}
		mount := kn.FunctionMounts[0]
		if mount.OwnerID == "original" || mount.CapabilityID == "fn" ||
			ref.BoxID != mount.OwnerID || ref.ToolID != mount.CapabilityID ||
			src.BoxID != ref.BoxID || src.ToolID != ref.ToolID || src.ID != ref.ToolID ||
			action.ActionSource.BoxID != ref.BoxID || action.ActionSource.ToolID != ref.ToolID {
			t.Fatal("references must point to the same local function")
		}
		for _, value := range []string{"managed-by=openbkn-kn;kn=" + knID, mount.OwnerID, mount.CapabilityID, "9007199254740993"} {
			if !strings.Contains(string(kn.Functions[0].Definition), value) {
				t.Fatalf("archive lost %q", value)
			}
		}
		return mount
	}
	first, second := copyTo("a"), copyTo("b")
	if first.OwnerID == second.OwnerID || first.CapabilityID == second.CapabilityID {
		t.Fatal("independent network imports must not share functions")
	}
}

func TestSelectNetworkFunctions(t *testing.T) {
	ref := func(id string) *interfaces.RuleBranch {
		return &interfaces.RuleBranch{Action: &interfaces.RuleAction{
			TargetType: interfaces.RULE_ACTION_TARGET_FUNCTION,
			Function: &interfaces.RuleActionFunctionRef{BoxID: "box", ToolID: id},
		}}
	}
	got := selectNetworkFunctions([]*interfaces.CapabilityBinding{
		{ID: "bound", CapabilityType: "function", MetadataType: "function", OwnerID: "box", CapabilityID: "mounted"},
		{CapabilityType: "function", MetadataType: "function", OwnerID: "box", CapabilityID: "property"},
		{ID: "api", CapabilityType: "function", MetadataType: "openapi", OwnerID: "external", CapabilityID: "api"},
	}, []*interfaces.RuleDefinition{
		{Branches: []*interfaces.RuleBranch{ref("mounted"), ref("rule"), ref("rule")}},
	})
	if len(got) != 1 || len(got["box"]) != 3 || !got["box"]["mounted"] ||
		got["box"]["rule"] || got["box"]["property"] {
		t.Fatalf("incorrect archive selection: %#v", got)
	}
}
