// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package driveradapters

import (
	"context"
	"encoding/json"
	"testing"

	bknsdk "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/bkn-specification/bkn"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
)

func TestNetworkAutomationBindingValidation(t *testing.T) {
	kn := &interfaces.KN{KNID: "orders", Branch: "main"}
	kn.Functions = []interfaces.FunctionArchive{{
		BoxID: "box", MountedToolIDs: []string{"fn"},
		Definition: json.RawMessage(`{"box_id":"box","metadata_type":"function","tools":[{"tool_id":"fn","code":"print(1)"},{"tool_id":"ref","code":"print(2)"}]}`),
	}}
	if err := validateNetworkAutomation(context.Background(), kn); err != nil {
		t.Fatal(err)
	}
	declared := externalCapabilities(&bknsdk.BknCapabilities{Functions: []*bknsdk.BknCapabilityFunction{
		{BoxID: "box", ToolID: "fn"}, {BoxID: "api", ToolID: "fn"},
	}}, kn.Functions)
	if len(declared.Functions) != 1 || declared.Functions[0].BoxID != "api" {
		t.Fatal("source function must not be rebound alongside the imported copy")
	}
	kn.ActionTypes = []*interfaces.ActionType{
		{ActionSource: interfaces.ActionSource{BoxID: "box", ToolID: "ref"}},
		{ActionSource: interfaces.ActionSource{BoxID: "api", ToolID: "ref"}},
	}
	detachBKNExternalBindings(kn)
	if kn.ActionTypes[0].ActionSource.ToolID != "ref" || kn.ActionTypes[1].ActionSource.ToolID != "" {
		t.Fatal("detach must keep bundled functions and clear external action sources")
	}
	kn.Functions[0].MountedToolIDs = []string{"outside"}
	if err := validateNetworkAutomation(context.Background(), kn); err == nil {
		t.Fatal("unexpected mount outside archived toolbox")
	}
}
