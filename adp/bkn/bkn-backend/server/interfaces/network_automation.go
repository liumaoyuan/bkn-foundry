// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package interfaces

import (
	"context"
	"encoding/json"
	"errors"
)

// NetworkAutomation contains only definitions. Execution history stays in the source network.
type NetworkAutomation struct {
	Rules     []*RuleDefinition  `json:"rules,omitempty" mapstructure:"rules"`
	Functions []FunctionArchive  `json:"functions,omitempty" mapstructure:"functions"`
}

// Definition is an Execution Factory toolbox restricted to the functions used by this network.
type FunctionArchive struct {
	BoxID          string          `json:"box_id"`
	MountedToolIDs []string        `json:"mounted_tool_ids,omitempty"`
	Definition     json.RawMessage `json:"definition"`
}

var ErrFunctionArchiveConflict = errors.New("function toolbox conflict")

type FunctionArchiveAccess interface {
	ExportFunctions(ctx context.Context, boxID string, toolIDs []string) (json.RawMessage, error)
	ImportFunctions(ctx context.Context, boxes []FunctionArchive) error
}

type automationExportKey struct{}

type functionArchiveAuthKey struct{}

// Older execution factories expose toolbox import and export only on their authenticated public API.
func WithFunctionArchiveAuth(ctx context.Context, authorization string) context.Context {
	if authorization == "" {
		return ctx
	}
	return context.WithValue(ctx, functionArchiveAuthKey{}, authorization)
}

func FunctionArchiveAuth(ctx context.Context) string {
	auth, _ := ctx.Value(functionArchiveAuthKey{}).(string)
	return auth
}

// Only materialize executable content for an explicit download, never a projection or a diff.
func WithAutomationExport(ctx context.Context) context.Context {
	return context.WithValue(ctx, automationExportKey{}, true)
}

func AutomationExportRequested(ctx context.Context) bool {
	return ctx.Value(automationExportKey{}) == true
}
