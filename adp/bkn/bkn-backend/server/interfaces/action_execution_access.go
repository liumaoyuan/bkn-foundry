// Copyright openbkn.ai
//
// Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

package interfaces

import "context"

// ActionExecutionCheckRequest contains schedule inputs that affect the trusted
// action dependency check. The execution subject is always read from context.
type ActionExecutionCheckRequest struct {
	KNID          string
	ActionTypeID  string
	DynamicParams map[string]any
}

// ActionExecutionRequest submits one action type execution. InstanceIdentities addresses the
// object instances the action runs against, and DynamicParams overrides action parameters.
type ActionExecutionRequest struct {
	KNID               string
	ActionTypeID       string
	TriggerType        string
	InstanceIdentities []map[string]any
	DynamicParams      map[string]any
}

// ActionExecutionResult is the acknowledgement of an accepted execution. ontology-query executes
// asynchronously, so the final outcome is tracked by the execution record rather than this result.
type ActionExecutionResult struct {
	ExecutionID string
}

type ActionExecutionAccess interface {
	CheckActionExecution(ctx context.Context, request ActionExecutionCheckRequest) error

	// ExecuteAction submits an action type execution and returns its execution ID. The request is
	// authorized by ontology-query against the account in the context.
	ExecuteAction(ctx context.Context, request ActionExecutionRequest) (*ActionExecutionResult, error)
}
