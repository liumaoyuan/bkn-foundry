// Copyright openbkn.ai
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package interfaces

import (
	"context"
	"database/sql"
	"encoding/json"
)

// Write events match all applicable rules. Existing instances target one new rule.
const (
	RULE_TRIGGER_EVENT_DELETE   = "delete"
	RULE_TRIGGER_EVENT_CREATE   = "create"
	RULE_TRIGGER_EVENT_UPDATE   = "update"
	RULE_TRIGGER_EVENT_EXISTING = "existing"
)

// Rule trigger outbox states. A row is pending until a worker claims it, processing while it runs,
// and succeeded or failed once the worker reports the outcome.
const (
	RULE_TRIGGER_STATUS_PENDING    = "pending"
	RULE_TRIGGER_STATUS_PROCESSING = "processing"
	RULE_TRIGGER_STATUS_SUCCEEDED  = "succeeded"
	RULE_TRIGGER_STATUS_FAILED     = "failed"
)

// RULE_TRIGGER_SOURCE_INSTANCE_CRUD marks a run log produced by an instance write.
const RULE_TRIGGER_SOURCE_INSTANCE_CRUD = "instance_crud"

// Rule run log states that are not execution outcomes. A log is running while its rule evaluates,
// unmatched when the written instance did not satisfy any branch, and error when the execution
// itself could not start.
const (
	RULE_RUN_LOG_STATUS_RUNNING   = "running"
	RULE_RUN_LOG_STATUS_UNMATCHED = "unmatched"
	RULE_RUN_LOG_STATUS_ERROR     = "error"
)

// RuleChain is written to both the outbox and its run logs. A child points to
// the exact run that produced its write, including when several rules matched.
type RuleChain struct {
	ChainID     string `json:"chain_id"`
	ParentRunID string `json:"parent_run_id,omitempty"`
	Depth       int    `json:"depth"`
}

// RuleTriggerEvent persists an instance write or initial evaluation in the trigger outbox.
type RuleTriggerEvent struct {
	RuleChain
	// Existing instances are scoped to the exact definition that requested the run.
	Target *RuleTriggerTarget `json:"target,omitempty"`
	// CleanupOnly preserves cleanup-only delete events queued before the cascade upgrade.
	CleanupOnly bool `json:"-"`
	// Updates carry just the condition inputs needed for transition checks.
	Changes map[string]any `json:"changes,omitempty"`
	// Before holds those inputs before an update, or the full deleted instance.
	Before map[string]any `json:"before,omitempty"`

	ID               string         `json:"id"`
	KNID             string         `json:"kn_id"`
	Branch           string         `json:"branch"`
	ObjectTypeID     string         `json:"object_type_id"`
	Event            string         `json:"event"`
	InstanceIdentity map[string]any `json:"instance_identity"`
	Account          AccountInfo    `json:"account"`
	Status           string         `json:"status"`
	AttemptCount     int            `json:"attempt_count"`
	NextRetryAt      int64          `json:"next_retry_at"`
	LeaseUntil       int64          `json:"lease_until"`
	LastError        string         `json:"last_error,omitempty"`
	CreateTime       int64          `json:"create_time"`
	UpdateTime       int64          `json:"update_time"`
}

type RuleTriggerTarget struct {
	RuleID     string `json:"rule_id"`
	Version    int    `json:"version"`
	CreateTime int64  `json:"create_time"`
}

// RuleRunLog captures one rule evaluation or manual execution against one instance. Result keeps the full
// RuleExecuteResult JSON so a caller can inspect every matched branch and action outcome.
type RuleRunLog struct {
	RuleChain
	SkipReason      string          `json:"skip_reason,omitempty"`
	ID              string          `json:"id"`
	KNID            string          `json:"kn_id"`
	Branch          string          `json:"branch"`
	TriggerID       string          `json:"trigger_id"`
	RuleID          string          `json:"rule_id"`
	RuleName        string          `json:"rule_name"`
	RuleVersion     int             `json:"rule_version"`
	TriggerSource   string          `json:"trigger_source"`
	TriggerEvent    string          `json:"trigger_event"`
	ObjectTypeID    string          `json:"object_type_id"`
	InstanceID      string          `json:"instance_id"`
	InstanceDisplay string          `json:"instance_display"`
	Status          string          `json:"status"`
	Matched         bool            `json:"matched"`
	BranchIndex     int             `json:"branch_index"`
	ActionKind      string          `json:"action_kind,omitempty"`
	Error           string          `json:"error,omitempty"`
	Result          json.RawMessage `json:"result,omitempty"`
	AccountID       string          `json:"account_id,omitempty"`
	AccountType     string          `json:"account_type,omitempty"`
	CreateTime      int64           `json:"create_time"`
	UpdateTime      int64           `json:"update_time"`
}

// RuleRunLogQueryParams contains rule run log query parameters.
type RuleRunLogQueryParams struct {
	ChainID string
	TriggerID string
	PaginationQueryParameters
	KNID         string
	Branch       string
	RuleID       string
	ObjectTypeID string
	TriggerEvent string
	Status       string
}

// RuleRunLogSort maps the supported sort names to database columns.
var RuleRunLogSort = map[string]string{
	"create_time": "f_create_time",
	"update_time": "f_update_time",
}

// RuleTriggerAccess persists instance trigger events and rule run logs.
//
//go:generate mockgen -source rule_trigger.go -destination mock/mock_rule_trigger.go
type RuleTriggerAccess interface {
	// EnqueueBatch commits existing-instance events together with their new rule.
	EnqueueBatch(ctx context.Context, tx *sql.Tx, events []*RuleTriggerEvent) error

	// Enqueue appends one trigger event to the outbox.
	Enqueue(ctx context.Context, event *RuleTriggerEvent) error
	// ClaimRuleAction reserves one matched rule/instance per root, across all workers.
	ClaimRuleAction(ctx context.Context, runID string, key [32]byte) (bool, error)
	// TriggerStatus includes all descendants of the root write.
	TriggerStatus(ctx context.Context, id string) (string, error)
	// Claim leases up to limit due events to owner and marks them processing.
	Claim(ctx context.Context, owner string, now int64, leaseUntil int64, limit int) ([]*RuleTriggerEvent, error)
	// Complete marks one event succeeded.
	Complete(ctx context.Context, event *RuleTriggerEvent) error
	// Fail releases one event with the given status and schedules its next retry.
	Fail(ctx context.Context, event *RuleTriggerEvent, status string, nextRetryAt int64, message string) error

	// CreateRunLog inserts one run log and reports false when the trigger already logged this rule,
	// so a retried trigger never executes the same rule twice.
	CreateRunLog(ctx context.Context, log *RuleRunLog) (bool, error)
	// UpdateRunLog writes the outcome of one run log.
	UpdateRunLog(ctx context.Context, log *RuleRunLog) error
	// ListRunLogs returns one page of run logs and the total count.
	ListRunLogs(ctx context.Context, query RuleRunLogQueryParams) ([]*RuleRunLog, int, error)
}

// RuleTriggerService is used by instance write handlers to enqueue trigger events and by the rule
// run log API to read their outcomes.
type RuleTriggerService interface {
	// EnqueueInstanceTrigger records one instance write. It never runs a rule inline.
	EnqueueInstanceTrigger(ctx context.Context, knID string, branch string, objectTypeID string,
		event string, identity map[string]any) error
	// ListRuleRunLogs enforces knowledge-network view permission and returns one page of run logs.
	ListRuleRunLogs(ctx context.Context, query RuleRunLogQueryParams) ([]*RuleRunLog, int, error)
}

// RuleTriggerProcessor evaluates one claimed trigger event. The outbox worker retries it when it
// returns an error; per-rule execution failures are recorded in run logs and do not fail it.
type RuleTriggerProcessor interface {
	ProcessInstanceTrigger(ctx context.Context, event *RuleTriggerEvent) error
}
