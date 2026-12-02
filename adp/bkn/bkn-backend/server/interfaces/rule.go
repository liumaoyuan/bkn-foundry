// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package interfaces

import (
	cond "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/common/condition"
)

// Rule definition lifecycle states.
const (
	RULE_STATUS_DRAFT    = "draft"
	RULE_STATUS_ENABLED  = "enabled"
	RULE_STATUS_DISABLED = "disabled"
)

// Rule conclusion types. Alert rules raise alerts; enum rules return an enum value per instance.
const (
	RULE_CONCLUSION_TYPE_ALERT = "alert"
	RULE_CONCLUSION_TYPE_ENUM  = "enum"
)

// Rule execution states.
const (
	RULE_EXECUTION_STATUS_RUNNING   = "running"
	RULE_EXECUTION_STATUS_SUCCEEDED = "succeeded"
	RULE_EXECUTION_STATUS_FAILED    = "failed"
	RULE_EXECUTION_STATUS_SKIPPED   = "skipped"
)

// Rule alert states.
const (
	RULE_ALERT_STATUS_NEW       = "new"
	RULE_ALERT_STATUS_CONFIRMED = "confirmed"
	RULE_ALERT_STATUS_IGNORED   = "ignored"
)

// Rule trigger sources.
const (
	RULE_TRIGGER_SOURCE_MANUAL   = "manual"
	RULE_TRIGGER_SOURCE_SCHEDULE = "schedule"
)

const (
	MODULE_TYPE_RULE       = "rule"
	MODULE_TYPE_RULE_ALERT = "rule_alert"
)

// RuleEvaluationLimitDefault caps how many instances one evaluation scans.
const RuleEvaluationLimitDefault = 1000

// RuleEvaluationLimitMax is the hard upper bound of instances one evaluation scans.
const RuleEvaluationLimitMax = 10000

// RuleEnumOption is one selectable value of an enum-conclusion rule.
type RuleEnumOption struct {
	Value string `json:"value" mapstructure:"value"`
	Label string `json:"label" mapstructure:"label"`
	Color string `json:"color,omitempty" mapstructure:"color"`
}

// RuleBranch maps one ordered condition to an enum result. The first matching branch wins.
type RuleBranch struct {
	Condition *cond.CondCfg `json:"condition" mapstructure:"condition"`
	Result    string        `json:"result" mapstructure:"result"`
}

// RuleDefinition is a rule bound to one object type.
type RuleDefinition struct {
	RuleID           string `json:"id" mapstructure:"id"`
	RuleName         string `json:"name" mapstructure:"name"`
	CommonInfo       `mapstructure:",squash"`
	KNID             string            `json:"kn_id" mapstructure:"kn_id"`
	Branch           string            `json:"branch" mapstructure:"branch"`
	ObjectTypeID     string            `json:"object_type_id" mapstructure:"object_type_id"`
	RiskTypeID       string            `json:"risk_type_id" mapstructure:"risk_type_id"`
	TriggerCondition string            `json:"trigger_condition" mapstructure:"trigger_condition"`
	Condition        *cond.CondCfg     `json:"condition,omitempty" mapstructure:"condition"`
	ConclusionType   string            `json:"conclusion_type" mapstructure:"conclusion_type"`
	EnumOptions      []*RuleEnumOption `json:"enum_options,omitempty" mapstructure:"enum_options"`
	Branches         []*RuleBranch     `json:"branches,omitempty" mapstructure:"branches"`
	DefaultResult    string            `json:"default_result,omitempty" mapstructure:"default_result"`
	ActionConfig     map[string]any    `json:"action_config,omitempty" mapstructure:"action_config"`
	TitleTemplate    string            `json:"title_template" mapstructure:"title_template"`
	MessageTemplate  string            `json:"message_template" mapstructure:"message_template"`
	Level            string            `json:"level" mapstructure:"level"`
	Status           string            `json:"status" mapstructure:"status"`
	RuleVersion      int               `json:"rule_version" mapstructure:"rule_version"`

	Creator    AccountInfo `json:"creator" mapstructure:"creator"`
	CreateTime int64       `json:"create_time" mapstructure:"create_time"`
	Updater    AccountInfo `json:"updater" mapstructure:"updater"`
	UpdateTime int64       `json:"update_time" mapstructure:"update_time"`

	ModuleType string   `json:"module_type" mapstructure:"module_type"`
	Operations []string `json:"operations,omitempty"`
}

// RuleDefinitionsQueryParams contains rule-definition query parameters.
type RuleDefinitionsQueryParams struct {
	PaginationQueryParameters
	NamePattern  string
	ObjectTypeID string
	Status       string
	Branch       string
	KNID         string
}

var (
	RuleDefinitionSort = map[string]string{
		"name":        "f_name",
		"update_time": "f_update_time",
		"create_time": "f_create_time",
	}

	RuleExecutionSort = map[string]string{
		"evaluation_time": "f_evaluation_time",
		"create_time":     "f_create_time",
	}

	RuleAlertSort = map[string]string{
		"alert_time":  "f_alert_time",
		"create_time": "f_create_time",
	}
)

// RuleDefinitions is a list of rule definitions.
type RuleDefinitions struct {
	Entries    []*RuleDefinition `json:"entries"`
	TotalCount int64             `json:"total_count,omitempty"`
}

// RuleExecution records one rule × instance × evaluation tick evaluation.
type RuleExecution struct {
	ExecutionID    string `json:"id" mapstructure:"id"`
	KNID           string `json:"kn_id" mapstructure:"kn_id"`
	Branch         string `json:"branch" mapstructure:"branch"`
	BatchID        string `json:"batch_id" mapstructure:"batch_id"`
	RuleID         string `json:"rule_id" mapstructure:"rule_id"`
	RuleVersion    int    `json:"rule_version" mapstructure:"rule_version"`
	InstanceID     string `json:"instance_id" mapstructure:"instance_id"`
	EvaluationTime int64  `json:"evaluation_time" mapstructure:"evaluation_time"`
	TriggerSource  string `json:"trigger_source" mapstructure:"trigger_source"`
	Matched        bool   `json:"matched" mapstructure:"matched"`
	Result         string `json:"result,omitempty" mapstructure:"result"`
	ResultLabel    string `json:"result_label,omitempty" mapstructure:"result_label"`
	BranchIndex    int    `json:"branch_index" mapstructure:"branch_index"`
	Status         string `json:"status" mapstructure:"status"`
	ErrorMessage   string `json:"error_message,omitempty" mapstructure:"error_message"`
	Trace          string `json:"trace,omitempty" mapstructure:"trace"`

	Creator    AccountInfo `json:"creator" mapstructure:"creator"`
	CreateTime int64       `json:"create_time" mapstructure:"create_time"`
	Updater    AccountInfo `json:"updater" mapstructure:"updater"`
	UpdateTime int64       `json:"update_time" mapstructure:"update_time"`
}

// RuleExecutionsQueryParams contains rule-execution query parameters.
type RuleExecutionsQueryParams struct {
	PaginationQueryParameters
	RuleID  string
	BatchID string
	Status  string
	Branch  string
	KNID    string
}

// RuleExecutions is a list of rule executions.
type RuleExecutions struct {
	Entries    []*RuleExecution `json:"entries"`
	TotalCount int64            `json:"total_count,omitempty"`
}

// RuleAlert is produced when a rule matches an object instance.
type RuleAlert struct {
	AlertID         string   `json:"id" mapstructure:"id"`
	KNID            string   `json:"kn_id" mapstructure:"kn_id"`
	Branch          string   `json:"branch" mapstructure:"branch"`
	RuleID          string   `json:"rule_id" mapstructure:"rule_id"`
	RuleVersion     int      `json:"rule_version" mapstructure:"rule_version"`
	ExecutionID     string   `json:"execution_id" mapstructure:"execution_id"`
	ObjectTypeID    string   `json:"object_type_id" mapstructure:"object_type_id"`
	InstanceID      string   `json:"instance_id" mapstructure:"instance_id"`
	InstanceDisplay string   `json:"instance_display" mapstructure:"instance_display"`
	RiskTypeID      string   `json:"risk_type_id" mapstructure:"risk_type_id"`
	Level           string   `json:"level" mapstructure:"level"`
	Title           string   `json:"title" mapstructure:"title"`
	Message         string   `json:"message" mapstructure:"message"`
	AlertTime       int64    `json:"alert_time" mapstructure:"alert_time"`
	Status          string   `json:"status" mapstructure:"status"`
	Longitude       *float64 `json:"longitude,omitempty" mapstructure:"longitude"`
	Latitude        *float64 `json:"latitude,omitempty" mapstructure:"latitude"`

	Creator    AccountInfo `json:"creator" mapstructure:"creator"`
	CreateTime int64       `json:"create_time" mapstructure:"create_time"`
	Updater    AccountInfo `json:"updater" mapstructure:"updater"`
	UpdateTime int64       `json:"update_time" mapstructure:"update_time"`
}

// RuleAlertsQueryParams contains rule-alert query parameters.
type RuleAlertsQueryParams struct {
	PaginationQueryParameters
	RuleID       string
	ObjectTypeID string
	Status       string
	Level        string
	Branch       string
	KNID         string
}

// RuleAlerts is a list of rule alerts.
type RuleAlerts struct {
	Entries    []*RuleAlert `json:"entries"`
	TotalCount int64        `json:"total_count,omitempty"`
}

// RuleEvaluateRequest is the body of a dry-run evaluation.
type RuleEvaluateRequest struct {
	Branch string `json:"branch,omitempty"`
	Limit  int    `json:"limit,omitempty"`
}

// RuleExecuteRequest is the body of a persisted execution.
type RuleExecuteRequest struct {
	Branch         string `json:"branch,omitempty"`
	EvaluationTime int64  `json:"evaluation_time,omitempty"`
}

// RuleEvaluateTraceEntry describes one instance in an evaluation trace.
type RuleEvaluateTraceEntry struct {
	InstanceID      string `json:"instance_id"`
	InstanceDisplay string `json:"instance_display"`
	Matched         bool   `json:"matched"`
	Result          string `json:"result,omitempty"`
	BranchIndex     int    `json:"branch_index"`
	Detail          string `json:"detail,omitempty"`
}

// RuleEvaluateResult is returned by a dry-run evaluation; nothing is persisted.
type RuleEvaluateResult struct {
	RuleID       string                    `json:"rule_id"`
	RuleVersion  int                       `json:"rule_version"`
	ObjectTypeID string                    `json:"object_type_id"`
	IndexName    string                    `json:"index_name"`
	Scanned      int                       `json:"scanned"`
	Matched      int                       `json:"matched"`
	Trace        []*RuleEvaluateTraceEntry `json:"trace"`
}

// RuleExecuteResult is returned by a persisted execution.
type RuleExecuteResult struct {
	BatchID        string                    `json:"batch_id"`
	EvaluationTime int64                     `json:"evaluation_time"`
	Scanned        int                       `json:"scanned"`
	Matched        int                       `json:"matched"`
	AlertsCreated  int                       `json:"alerts_created"`
	ResultCounts   map[string]int            `json:"result_counts,omitempty"`
	Skipped        int                       `json:"skipped"`
	Trace          []*RuleEvaluateTraceEntry `json:"trace"`
}

// RuleAlertStatusRequest is the body of an alert status transition.
type RuleAlertStatusRequest struct {
	Status string `json:"status"`
}
