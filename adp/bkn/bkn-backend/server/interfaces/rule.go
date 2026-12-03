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

// Rule conclusion types. Rules return an enum value per instance.
const (
	RULE_CONCLUSION_TYPE_ENUM = "enum"
)

// Rule test modes. A test with primary key values inspects one instance; otherwise it evaluates a
// bounded batch of instances.
const (
	RULE_TEST_MODE_SINGLE = "single"
	RULE_TEST_MODE_BATCH  = "batch"
)

const MODULE_TYPE_RULE = "rule"

// RuleEvaluationLimitDefault caps how many instances one batch test scans.
const RuleEvaluationLimitDefault = 1000

// RuleEvaluationLimitMax is the hard upper bound of instances one batch test scans.
const RuleEvaluationLimitMax = 10000

// RuleTestTraceLimitDefault caps how many trace entries a test returns unless the caller asks for
// another limit.
const RuleTestTraceLimitDefault = 20

// RuleTestTraceLimitMax is the hard upper bound of trace entries a test returns.
const RuleTestTraceLimitMax = 100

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
)

// RuleDefinitions is a list of rule definitions.
type RuleDefinitions struct {
	Entries    []*RuleDefinition `json:"entries"`
	TotalCount int64             `json:"total_count,omitempty"`
}

// RuleTestRequest is the body of a rule test. A non-nil PrimaryKeyValues selects single-instance
// mode; otherwise the rule is evaluated over a bounded batch, optionally narrowed by Filter.
type RuleTestRequest struct {
	Branch           string         `json:"branch,omitempty"`
	PrimaryKeyValues map[string]any `json:"primary_key_values,omitempty"`
	Filter           *cond.CondCfg  `json:"filter,omitempty"`
	Limit            int            `json:"limit,omitempty"`
	// TraceLimit is a pointer so that an absent value means "use the default" while an explicit
	// zero means "return statistics only".
	TraceLimit    *int `json:"trace_limit,omitempty"`
	IncludeSource bool `json:"include_source,omitempty"`
}

// RuleTestTraceEntry describes one instance in a test trace.
type RuleTestTraceEntry struct {
	InstanceID      string `json:"instance_id"`
	InstanceDisplay string `json:"instance_display"`
	Matched         bool   `json:"matched"`
	Result          string `json:"result,omitempty"`
	ResultLabel     string `json:"result_label,omitempty"`
	BranchIndex     int    `json:"branch_index"`
}

// RuleTestInstance is the single instance inspected by a single-instance test.
type RuleTestInstance struct {
	InstanceID       string         `json:"instance_id"`
	PrimaryKeyValues map[string]any `json:"primary_key_values,omitempty"`
	InstanceDisplay  string         `json:"instance_display"`
	Matched          bool           `json:"matched"`
	Result           string         `json:"result,omitempty"`
	ResultLabel      string         `json:"result_label,omitempty"`
	BranchIndex      int            `json:"branch_index"`
	Source           map[string]any `json:"source,omitempty"`
}

// RuleTestResult is returned by a rule test; nothing is persisted.
type RuleTestResult struct {
	Mode           string                `json:"mode"`
	RuleID         string                `json:"rule_id"`
	RuleVersion    int                   `json:"rule_version"`
	ObjectTypeID   string                `json:"object_type_id"`
	IndexName      string                `json:"index_name"`
	DefaultResult  string                `json:"default_result,omitempty"`
	Scanned        int                   `json:"scanned"`
	Matched        int                   `json:"matched"`
	ResultCounts   map[string]int        `json:"result_counts"`
	BranchCounts   map[string]int        `json:"branch_counts"`
	TraceTotal     int                   `json:"trace_total"`
	TraceTruncated bool                  `json:"trace_truncated"`
	Trace          []*RuleTestTraceEntry `json:"trace"`
	Instance       *RuleTestInstance     `json:"instance,omitempty"`
}
