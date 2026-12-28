// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package interfaces

// Rule definition lifecycle states.
const (
	RULE_STATUS_DRAFT    = "draft"
	RULE_STATUS_ENABLED  = "enabled"
	RULE_STATUS_DISABLED = "disabled"
)

// Rule conclusion types. Rules no longer bind an object type or return an enum value; every branch
// selects its own object type and runs its ordered actions when it matches.
const (
	RULE_CONCLUSION_TYPE_ACTION = "action"
)

// Rule action kinds.
const (
	RULE_ACTION_KIND_TEXT              = "text"
	RULE_ACTION_KIND_CREATE_OBJECT     = "create_object"
	RULE_ACTION_KIND_EXECUTE_OPERATION = "execute_operation"
	RULE_ACTION_KIND_UPDATE_PROPERTY   = "update_property"
)

// Rule action value sources.
const (
	RULE_ACTION_VALUE_SOURCE_BRANCH_INSTANCE   = "branch_instance"
	RULE_ACTION_VALUE_SOURCE_AUTO_ID           = "auto_id"
	RULE_CONDITION_VALUE_PROPERTY              = "property"
	RULE_ACTION_VALUE_SOURCE_CONST             = "const"
	RULE_ACTION_VALUE_SOURCE_INSTANCE_PROPERTY = "instance_property"
	RULE_ACTION_VALUE_SOURCE_TARGET_PROPERTY   = "target_property"
)

// Rule relation directions. A branch subject is the root of every associated condition and action
// target; a relation is never inferred from the object types alone.
const (
	RULE_RELATION_DIRECTION_FORWARD  = "forward"
	RULE_RELATION_DIRECTION_BACKWARD = "backward"
)

// Rule action targets for the execute_operation kind.
const (
	RULE_ACTION_TARGET_ACTION_TYPE = "action_type"
	RULE_ACTION_TARGET_FUNCTION    = "function"
)

// Rule run modes. One requested identity inspects a single instance; several identities run the
// rule over the listed instances.
const (
	RULE_RUN_MODE_SINGLE = "single"
	RULE_RUN_MODE_LIST   = "list"
)

const MODULE_TYPE_RULE = "rule"

// RuleRunInstanceLimitMax is the hard upper bound of instances one run may evaluate.
const RuleRunInstanceLimitMax = 1000

// RuleRunRelatedInstanceLimitMax caps how many related instances one relation scope may load in a
// single run.
const RuleRunRelatedInstanceLimitMax = 1000

// RuleRunBindingsLimitMax caps the total subject-related pairs one run may materialize.
const RuleRunBindingsLimitMax = 10000

// RuleActionPreviewUpdateLimit caps how many update targets one preview returns.
const RuleActionPreviewUpdateLimit = 20

// RuleScope identifies where a condition leaf is evaluated. An empty RelationTypeID means the
// branch subject; otherwise the leaf is evaluated on a directly related object type one hop away.
type RuleScope struct {
	ObjectTypeID      string `json:"object_type_id" mapstructure:"object_type_id"`
	RelationTypeID    string `json:"relation_type_id,omitempty" mapstructure:"relation_type_id"`
	RelationDirection string `json:"relation_direction,omitempty" mapstructure:"relation_direction"`
}

// IsSubject reports whether the scope addresses the branch subject.
func (scope RuleScope) IsSubject() bool {
	return scope.RelationTypeID == ""
}

// Key is the stable identity of a scope inside one branch.
func (scope RuleScope) Key() string {
	if scope.IsSubject() {
		return "subject"
	}
	return scope.RelationTypeID + ":" + scope.RelationDirection
}

// RulePropertyOperand addresses a numeric field on the subject or at the end of
// a bounded path of direct relations. LatestBy selects one snapshot per group before summing.
type RulePropertyOperand struct {
	Field     string      `json:"field" mapstructure:"field"`
	Path      []RuleScope `json:"path,omitempty" mapstructure:"path"`
	Aggregate string      `json:"aggregate" mapstructure:"aggregate"`
	GroupBy   []string    `json:"group_by,omitempty" mapstructure:"group_by"`
	LatestBy  string      `json:"latest_by,omitempty" mapstructure:"latest_by"`
}

// RuleCondition is one node of a rule condition tree. A group node carries only an operation and
// sub-conditions; a leaf carries the object type that owns the field and, for an associated leaf,
// the direct relation and direction that lead to it from the branch subject.
type RuleCondition struct {
	ObjectTypeID      string           `json:"object_type_id,omitempty" mapstructure:"object_type_id"`
	RelationTypeID    string           `json:"relation_type_id,omitempty" mapstructure:"relation_type_id"`
	RelationDirection string           `json:"relation_direction,omitempty" mapstructure:"relation_direction"`
	Field             string           `json:"field,omitempty" mapstructure:"field"`
	Operation         string           `json:"operation,omitempty" mapstructure:"operation"`
	ValueFrom         string           `json:"value_from,omitempty" mapstructure:"value_from"`
	CompareProperty   *RulePropertyOperand `json:"compare_property,omitempty" mapstructure:"compare_property"`
	Value             any              `json:"value,omitempty" mapstructure:"value"`
	SubConds          []*RuleCondition `json:"sub_conditions,omitempty" mapstructure:"sub_conditions"`
}

// IsGroup reports whether the node has sub-conditions instead of a field comparison.
func (condition *RuleCondition) IsGroup() bool {
	return condition != nil && len(condition.SubConds) > 0
}

// RuleRunTraceLimitDefault caps how many trace entries a run returns unless the caller asks for
// another limit.
const RuleRunTraceLimitDefault = 20

// RuleRunTraceLimitMax is the hard upper bound of trace entries a run returns.
const RuleRunTraceLimitMax = 100

// RuleActionValueSource can also request a fresh string primary key for a create action.
type RuleActionValueSource struct {
	Scope    *RuleScope `json:"scope,omitempty" mapstructure:"scope"`
	Kind     string `json:"kind" mapstructure:"kind"`
	Value    any    `json:"value,omitempty" mapstructure:"value"`
	Property string `json:"property,omitempty" mapstructure:"property"`
}

// RuleActionPropertyValue assigns one property of the object created by a create_object action.
type RuleActionPropertyValue struct {
	Property string                 `json:"property" mapstructure:"property"`
	Value    *RuleActionValueSource `json:"value" mapstructure:"value"`
}

// RuleActionParameterValue assigns one parameter of the action type or function run by an
// execute_operation action.
type RuleActionParameterValue struct {
	Name  string                 `json:"name" mapstructure:"name"`
	Value *RuleActionValueSource `json:"value" mapstructure:"value"`
}

// RuleActionFunctionRef identifies a mounted execution-factory tool.
type RuleActionFunctionRef struct {
	BoxID    string `json:"box_id" mapstructure:"box_id"`
	ToolID   string `json:"tool_id" mapstructure:"tool_id"`
	ToolName string `json:"tool_name,omitempty" mapstructure:"tool_name"`
}

// RuleAction is one built-in action. Only fields of the selected kind are meaningful.
type RuleAction struct {
	Kind         string                      `json:"kind" mapstructure:"kind"`
	Template     string                      `json:"template,omitempty" mapstructure:"template"`
	ObjectTypeID string                      `json:"object_type_id,omitempty" mapstructure:"object_type_id"`
	Properties   []*RuleActionPropertyValue  `json:"properties,omitempty" mapstructure:"properties"`
	TargetType   string                      `json:"target_type,omitempty" mapstructure:"target_type"`
	ActionTypeID string                      `json:"action_type_id,omitempty" mapstructure:"action_type_id"`
	Function     *RuleActionFunctionRef      `json:"function,omitempty" mapstructure:"function"`
	Parameters   []*RuleActionParameterValue `json:"parameters,omitempty" mapstructure:"parameters"`

	// UpdateTargetTypeID is the object type whose instances an update_property action modifies. When
	// it equals the branch subject the relation fields stay empty; otherwise the relation and
	// direction must match a relation scope used by the branch condition.
	UpdateTargetTypeID            string `json:"update_target_type_id,omitempty" mapstructure:"update_target_type_id"`
	UpdateTargetRelationTypeID    string `json:"update_target_relation_type_id,omitempty" mapstructure:"update_target_relation_type_id"`
	UpdateTargetRelationDirection string `json:"update_target_relation_direction,omitempty" mapstructure:"update_target_relation_direction"`
}

// RuleBranch pairs one subject object type and condition with the actions run when it matches. The
// subject is derived from the first condition leaf and persisted as an anchor. The first matching
// branch wins; branches are evaluated in order.
type RuleBranch struct {
	OnlyOnEnter  bool           `json:"only_on_enter,omitempty" mapstructure:"only_on_enter"`
	TriggerEvent string         `json:"trigger_event,omitempty" mapstructure:"trigger_event"`
	ObjectTypeID string         `json:"object_type_id" mapstructure:"object_type_id"`
	Condition    *RuleCondition `json:"condition" mapstructure:"condition"`
	Action       *RuleAction    `json:"action,omitempty" mapstructure:"action"`
	Actions      []*RuleAction  `json:"actions,omitempty" mapstructure:"actions"`
}

// RuleDefinition is a rule whose branches may address different subject object types.
type RuleDefinition struct {
	// InitialRun is set only by the create handler and never stored in the definition.
	InitialRun     *RuleInitialRun `json:"-" mapstructure:"-"`
	RuleID         string `json:"id" mapstructure:"id"`
	RuleName       string `json:"name" mapstructure:"name"`
	CommonInfo     `mapstructure:",squash"`
	KNID           string        `json:"kn_id" mapstructure:"kn_id"`
	Branch         string        `json:"branch" mapstructure:"branch"`
	RiskTypeID     string        `json:"risk_type_id" mapstructure:"risk_type_id"`
	ConclusionType string        `json:"conclusion_type" mapstructure:"conclusion_type"`
	Branches       []*RuleBranch `json:"branches,omitempty" mapstructure:"branches"`
	Level          string        `json:"level" mapstructure:"level"`
	Status         string        `json:"status" mapstructure:"status"`
	RuleVersion    int           `json:"rule_version" mapstructure:"rule_version"`

	Creator    AccountInfo `json:"creator" mapstructure:"creator"`
	CreateTime int64       `json:"create_time" mapstructure:"create_time"`
	Updater    AccountInfo `json:"updater" mapstructure:"updater"`
	UpdateTime int64       `json:"update_time" mapstructure:"update_time"`

	ModuleType string   `json:"module_type" mapstructure:"module_type"`
	Operations []string `json:"operations,omitempty"`
}

type RuleInitialRun struct {
	Queued int
}

// RuleDefinitionsQueryParams contains rule-definition query parameters.
type RuleDefinitionsQueryParams struct {
	TransitionOnly bool
	PaginationQueryParameters
	NamePattern string
	Status      string
	Branch      string
	KNID        string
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

// RuleRunRequest is the body of a rule run. ObjectTypeID selects which branch object type is
// evaluated; it may be omitted only when every branch addresses the same object type.
// InstanceIdentities lists the object instances to run the rule against; each entry maps the object
// type's primary key property names to values.
type RuleRunRequest struct {
	Branch             string           `json:"branch,omitempty"`
	ObjectTypeID       string           `json:"object_type_id,omitempty"`
	InstanceIdentities []map[string]any `json:"instance_identities"`
	// TraceLimit is a pointer so that an absent value means "use the default" while an explicit
	// zero means "return statistics only".
	TraceLimit    *int `json:"trace_limit,omitempty"`
	IncludeSource bool `json:"include_source,omitempty"`
}

// RuleActionPreviewValue is one resolved property or parameter value of a previewed action.
type RuleActionPreviewValue struct {
	Property string `json:"property,omitempty"`
	Name     string `json:"name,omitempty"`
	Value    any    `json:"value,omitempty"`
}

// RuleActionPreviewUpdateValue is one property change of a previewed update target.
type RuleActionPreviewUpdateValue struct {
	Property   string `json:"property"`
	Previous   any    `json:"previous,omitempty"`
	Value      any    `json:"value,omitempty"`
	SourceKind string `json:"source_kind,omitempty"`
	Warning    string `json:"warning,omitempty"`
}

// RuleActionPreviewUpdate is one instance an update_property action would modify. Building it never
// writes the instance.
type RuleActionPreviewUpdate struct {
	TargetKind        string                          `json:"target_kind"`
	ObjectTypeID      string                          `json:"object_type_id"`
	RelationTypeID    string                          `json:"relation_type_id,omitempty"`
	RelationDirection string                          `json:"relation_direction,omitempty"`
	InstanceID        string                          `json:"instance_id"`
	InstanceDisplay   string                          `json:"instance_display"`
	PrimaryKeyValues  map[string]any                  `json:"primary_key_values,omitempty"`
	Properties        []*RuleActionPreviewUpdateValue `json:"properties"`
}

// RuleActionPreview is the read-only, instance-resolved form of a rule action. Rendering it never
// creates an object, runs an action type, or calls the execution factory.
type RuleActionPreview struct {
	Kind             string                     `json:"kind"`
	Text             string                     `json:"text,omitempty"`
	ObjectTypeID     string                     `json:"object_type_id,omitempty"`
	Properties       []*RuleActionPreviewValue  `json:"properties,omitempty"`
	TargetType       string                     `json:"target_type,omitempty"`
	ActionTypeID     string                     `json:"action_type_id,omitempty"`
	Function         *RuleActionFunctionRef     `json:"function,omitempty"`
	Parameters       []*RuleActionPreviewValue  `json:"parameters,omitempty"`
	Updates          []*RuleActionPreviewUpdate `json:"updates,omitempty"`
	UpdateTotal      int                        `json:"update_total,omitempty"`
	UpdatesTruncated bool                       `json:"updates_truncated,omitempty"`
	Warnings         []string                   `json:"warnings,omitempty"`
}

// RuleRunTraceEntry describes one instance in a trial run trace.
type RuleRunTraceEntry struct {
	InstanceID      string             `json:"instance_id"`
	InstanceDisplay string             `json:"instance_display"`
	Matched         bool               `json:"matched"`
	ObjectTypeID    string             `json:"object_type_id"`
	BranchIndex     int                `json:"branch_index"`
	Action          *RuleActionPreview   `json:"action"`
	Actions         []*RuleActionPreview `json:"actions,omitempty"`
}

// RuleRunInstance is the single instance inspected when the run requested exactly one identity.
type RuleRunInstance struct {
	InstanceID       string             `json:"instance_id"`
	PrimaryKeyValues map[string]any     `json:"primary_key_values,omitempty"`
	InstanceDisplay  string             `json:"instance_display"`
	Matched          bool               `json:"matched"`
	ObjectTypeID     string             `json:"object_type_id"`
	BranchIndex      int                `json:"branch_index"`
	Action           *RuleActionPreview   `json:"action"`
	Actions          []*RuleActionPreview `json:"actions,omitempty"`
	Source           map[string]any     `json:"source,omitempty"`
}

// RuleRunResult is returned by a trial run; nothing is persisted. The counters satisfy
// scanned = matched + unmatched.
type RuleRunResult struct {
	Mode           string               `json:"mode"`
	RuleID         string               `json:"rule_id"`
	RuleVersion    int                  `json:"rule_version"`
	ObjectTypeID   string               `json:"object_type_id"`
	IndexName      string               `json:"index_name"`
	Scanned        int                  `json:"scanned"`
	Matched        int                  `json:"matched"`
	Unmatched      int                  `json:"unmatched"`
	BranchCounts   map[string]int       `json:"branch_counts"`
	TraceTotal     int                  `json:"trace_total"`
	TraceTruncated bool                 `json:"trace_truncated"`
	Trace          []*RuleRunTraceEntry `json:"trace"`
	Instance       *RuleRunInstance     `json:"instance,omitempty"`
}

// Rule execution statuses. `accepted` is used only for asynchronous action-type executions: the
// request was accepted by ontology-query, but the final outcome is tracked by that execution.
const (
	RULE_EXECUTE_STATUS_SUCCEEDED = "succeeded"
	RULE_EXECUTE_STATUS_PARTIAL   = "partial"
	RULE_EXECUTE_STATUS_FAILED    = "failed"
	RULE_EXECUTE_STATUS_SKIPPED   = "skipped"
	RULE_EXECUTE_STATUS_ACCEPTED  = "accepted"
)

// RULE_EXECUTE_TRIGGER_TYPE is the trigger type recorded for an action type executed by a rule.
// ontology-query only stores it; the value keeps rule executions distinguishable in action logs.
const RULE_EXECUTE_TRIGGER_TYPE = "rule"

// RuleExecuteRequest is the body of a real rule execution. It accepts neither trace nor source
// options: every matched instance is executed and its outcome is returned in full.
type RuleExecuteRequest struct {
	// Only the outbox processor supplies the mutation that caused this execution.
	Trigger *RuleTriggerEvent `json:"-" mapstructure:"-"`
	// Only a trusted outbox worker may supply a deleted row.
	DeletedSnapshot    map[string]any   `json:"-" mapstructure:"-"`
	Branch             string           `json:"branch,omitempty"`
	ObjectTypeID       string           `json:"object_type_id,omitempty"`
	InstanceIdentities []map[string]any `json:"instance_identities"`
}

// RuleActionExecutionUpdate is the execution outcome of one update_property target change.
type RuleActionExecutionUpdate struct {
	*RuleActionPreviewUpdate
	Status string `json:"status"`
	Error  string `json:"error,omitempty"`
}

// RuleCreatedInstance identifies the object instance created by a create_object action.
type RuleCreatedInstance struct {
	ObjectTypeID     string         `json:"object_type_id"`
	InstanceID       string         `json:"instance_id"`
	PrimaryKeyValues map[string]any `json:"primary_key_values,omitempty"`
}

// FixedActionRequest binds literal values only. The server derives the scope from the action ID.
type FixedActionRequest struct {
	ActionID   string         `json:"action_id"`
	Parameters map[string]any `json:"parameters"`
	Confirmed  bool           `json:"confirmed"`
}

// RuleActionExecution is the real outcome of one action applied to one matched instance.
type RuleActionExecution struct {
	RuleFeedback *InstanceRuleFeedback `json:"rule_feedback,omitempty"`
	ActionTypeID string `json:"action_type_id,omitempty"`
	Kind        string                       `json:"kind"`
	Status      string                       `json:"status"`
	Updates     []*RuleActionExecutionUpdate `json:"updates,omitempty"`
	UpdateTotal int                          `json:"update_total,omitempty"`
	Created     *RuleCreatedInstance         `json:"created,omitempty"`
	ExecutionID string                       `json:"execution_id,omitempty"`
	Warnings    []string                     `json:"warnings,omitempty"`
	Error       string                       `json:"error,omitempty"`
}

// RuleExecuteInstanceResult is the execution outcome of one scanned instance.
type RuleExecuteInstanceResult struct {
	InstanceID      string               `json:"instance_id"`
	InstanceDisplay string               `json:"instance_display"`
	Matched         bool                 `json:"matched"`
	ObjectTypeID    string               `json:"object_type_id"`
	BranchIndex     int                  `json:"branch_index"`
	Action          *RuleActionExecution   `json:"action,omitempty"`
	Actions         []*RuleActionExecution `json:"actions,omitempty"`
}

// RuleExecuteResult is returned by a real rule execution. Execution is not atomic: every matched
// instance and every write target reports its own status, and failures do not roll back writes that
// already succeeded. The counters satisfy scanned = matched + unmatched.
type RuleExecuteResult struct {
	Mode         string                       `json:"mode"`
	RuleID       string                       `json:"rule_id"`
	RuleVersion  int                          `json:"rule_version"`
	ObjectTypeID string                       `json:"object_type_id"`
	IndexName    string                       `json:"index_name"`
	Scanned      int                          `json:"scanned"`
	Matched      int                          `json:"matched"`
	Unmatched    int                          `json:"unmatched"`
	Succeeded    int                          `json:"succeeded"`
	Partial      int                          `json:"partial"`
	Failed       int                          `json:"failed"`
	Skipped      int                          `json:"skipped"`
	Accepted     int                          `json:"accepted"`
	Results      []*RuleExecuteInstanceResult `json:"results"`
}

// ActionList reads legacy branches without allowing ambiguous or incomplete sequences.
func (b *RuleBranch) ActionList() []*RuleAction {
	if b == nil {
		return nil
	}
	if b.Action != nil {
		if b.Actions != nil {
			return nil
		}
		return []*RuleAction{b.Action}
	}
	for _, action := range b.Actions {
		if action == nil {
			return nil
		}
	}
	return b.Actions
}

func (r *RuleExecuteInstanceResult) ActionList() []*RuleActionExecution {
	if r == nil {
		return nil
	}
	if r.Action != nil {
		return []*RuleActionExecution{r.Action}
	}
	return r.Actions
}
