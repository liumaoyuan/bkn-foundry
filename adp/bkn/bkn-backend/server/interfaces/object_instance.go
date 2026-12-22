// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package interfaces

// ObjectInstancePropertyUpdateRequest writes property values back into one object instance.
//
// The instance is addressed by primary-key values rather than by a stored document ID: the
// document ID belongs to the dataset behind the object type and is not part of the object model,
// while primary keys are what callers of the object API already know.
type ObjectInstancePropertyUpdateRequest struct {
	// WaitForRules requests bounded post-write feedback. Normal writes stay asynchronous.
	WaitForRules bool `json:"-"`
	// Branch selects the knowledge-network branch the object type is read from.
	Branch string `json:"branch"`
	// PrimaryKeyValues maps every primary-key property name to the value that identifies the
	// instance. Every primary key of the object type is required and no other key is accepted.
	PrimaryKeyValues map[string]any `json:"primary_key_values"`
	// Properties maps property names to the values to write. Only data properties may be named,
	// and primary-key properties cannot be updated.
	Properties map[string]any `json:"properties"`
	// ExpectedCurrentValues is optional. When a property is listed, its stored value must equal
	// the expected one or the update is refused with 409, so a caller that read a value earlier
	// does not overwrite a concurrent change. The key set must be a subset of Properties.
	ExpectedCurrentValues map[string]any `json:"expected_current_values"`
}

// ObjectInstancePropertyUpdateResult reports what the update changed.
type ObjectInstancePropertyUpdateResult struct {
	RuleFeedback *InstanceRuleFeedback `json:"rule_feedback,omitempty"`
	EventWarning string `json:"event_warning,omitempty"`
	// InstanceID is the dataset document ID of the updated instance.
	InstanceID string `json:"instance_id"`
	// PrimaryKeyValues echoes the values that selected the instance.
	PrimaryKeyValues map[string]any `json:"primary_key_values"`
	// UpdatedProperties holds the written values, normalized to the declared property types.
	UpdatedProperties map[string]any `json:"updated_properties"`
	// PreviousValues holds the stored values the update replaced, keyed by property name.
	PreviousValues map[string]any `json:"previous_values"`
}

// ObjectInstanceCreateRequest creates one object instance in the object type's dataset.
type ObjectInstanceCreateRequest struct {
	// Branch selects the knowledge-network branch the object type is read from.
	Branch string `json:"branch"`
	// Properties maps data property names to the values of the new instance. Every primary-key
	// property is required; other properties are optional.
	Properties map[string]any `json:"properties"`
}

// ObjectInstanceCreateResult reports the created instance.
type ObjectInstanceCreateResult struct {
	EventWarning string `json:"event_warning,omitempty"`
	// InstanceID is the dataset document ID assigned to the new instance. A table
	// resource has no document ID, so it is empty there.
	InstanceID string `json:"instance_id"`
	// PrimaryKeyValues holds the normalized primary-key values of the new instance.
	PrimaryKeyValues map[string]any `json:"primary_key_values"`
	// Properties holds every written value, normalized to the declared property types.
	Properties map[string]any `json:"properties"`
}

// ObjectInstanceDeleteRequest deletes one object instance. Deletion is physical
// and affects exactly one row; batch requests call this operation once per item.
type ObjectInstanceDeleteRequest struct {
	// Branch selects the knowledge-network branch the object type is read from.
	Branch string `json:"branch"`
	// PrimaryKeyValues maps every primary-key property name to the value that
	// identifies the instance. Every primary key is required.
	PrimaryKeyValues map[string]any `json:"primary_key_values"`
	// ExpectedCurrentValues is optional. A listed property must still hold the
	// expected value when the delete reaches the store, or it is refused with 409.
	ExpectedCurrentValues map[string]any `json:"expected_current_values"`
}

// ObjectInstanceDeleteResult reports the deleted instance.
type ObjectInstanceDeleteResult struct {
	EventWarning string `json:"event_warning,omitempty"`
	// InstanceID is the dataset document ID of the deleted instance. A table
	// resource has no document ID, so it is empty there.
	InstanceID string `json:"instance_id"`
	// PrimaryKeyValues echoes the values that selected the instance.
	PrimaryKeyValues map[string]any `json:"primary_key_values"`
}

type InstanceEditorField struct {
	Name        string `json:"name"`
	DisplayName string `json:"display_name"`
	Type        string `json:"type"`
	PrimaryKey  bool   `json:"primary_key"`
	Required    bool   `json:"required"`
	Editable    bool   `json:"editable"`
}

type InstanceEditorSchema struct {
	ObjectTypeID   string                `json:"object_type_id"`
	ObjectTypeName string                `json:"object_type_name"`
	PrimaryKeys    []string              `json:"primary_keys"`
	Fields         []InstanceEditorField `json:"fields"`
	CanCreate      bool                  `json:"can_create"`
	CanUpdate      bool                  `json:"can_update"`
	CanDelete      bool                  `json:"can_delete"`
}

const InstanceBatchLimit = 200

type InstanceBatchRequest struct {
	Branch string              `json:"branch"`
	Items  []InstanceBatchItem `json:"items"`
}
type InstanceBatchItem struct {
	PrimaryKeyValues      map[string]any `json:"primary_key_values,omitempty"`
	Properties            map[string]any `json:"properties,omitempty"`
	ExpectedCurrentValues map[string]any `json:"expected_current_values,omitempty"`
}
type InstanceBatchOutcome struct {
	Index     int    `json:"index"`
	Status    int    `json:"status"`
	Action    string `json:"action"`
	Result    any    `json:"result,omitempty"`
	ErrorCode string `json:"error_code,omitempty"`
}
type InstanceBatchResult struct {
	Succeeded int                    `json:"succeeded"`
	Failed    int                    `json:"failed"`
	Results   []InstanceBatchOutcome `json:"results"`
}

// InstanceRuleFeedback is scoped to a single write, not the latest run on the same object.
type InstanceRuleFeedback struct {
	TriggerID       string                `json:"trigger_id,omitempty"`
	Status          string                `json:"status"`
	Runs            []InstanceRuleOutcome `json:"runs,omitempty"`
	RunsUnavailable bool                  `json:"runs_unavailable,omitempty"`
	FinalProperties map[string]any        `json:"final_properties,omitempty"`
	DifferingFields []string              `json:"differing_fields,omitempty"`
}

type InstanceRuleOutcome struct {
	RuleID        string   `json:"rule_id"`
	RuleName      string   `json:"rule_name"`
	Status        string   `json:"status"`
	Matched       bool     `json:"matched"`
	SkipReason    string   `json:"skip_reason,omitempty"`
	UpdatedFields []string `json:"updated_fields,omitempty"`
}
