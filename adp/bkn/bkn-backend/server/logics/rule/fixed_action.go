// Copyright openbkn.ai
// Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

package rule

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"

	"github.com/openbkn-ai/bkn-foundry/comm-go/rest"

	berrors "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/errors"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
	ms "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/logics/managed_storage"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/logics/permission"
)

const (
	createInstance = "builtin:create_instance"
	deleteInstance = "builtin:delete_instance"
	updateInstance = "builtin:update_instance"
	createObjectType = "builtin:create_object_type"
	createRelationInstance = "builtin:create_relation_instance"
	createRelationType = "builtin:create_relation_type"
)

type FixedParameter struct {
	Name string `json:"name"`
	DisplayName string `json:"display_name,omitempty"`
	Type string `json:"type"`
	Required bool `json:"required"`
	PrimaryKey bool `json:"primary_key,omitempty"`
}

type FixedAction struct {
	waitForRules bool
	link *relationPlan
	ID string `json:"id"`
	ObjectTypeID string `json:"object_type_id,omitempty"`
	ObjectTypeName string `json:"object_type_name,omitempty"`
	Parameters []FixedParameter `json:"parameters"`
}

var globalActions = []FixedAction{
	{ID: createObjectType, Parameters: []FixedParameter{
		{Name: "id", Type: "string", Required: true},
		{Name: "name", Type: "string", Required: true},
		{Name: "data_source", Type: "object"},
		{Name: "data_properties", Type: "array", Required: true},
		{Name: "primary_keys", Type: "array", Required: true},
		{Name: "display_key", Type: "string", Required: true},
	}},
	{ID: createRelationInstance, Parameters: []FixedParameter{
		{Name: "relation_type_id", Type: "string", Required: true},
		{Name: "source_instance", Type: "instance", Required: true},
		{Name: "target_instance", Type: "instance", Required: true},
		{Name: "write_side", Type: "string"},
	}},
	{ID: createRelationType, Parameters: []FixedParameter{
		{Name: "id", Type: "string", Required: true},
		{Name: "name", Type: "string", Required: true},
		{Name: "source_object_type_id", Type: "string", Required: true},
		{Name: "target_object_type_id", Type: "string", Required: true},
		{Name: "type", Type: "string", Required: true},
		{Name: "mapping_rules", Type: "json", Required: true},
	}},
}

// Fixed actions have no persisted rows. Their identity survives a network export and their
// parameter lists follow the current object model, including composite primary keys.
func FixedActions(objects []*interfaces.ObjectType) []FixedAction {
	actions := make([]FixedAction, 0, len(globalActions)+3*len(objects))
	actions = append(actions, globalActions...)
	for _, ot := range objects {
		for _, op := range []string{createInstance, deleteInstance, updateInstance} {
			actions = append(actions, objectAction(op, ot))
		}
	}
	return actions
}

// Managed networks can infer keys and mappings. Keep the ordinary catalog
// immutable so concurrent requests never change other networks' requirements.
func managedModelAction(action FixedAction) FixedAction {
	if action.ID != createObjectType && action.ID != createRelationType {
		return action
	}
	action.Parameters = slices.Clone(action.Parameters)
	for n, p := range action.Parameters {
		switch p.Name {
		case "primary_keys", "display_key", "mapping_rules":
			action.Parameters[n].Required = false
		}
	}
	if action.ID == createRelationType {
		action.Parameters = append(action.Parameters, FixedParameter{Name: "reference_side", Type: "string"})
	}
	return action
}

func NetworkFixedActions(ctx context.Context, kn, branch string, objects []*interfaces.ObjectType) ([]FixedAction, error) {
	target, err := ms.Network(ctx, kn, branch)
	if err != nil {
		return nil, err
	}
	actions := FixedActions(objects)
	if target.Generation != "" {
		for n := range globalActions {
			actions[n] = managedModelAction(actions[n])
		}
	}
	return actions, nil
}

func objectAction(op string, ot *interfaces.ObjectType) FixedAction {
	action := FixedAction{ID: op + ":" + ot.OTID, ObjectTypeID: ot.OTID, ObjectTypeName: ot.OTName, Parameters: []FixedParameter{}}
	for _, p := range ot.DataProperties {
		if p == nil {
			continue
		}
		key := slices.Contains(ot.PrimaryKeys, p.Name)
		if !key && op == deleteInstance {
			continue
		}
		action.Parameters = append(action.Parameters, FixedParameter{
			Name: p.Name, DisplayName: p.DisplayName, Type: p.Type, PrimaryKey: key,
			Required: key || (op == createInstance && p.Required),
		})
	}
	return action
}

func fixedOperation(id string) (string, string) {
	for _, action := range globalActions {
		if action.ID == id {
			return id, ""
		}
	}
	for _, op := range []string{createInstance, deleteInstance, updateInstance} {
		if ot, ok := strings.CutPrefix(id, op+":"); ok && ot != "" && !strings.Contains(ot, ":") {
			return op, ot
		}
	}
	return "", ""
}

func fixedInvalid(ctx context.Context, key, name string) error {
	return rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_Rule_InvalidParameter).
		WithErrorDetails(ruleInvalidParameterDetail(ctx, key, map[string]any{"name": name}))
}

func (rs *ruleService) resolveFixedAction(ctx context.Context, kn, branch string, a *interfaces.RuleAction,
	cache *ruleValidationCache) (*FixedAction, error) {
	op, id := fixedOperation(a.ActionTypeID)
	if op == "" || a.Kind != interfaces.RULE_ACTION_KIND_EXECUTE_OPERATION ||
		(a.TargetType != "" && a.TargetType != interfaces.RULE_ACTION_TARGET_ACTION_TYPE) || a.Function != nil {
		return nil, fixedInvalid(ctx, "FixedActionRequired", "")
	}
	var schema FixedAction
	if id != "" {
		ot, err := rs.loadRuleObjectType(ctx, kn, branch, id, cache)
		if err != nil {
			return nil, err
		}
		if len(ot.PrimaryKeys) == 0 {
			return nil, fixedInvalid(ctx, "PrimaryKeyUnsupported", "")
		}
		for _, key := range ot.PrimaryKeys {
			if !slices.ContainsFunc(ot.DataProperties, func(p *interfaces.DataProperty) bool {
				return p != nil && p.Name == key
			}) {
				return nil, fixedInvalid(ctx, "PrimaryKeyUnsupported", "")
			}
		}
		schema = objectAction(op, ot)
	} else {
		for _, global := range globalActions {
			if global.ID == op {
				schema = global
			}
		}
	}

	if op == createObjectType || op == createRelationType {
		target, err := ms.Network(ctx, kn, branch)
		if err != nil {
			return nil, err
		}
		if target.Generation != "" {
			schema = managedModelAction(schema)
		}
	}
	provided := make(map[string]*interfaces.RuleActionValueSource)
	for _, entry := range a.Parameters {
		if entry == nil || entry.Value == nil {
			return nil, fixedInvalid(ctx, "ActionValueRequired", "")
		}
		if _, duplicate := provided[entry.Name]; duplicate {
			return nil, fixedInvalid(ctx, "ActionParameterDuplicated", entry.Name)
		}
		provided[entry.Name] = entry.Value
	}
	if op == createRelationInstance {
		plan, err := rs.resolveRelationPlan(ctx, kn, branch, provided, cache)
		if err != nil {
			return nil, err
		}
		schema.link = plan
	}
	changes := 0
	for _, p := range schema.Parameters {
		source := provided[p.Name]
		if source == nil {
			if p.Required {
				return nil, fixedInvalid(ctx, "FixedParameterRequired", p.Name)
			}
			continue
		}
		if source.Kind == interfaces.RULE_ACTION_VALUE_SOURCE_AUTO_ID {
			if op != createInstance || !p.PrimaryKey || p.Type != "string" || len(source.Property) != 0 ||
				source.Value != nil || source.Scope != nil || !singlePrimaryKey(schema.Parameters) {
				return nil, fixedInvalid(ctx, "ActionValueSourceInvalid", p.Name)
			}
			delete(provided, p.Name)
			continue
		}
		if source.Kind != "" && source.Kind != interfaces.RULE_ACTION_VALUE_SOURCE_CONST &&
			source.Kind != interfaces.RULE_ACTION_VALUE_SOURCE_INSTANCE_PROPERTY &&
			!(op == createRelationInstance && p.Type == "instance" && source.Kind == interfaces.RULE_ACTION_VALUE_SOURCE_BRANCH_INSTANCE) {
			return nil, fixedInvalid(ctx, "ActionValueSourceInvalid", "")
		}
		delete(provided, p.Name)
		if !p.PrimaryKey {
			changes++
		}
		if source.Kind == "" || source.Kind == interfaces.RULE_ACTION_VALUE_SOURCE_CONST {
			if isBlankRuleValue(source.Value) {
				return nil, fixedInvalid(ctx, "FixedParameterRequired", p.Name)
			}
			if id == "" && !validFixedJSON(p.Type, source.Value) {
				return nil, fixedInvalid(ctx, "FixedParameterJSON", p.Name)
			}
		}
	}
	for name := range provided {
		return nil, fixedInvalid(ctx, "ActionParameterInvalid", name)
	}
	if op == updateInstance && changes == 0 {
		return nil, fixedInvalid(ctx, "ActionPropertyRequired", "")
	}
	return &schema, nil
}

func singlePrimaryKey(parameters []FixedParameter) bool {
	count := 0
	for _, p := range parameters {
		if p.PrimaryKey {
			count++
		}
	}
	return count == 1
}

func fixedJSON(value any) (any, error) {
	if raw, ok := value.(string); ok {
		decoder := json.NewDecoder(strings.NewReader(raw))
		decoder.UseNumber()
		if !json.Valid([]byte(raw)) {
			return nil, fmt.Errorf("invalid JSON input")
		}
		if err := decoder.Decode(&value); err != nil {
			return nil, err
		}
	}
	return value, nil
}

func validFixedJSON(kind string, value any) bool {
	switch kind {
	case "object", "array", "json":
		v, err := fixedJSON(value)
		if err != nil {
			return false
		}
		switch v.(type) {
		case map[string]any:
			return kind != "array"
		case []any, []string:
			return kind != "object"
		}
		return false
	default:
		return true
	}
}

// ModelActionWriter reuses the same validation and transactional publication as the HTTP API.
type ModelActionWriter interface {
	CreateActionObjectType(context.Context, *interfaces.ObjectType) error
	CreateActionRelationType(context.Context, *interfaces.RelationType) error
}

// BindModelActionWriter runs during server composition before any workers start.
func BindModelActionWriter(service interfaces.RuleService, writer ModelActionWriter) {
	service.(*ruleService).modelWriter = writer
}

// ExecuteFixedAction shares the rule preflight and writer, without fabricating a rule
// or allowing callers to supply branch references, arbitrary functions or schema overrides.
func (rs *ruleService) ExecuteFixedAction(ctx context.Context, knID, branch string,
	request interfaces.FixedActionRequest) (*interfaces.RuleActionExecution, error) {
	if !request.Confirmed {
		return nil, fixedInvalid(ctx, "FixedConfirmationRequired", "")
	}
	op, objectID := fixedOperation(request.ActionID)
	if op == "" {
		return nil, fixedInvalid(ctx, "FixedActionRequired", "")
	}
	var ids []string
	if objectID != "" {
		ids = []string{objectID}
	}
	if err := permission.ValidateKNChildAuthorizationIDs(ctx, knID, ids); err != nil {
		return nil, err
	}
	if err := rs.checkKNPermission(ctx, knID, interfaces.OPERATION_TYPE_MODIFY); err != nil {
		return nil, err
	}
	action := &interfaces.RuleAction{
		Kind:         interfaces.RULE_ACTION_KIND_EXECUTE_OPERATION,
		TargetType:   interfaces.RULE_ACTION_TARGET_ACTION_TYPE,
		ActionTypeID: request.ActionID,
	}
	for _, name := range sortedRuleKeys(request.Parameters) {
		action.Parameters = append(action.Parameters, &interfaces.RuleActionParameterValue{
			Name: name,
			Value: &interfaces.RuleActionValueSource{
				Kind: interfaces.RULE_ACTION_VALUE_SOURCE_CONST, Value: request.Parameters[name],
			},
		})
	}
	plan := &ruleExecutionPlan{action: action}
	if err := rs.preflightRuleExecution(ctx, knID, branch, []*ruleExecutionPlan{plan}); err != nil {
		return nil, err
	}
	// Only direct invocations wait for feedback. A rule worker must never wait for itself.
	plan.fixed.waitForRules = true
	result := &interfaces.RuleActionExecution{ActionTypeID: request.ActionID, Kind: action.Kind}
	if err := rs.executeFixed(ctx, knID, branch, plan.fixed, maps.Clone(request.Parameters), nil, result); err != nil {
		return nil, err
	}
	result.Status = interfaces.RULE_EXECUTE_STATUS_SUCCEEDED
	return result, nil
}

func (rs *ruleService) executeFixed(ctx context.Context, kn, branch string, schema *FixedAction,
	args, expected map[string]any, result *interfaces.RuleActionExecution) error {
	op, id := fixedOperation(schema.ID)
	keys := map[string]any{}
	for _, p := range schema.Parameters {
		v, ok := args[p.Name]
		if p.Required && isBlankRuleValue(v) {
			return fixedInvalid(ctx, "FixedParameterRequired", p.Name)
		}
		if !ok {
			continue
		}
		if p.PrimaryKey {
			keys[p.Name] = v
			if op != createInstance {
				delete(args, p.Name)
			}
		}
		if id == "" && (p.Type == "json" || p.Type == "array" || p.Type == "object") {
			if !validFixedJSON(p.Type, v) {
				return fixedInvalid(ctx, "FixedParameterJSON", p.Name)
			}
			args[p.Name], _ = fixedJSON(v)
		}
	}
	var warning string
	switch op {
	case createInstance:
		created, err := rs.ots.CreateObjectInstance(ctx, kn, branch, id,
			&interfaces.ObjectInstanceCreateRequest{Branch: branch, Properties: args})
		if err != nil {
			return err
		}
		warning = created.EventWarning
		result.Created = &interfaces.RuleCreatedInstance{ObjectTypeID: id, InstanceID: created.InstanceID, PrimaryKeyValues: created.PrimaryKeyValues}
	case deleteInstance:
		deleted, err := rs.ots.DeleteObjectInstance(ctx, kn, branch, id,
			&interfaces.ObjectInstanceDeleteRequest{Branch: branch, PrimaryKeyValues: keys})
		if err != nil {
			return err
		}
		warning = deleted.EventWarning
	case updateInstance:
		updated, err := rs.ots.UpdateObjectInstanceProperties(ctx, kn, branch, id,
			&interfaces.ObjectInstancePropertyUpdateRequest{
				Branch: branch, PrimaryKeyValues: keys, Properties: args, ExpectedCurrentValues: expected,
				WaitForRules: schema.waitForRules,
			})
		if err != nil {
			return err
		}
		result.RuleFeedback = updated.RuleFeedback
		warning = updated.EventWarning
		change := &interfaces.RuleActionPreviewUpdate{
			ObjectTypeID: id, PrimaryKeyValues: keys, InstanceID: updated.InstanceID,
			TargetKind: "instance",
		}
		if expected != nil {
			change.TargetKind = "subject"
		}
		identity := make([]string, 0, len(keys))
		for _, key := range sortedRuleKeys(keys) {
			identity = append(identity, fmt.Sprintf("%s=%v", key, keys[key]))
		}
		change.InstanceDisplay = strings.Join(identity, ", ")
		for _, field := range sortedRuleKeys(updated.UpdatedProperties) {
			change.Properties = append(change.Properties, &interfaces.RuleActionPreviewUpdateValue{
				Property: field, Previous: updated.PreviousValues[field], Value: updated.UpdatedProperties[field],
			})
		}
		result.Updates = []*interfaces.RuleActionExecutionUpdate{{
			RuleActionPreviewUpdate: change, Status: interfaces.RULE_EXECUTE_STATUS_SUCCEEDED,
		}}
		result.UpdateTotal = 1
	case createRelationInstance:
		return rs.createRelation(ctx, kn, branch, schema.link, args, schema.waitForRules, result)
	case createObjectType, createRelationType:
		if rs.modelWriter == nil {
			return fmt.Errorf("model action writer unavailable")
		}
		raw, err := json.Marshal(args)
		if err != nil {
			return err
		}
		if op == createObjectType {
			ot := &interfaces.ObjectType{KNID: kn, Branch: branch}
			if err := json.Unmarshal(raw, ot); err != nil {
				return err
			}
			for _, p := range ot.DataProperties {
				if p == nil {
					return fixedInvalid(ctx, "FixedParameterJSON", "data_properties")
				}
			}
			return rs.modelWriter.CreateActionObjectType(ctx, ot)
		}
		rt := &interfaces.RelationType{KNID: kn, Branch: branch}
		if err := json.Unmarshal(raw, rt); err != nil {
			return err
		}
		return rs.modelWriter.CreateActionRelationType(ctx, rt)
	default:
		return fixedInvalid(ctx, "FixedActionRequired", "")
	}
	if warning != "" {
		result.Warnings = append(result.Warnings, warning)
	}
	return nil
}
