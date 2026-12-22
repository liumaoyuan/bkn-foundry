// Copyright openbkn.ai
// Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

package rule

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"strings"

	"github.com/google/uuid"

	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/logics/permission"
)

type relationPlan struct {
	id, resource, side string
	source, target     *interfaces.ObjectType
	left, right        []interfaces.Mapping
}

func branchHasInstance(leaves []*interfaces.RuleCondition, subject string, scope *interfaces.RuleScope) bool {
	if scope == nil {
		return false
	}
	if scope.IsSubject() {
		return scope.ObjectTypeID == subject && scope.RelationDirection == ""
	}
	return slices.ContainsFunc(leaves, func(leaf *interfaces.RuleCondition) bool {
		return ruleScopeOf(leaf) == *scope
	})
}

func relationKeys(ctx context.Context, ot *interfaces.ObjectType, raw any) (map[string]any, error) {
	value, err := fixedJSON(raw)
	keys, ok := value.(map[string]any)
	if err != nil || !ok {
		return nil, fixedInvalid(ctx, "FixedEndpointInvalid", ot.OTID)
	}
	return normalizeRulePrimaryKeyValues(ctx, ot, keys)
}

// Resolve the relation from the current network. Endpoints and write destinations never
// come from caller-supplied resource IDs or column names.
func (rs *ruleService) resolveRelationPlan(ctx context.Context, kn, branch string,
	args map[string]*interfaces.RuleActionValueSource, cache *ruleValidationCache) (*relationPlan, error) {
	constant := func(name string) string {
		v := args[name]
		if v == nil || (v.Kind != "" && v.Kind != interfaces.RULE_ACTION_VALUE_SOURCE_CONST) || v.Scope != nil {
			return ""
		}
		text, _ := v.Value.(string)
		return text
	}
	id := constant("relation_type_id")
	if id == "" {
		return nil, fixedInvalid(ctx, "FixedParameterRequired", "relation_type_id")
	}
	if err := permission.ValidateKNChildAuthorizationIDs(ctx, kn, []string{id}); err != nil {
		return nil, err
	}
	rt, err := rs.loadRuleRelationType(ctx, kn, branch, id, cache)
	if err != nil {
		return nil, err
	}
	invalid := func() error { return fixedInvalid(ctx, "FixedRelationUnsupported", id) }
	if rt == nil {
		return nil, invalid()
	}
	if err := permission.ValidateKNChildAuthorizationIDs(ctx, kn, []string{rt.SourceObjectTypeID, rt.TargetObjectTypeID}); err != nil {
		return nil, err
	}
	plan := &relationPlan{id: id, side: constant("write_side")}
	switch rt.Type {
	case interfaces.RELATION_TYPE_DIRECT:
		if args["write_side"] != nil && plan.side != "source" && plan.side != "target" && plan.side != "auto" {
			return nil, invalid()
		}
		plan.left, err = directRelationMappings(rt)
		if err != nil {
			return nil, invalid()
		}
		plan.right = plan.left
	case interfaces.RELATION_TYPE_INDIRECT:
		var rules interfaces.InDirectMapping
		raw, err := json.Marshal(rt.MappingRules)
		if err != nil || json.Unmarshal(raw, &rules) != nil || rules.BackingDataSource == nil || args["write_side"] != nil {
			return nil, invalid()
		}
		plan.resource = rules.BackingDataSource.ID
		if strings.TrimSpace(plan.resource) == "" || plan.resource == interfaces.BKN_DATASET_ID {
			return nil, invalid()
		}
		plan.left, plan.right = rules.SourceMappingRules, rules.TargetMappingRules
	default:
		return nil, invalid()
	}
	if len(plan.left) == 0 || len(plan.right) == 0 {
		return nil, invalid()
	}
	plan.source, err = rs.loadRuleObjectType(ctx, kn, branch, rt.SourceObjectTypeID, cache)
	if err != nil {
		return nil, err
	}
	plan.target, err = rs.loadRuleObjectType(ctx, kn, branch, rt.TargetObjectTypeID, cache)
	if err != nil {
		return nil, err
	}
	for name, ot := range map[string]*interfaces.ObjectType{"source_instance": plan.source, "target_instance": plan.target} {
		v := args[name]
		if v == nil || len(ot.PrimaryKeys) == 0 {
			return nil, fixedInvalid(ctx, "FixedEndpointInvalid", name)
		}
		switch v.Kind {
		case interfaces.RULE_ACTION_VALUE_SOURCE_BRANCH_INSTANCE:
			if v.Scope == nil || v.Scope.ObjectTypeID != ot.OTID {
				return nil, fixedInvalid(ctx, "FixedEndpointInvalid", name)
			}
		case "", interfaces.RULE_ACTION_VALUE_SOURCE_CONST:
			if _, err := relationKeys(ctx, ot, v.Value); err != nil || v.Scope != nil {
				return nil, fixedInvalid(ctx, "FixedEndpointInvalid", name)
			}
		default:
			return nil, fixedInvalid(ctx, "FixedEndpointInvalid", name)
		}
	}
	if plan.source.OTID == plan.target.OTID && reflect.DeepEqual(args["source_instance"], args["target_instance"]) {
		return nil, fixedInvalid(ctx, "FixedEndpointSame", "")
	}
	return plan, nil
}

func (rs *ruleService) authorizeRelation(ctx context.Context, kn string, plan *relationPlan, subject string, action *interfaces.RuleAction) error {
	for _, entry := range action.Parameters {
		v := entry.Value
		if v.Kind == interfaces.RULE_ACTION_VALUE_SOURCE_BRANCH_INSTANCE &&
			(v.Scope == nil || (v.Scope.IsSubject() && v.Scope.ObjectTypeID != subject)) {
			return fixedInvalid(ctx, "FixedEndpointInvalid", entry.Name)
		}
	}
	if err := rs.ps.CheckPermission(ctx, interfaces.KNChildPermissionResource(interfaces.RESOURCE_TYPE_RELATION_TYPE, kn, plan.id),
		[]string{interfaces.OPERATION_TYPE_MODIFY}); err != nil {
		return err
	}
	for _, ot := range []*interfaces.ObjectType{plan.source, plan.target} {
		if err := rs.ps.CheckPermission(ctx, interfaces.KNChildPermissionResource(interfaces.RESOURCE_TYPE_OBJECT_TYPE, kn, ot.OTID),
			[]string{interfaces.OPERATION_TYPE_QUERY_DATA}); err != nil {
			return err
		}
	}
	return nil
}

type linkEndpoint struct {
	model        *interfaces.ObjectType
	keys, values map[string]any
}

func (rs *ruleService) loadLinkEndpoint(ctx context.Context, kn string, ot *interfaces.ObjectType, raw any,
	mappings []interfaces.Mapping, source bool) (*linkEndpoint, error) {
	keys, err := relationKeys(ctx, ot, raw)
	if err != nil {
		return nil, err
	}
	if ot.DataSource == nil || ot.DataSource.ID == "" {
		return nil, fixedInvalid(ctx, "FixedEndpointInvalid", ot.OTID)
	}
	visible, err := rs.ots.FilterObjectTypesForRead(ctx, kn, []*interfaces.ObjectType{ot})
	if err != nil {
		return nil, err
	}
	if len(visible) != 1 {
		return nil, fixedInvalid(ctx, "FixedEndpointInvalid", ot.OTID)
	}
	properties := ruleObjectTypeProperties(visible[0])
	names := slices.Clone(ot.PrimaryKeys)
	for _, m := range mappings {
		name := m.TargetProp.Name
		if source {
			name = m.SourceProp.Name
		}
		names = append(names, name)
	}
	fields := map[string]string{}
	for _, name := range names {
		p := properties[name]
		if p == nil || p.MaskRule != nil || name == "" {
			return nil, fixedInvalid(ctx, "FixedEndpointInvalid", name)
		}
		field := name
		if p.MappedField != nil && p.MappedField.Name != "" {
			field = p.MappedField.Name
		}
		if previous, ok := fields[field]; ok && previous != name {
			return nil, fixedInvalid(ctx, "FixedEndpointInvalid", name)
		}
		fields[field] = name
	}
	identity := map[string]any{}
	for field, name := range fields {
		if key, ok := keys[name]; ok {
			identity[field] = key
		}
	}
	rows, err := rs.lookupLinkRows(ctx, ot.DataSource.ID, identity, sortedRuleKeys(fields))
	if err != nil {
		return nil, err
	}
	if len(rows) != 1 {
		return nil, fixedInvalid(ctx, "FixedEndpointInvalid", ot.OTID)
	}
	values := map[string]any{}
	for field, name := range fields {
		values[name] = rows[0][field]
	}
	return &linkEndpoint{model: ot, keys: keys, values: values}, nil
}

func (rs *ruleService) lookupLinkRows(ctx context.Context, resource string, match map[string]any,
	fields []string) ([]map[string]any, error) {
	conditions := make([]map[string]any, 0, len(match))
	for _, field := range sortedRuleKeys(match) {
		if field == "" || isBlankRuleValue(match[field]) {
			return nil, fixedInvalid(ctx, "FixedEndpointInvalid", field)
		}
		conditions = append(conditions, map[string]any{
			"field": field, "operation": "==", "value_from": "const", "value": match[field],
		})
	}
	if len(conditions) == 0 {
		return nil, fixedInvalid(ctx, "FixedEndpointInvalid", resource)
	}
	filter := conditions[0]
	if len(conditions) > 1 {
		filter = map[string]any{"operation": "and", "sub_conditions": conditions}
	}
	live := true
	resp, err := rs.vba.QueryResourceDataAs(ctx, ruleAccountInfo(ctx), resource, &interfaces.ResourceDataQueryParams{
		FilterCondition: filter, OutputFields: fields, IgnoreLocalIndex: &live,
		Paging: interfaces.ResourceDataPagingRequest{Mode: "single", Limit: 2},
	})
	if err != nil {
		return nil, err
	}
	if resp == nil {
		return nil, fmt.Errorf("empty resource query response")
	}
	return resp.Entries, nil
}

func (rs *ruleService) createRelation(ctx context.Context, kn, branch string, plan *relationPlan,
	args map[string]any, waitForRules bool, result *interfaces.RuleActionExecution) error {
	if plan == nil {
		return fixedInvalid(ctx, "FixedRelationUnsupported", "")
	}
	source, err := rs.loadLinkEndpoint(ctx, kn, plan.source, args["source_instance"], plan.left, true)
	if err != nil {
		return err
	}
	target, err := rs.loadLinkEndpoint(ctx, kn, plan.target, args["target_instance"], plan.right, false)
	if err != nil {
		return err
	}
	if source.model.OTID == target.model.OTID && reflect.DeepEqual(source.keys, target.keys) {
		return fixedInvalid(ctx, "FixedEndpointSame", "")
	}
	if plan.resource != "" {
		return rs.insertLinkRow(ctx, plan, source, target)
	}
	owner, patch, expected, err := directLinkPatch(ctx, plan, source, target)
	if err != nil || owner == nil {
		return err
	}
	if err := rs.checkRuleObjectTypeWritePermission(ctx, kn, owner.model.OTID); err != nil {
		return err
	}
	updated, err := rs.ots.UpdateObjectInstanceProperties(ctx, kn, branch, owner.model.OTID,
		&interfaces.ObjectInstancePropertyUpdateRequest{
			Branch: branch, PrimaryKeyValues: owner.keys, Properties: patch, ExpectedCurrentValues: expected,
			WaitForRules: waitForRules,
		})
	if err != nil {
		return err
	}
	result.RuleFeedback = updated.RuleFeedback
	if updated.EventWarning != "" {
		result.Warnings = append(result.Warnings, updated.EventWarning)
	}
	change := &interfaces.RuleActionPreviewUpdate{
		ObjectTypeID: owner.model.OTID, InstanceID: updated.InstanceID, PrimaryKeyValues: owner.keys,
		TargetKind: "instance", RelationTypeID: plan.id, InstanceDisplay: formatRuleIdentityDisplay(owner.model, owner.keys),
	}
	for _, name := range sortedRuleKeys(patch) {
		change.Properties = append(change.Properties, &interfaces.RuleActionPreviewUpdateValue{
			Property: name, Previous: expected[name], Value: patch[name],
		})
	}
	result.Updates = []*interfaces.RuleActionExecutionUpdate{{
		RuleActionPreviewUpdate: change, Status: interfaces.RULE_EXECUTE_STATUS_SUCCEEDED,
	}}
	result.UpdateTotal = 1
	return nil
}

// All differing columns must be writable on the same side. Never split a composite
// relationship into two independent writes or copy a blank join value.
func directLinkPatch(ctx context.Context, plan *relationPlan, source, target *linkEndpoint) (
	*linkEndpoint, map[string]any, map[string]any, error) {
	canSource, canTarget := plan.side != "target", plan.side != "source"
	changed := false
	for _, m := range plan.left {
		a, b := m.SourceProp.Name, m.TargetProp.Name
		x, y := source.values[a], target.values[b]
		if !isBlankRuleValue(x) && !isBlankRuleValue(y) && fmt.Sprint(x) == fmt.Sprint(y) {
			continue
		}
		changed = true
		canSource = canSource && !slices.Contains(source.model.PrimaryKeys, a) && !isBlankRuleValue(y)
		canTarget = canTarget && !slices.Contains(target.model.PrimaryKeys, b) && !isBlankRuleValue(x)
	}
	if !changed {
		return nil, nil, nil, nil
	}
	if canSource == canTarget {
		return nil, nil, nil, fixedInvalid(ctx, "FixedLinkDirection", plan.id)
	}
	owner := source
	if canTarget {
		owner = target
	}
	patch, expected := map[string]any{}, map[string]any{}
	for _, m := range plan.left {
		field, value := m.SourceProp.Name, target.values[m.TargetProp.Name]
		if canTarget {
			field, value = m.TargetProp.Name, source.values[m.SourceProp.Name]
		}
		if _, duplicate := expected[field]; duplicate {
			return nil, nil, nil, fixedInvalid(ctx, "FixedRelationUnsupported", plan.id)
		}
		expected[field] = owner.values[field]
		if isBlankRuleValue(owner.values[field]) || fmt.Sprint(owner.values[field]) != fmt.Sprint(value) {
			patch[field] = value
		}
	}
	for name := range expected {
		if _, written := patch[name]; !written {
			delete(expected, name)
		}
	}
	return owner, patch, expected, nil
}

func linkRow(ctx context.Context, plan *relationPlan, source, target *linkEndpoint) (map[string]any, error) {
	row := map[string]any{}
	for _, m := range plan.left {
		row[m.TargetProp.Name] = source.values[m.SourceProp.Name]
	}
	for _, m := range plan.right {
		row[m.SourceProp.Name] = target.values[m.TargetProp.Name]
	}
	if len(row) != len(plan.left)+len(plan.right) {
		return nil, fixedInvalid(ctx, "FixedRelationUnsupported", plan.id)
	}
	for name, value := range row {
		if name == "" || isBlankRuleValue(value) {
			return nil, fixedInvalid(ctx, "FixedEndpointInvalid", name)
		}
	}
	return row, nil
}

func (rs *ruleService) insertLinkRow(ctx context.Context, plan *relationPlan, source, target *linkEndpoint) error {
	row, err := linkRow(ctx, plan, source, target)
	if err != nil {
		return err
	}
	resource, err := rs.vba.GetResourceSchema(ctx, plan.resource, interfaces.OPERATION_TYPE_QUERY_DATA)
	if err != nil {
		return err
	}
	if resource == nil || (resource.Category != "table" && resource.Category != "dataset") {
		return fixedInvalid(ctx, "FixedRelationUnsupported", plan.id)
	}
	existing, err := rs.lookupLinkRows(ctx, plan.resource, row, sortedRuleKeys(row))
	if err != nil || len(existing) > 0 {
		return err
	}
	if resource.Category == "table" {
		_, err = rs.vba.CreateTableRow(ctx, plan.resource, &interfaces.TableRowCreateRequest{Values: row})
		return err
	}
	id, err := uuid.NewV7()
	if err != nil {
		return err
	}
	return rs.vba.WriteDatasetDocument(ctx, plan.resource, id.String(), row)
}
