// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package rule

import (
	"context"
	"fmt"
	"sort"
	"strings"

	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
)

// ruleUpdateTarget is one instance an update_property action would modify.
type ruleUpdateTarget struct {
	Kind              string
	ObjectTypeID      string
	RelationTypeID    string
	RelationDirection string
	InstanceID        string
	Display           string
	PrimaryKeyValues  map[string]any
	Source            map[string]any
	Mapping           map[string]string
}

// buildRuleUpdatePreview resolves every target of an update_property action and the old and new
// value of every property. It never writes an instance.
func (rs *ruleService) buildRuleUpdatePreview(ctx context.Context,
	preview *interfaces.RuleActionPreview, action *interfaces.RuleAction,
	subject *ruleInstanceResult, subjectObjectType *interfaces.ObjectType,
	subjectMapping map[string]string,
	conditionScopes map[string]struct{},
	witnesses map[string]map[string]*ruleRelatedInstance,
	resolver *ruleRelationResolver) error {
	targets, err := resolveRuleUpdateTargets(ctx, action, subject, subjectObjectType,
		subjectMapping, conditionScopes, witnesses, resolver)
	if err != nil {
		return err
	}
	preview.ObjectTypeID = strings.TrimSpace(action.UpdateTargetTypeID)
	preview.UpdateTotal = len(targets)
	if len(targets) == 0 {
		preview.Warnings = append(preview.Warnings,
			fmt.Sprintf("update_target_empty:%s", ruleUpdateTargetScopeKey(action)))
		return nil
	}

	limit := interfaces.RuleActionPreviewUpdateLimit
	if len(targets) > limit {
		targets = targets[:limit]
		preview.UpdatesTruncated = true
	}
	preview.Updates = make([]*interfaces.RuleActionPreviewUpdate, 0, len(targets))
	for _, target := range targets {
		update := &interfaces.RuleActionPreviewUpdate{
			TargetKind:        target.Kind,
			ObjectTypeID:      target.ObjectTypeID,
			RelationTypeID:    target.RelationTypeID,
			RelationDirection: target.RelationDirection,
			InstanceID:        target.InstanceID,
			InstanceDisplay:   target.Display,
			PrimaryKeyValues:  target.PrimaryKeyValues,
			Properties:        make([]*interfaces.RuleActionPreviewUpdateValue, 0, len(action.Properties)),
		}
		for _, entry := range action.Properties {
			if entry == nil {
				continue
			}
			property := strings.TrimSpace(entry.Property)
			previous, _ := lookupRuleActionSourceValue(target.Source, property, target.Mapping)
			value, warning := resolveRuleActionValue(entry.Value, subject.Source, subjectMapping)
			sourceKind := ruleActionValueSourceKind(entry.Value)
			if sourceKind == interfaces.RULE_ACTION_VALUE_SOURCE_TARGET_PROPERTY {
				value, warning = resolveRuleTargetPropertyValue(entry.Value, target)
			}
			updateValue := &interfaces.RuleActionPreviewUpdateValue{
				Property:   property,
				Previous:   previous,
				Value:      value,
				SourceKind: sourceKind,
				Warning:    warning,
			}
			if warning != "" {
				preview.Warnings = append(preview.Warnings,
					fmt.Sprintf("%s:%s", warning, property))
			}
			update.Properties = append(update.Properties, updateValue)
		}
		preview.Updates = append(preview.Updates, update)
	}
	return nil
}

func ruleUpdateTargetScopeKey(action *interfaces.RuleAction) string {
	scope := interfaces.RuleScope{
		ObjectTypeID:      strings.TrimSpace(action.UpdateTargetTypeID),
		RelationTypeID:    strings.TrimSpace(action.UpdateTargetRelationTypeID),
		RelationDirection: strings.TrimSpace(action.UpdateTargetRelationDirection),
	}
	return scope.Key()
}

// resolveRuleUpdateTargets returns the subject itself, or the related instances of the action's
// relation scope. A scope the condition references yields its match witnesses; a scope the condition
// never references is resolved in full for the matched subject, so update targets are not limited to
// relations the author happened to add to the condition.
func resolveRuleUpdateTargets(ctx context.Context, action *interfaces.RuleAction,
	subject *ruleInstanceResult, subjectObjectType *interfaces.ObjectType,
	subjectMapping map[string]string,
	conditionScopes map[string]struct{},
	witnesses map[string]map[string]*ruleRelatedInstance,
	resolver *ruleRelationResolver) ([]*ruleUpdateTarget, error) {
	targetObjectTypeID := strings.TrimSpace(action.UpdateTargetTypeID)
	relationTypeID := strings.TrimSpace(action.UpdateTargetRelationTypeID)
	direction := strings.TrimSpace(action.UpdateTargetRelationDirection)

	if relationTypeID == "" {
		if targetObjectTypeID != "" && targetObjectTypeID != subjectObjectType.OTID {
			return nil, resolver.invalid("ActionUpdateTargetSubjectMismatch",
				map[string]any{"objectTypeID": targetObjectTypeID})
		}
		return []*ruleUpdateTarget{{
			Kind:             "subject",
			ObjectTypeID:     subjectObjectType.OTID,
			InstanceID:       subject.InstanceID,
			Display:          subject.Display,
			PrimaryKeyValues: subject.PrimaryKeyValues,
			Source:           subject.Source,
			Mapping:          subjectMapping,
		}}, nil
	}

	scope := interfaces.RuleScope{
		ObjectTypeID:      targetObjectTypeID,
		RelationTypeID:    relationTypeID,
		RelationDirection: direction,
	}
	resolved, err := resolver.resolve(scope)
	if err != nil {
		return nil, err
	}
	instances := witnesses[scope.Key()]
	if _, referenced := conditionScopes[scope.Key()]; !referenced {
		instances, err = resolver.relatedInstancesForSubject(resolved, subject)
		if err != nil {
			return nil, err
		}
	}
	if len(instances) == 0 {
		return nil, nil
	}
	ids := make([]string, 0, len(instances))
	for instanceID := range instances {
		ids = append(ids, instanceID)
	}
	sort.Strings(ids)
	targets := make([]*ruleUpdateTarget, 0, len(ids))
	seen := make(map[string]struct{}, len(ids))
	for _, instanceID := range ids {
		instance := instances[instanceID]
		dedupeKey := instance.ObjectTypeID + "\x00" + instance.InstanceID
		if _, duplicate := seen[dedupeKey]; duplicate {
			continue
		}
		seen[dedupeKey] = struct{}{}
		targets = append(targets, &ruleUpdateTarget{
			Kind:              "related",
			ObjectTypeID:      instance.ObjectTypeID,
			RelationTypeID:    scope.RelationTypeID,
			RelationDirection: scope.RelationDirection,
			InstanceID:        instance.InstanceID,
			Display:           instance.Display,
			PrimaryKeyValues:  instance.PrimaryKeyValues,
			Source:            instance.Source,
			Mapping:           resolved.RelatedMapping,
		})
	}
	return targets, nil
}

func ruleActionValueSourceKind(source *interfaces.RuleActionValueSource) string {
	if source == nil {
		return ""
	}
	kind := strings.TrimSpace(source.Kind)
	if kind == "" {
		return interfaces.RULE_ACTION_VALUE_SOURCE_CONST
	}
	return kind
}

func resolveRuleTargetPropertyValue(source *interfaces.RuleActionValueSource,
	target *ruleUpdateTarget) (any, string) {
	property := strings.TrimSpace(source.Property)
	if property == "" {
		return nil, property
	}
	value, exists := lookupRuleActionSourceValue(target.Source, property, target.Mapping)
	if !exists || value == nil {
		return nil, property
	}
	return value, ""
}
