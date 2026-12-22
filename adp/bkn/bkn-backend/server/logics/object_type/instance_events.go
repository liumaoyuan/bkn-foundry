// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package object_type

import (
	"context"
	"time"

	"github.com/openbkn-ai/bkn-foundry/comm-go/logger"

	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/logics"
)

// The backing write has committed. Never tell the caller to replay a successful mutation.
func (ots *objectTypeService) publishInstance(ctx context.Context, event interfaces.RuleTriggerEvent) string {
	return ots.publishEvent(ctx, &event)
}

func (ots *objectTypeService) publishEvent(ctx context.Context, event *interfaces.RuleTriggerEvent) string {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if err := logics.PublishInstanceChange(ctx, ots.events, event); err != nil {
		logger.Warnf("Instance %s succeeded but event enqueue failed for %s/%s: %v", event.Event, event.KNID, event.ObjectTypeID, err)
		return "instance_event_not_queued"
	}
	return ""
}

func normalizedIdentity(capability *InstanceCapability, identity map[string]any) map[string]any {
	result := make(map[string]any, len(capability.IdentityFields))
	for i, key := range capability.IdentityFields {
		result[key] = identity[capability.IdentitySourceFields[i]]
	}
	return result
}

// Capture only properties referenced by opt-in branches. Unrelated edits
// still enqueue a normal event for other rules without copying the whole row.
func (ots *objectTypeService) transitionFields(ctx context.Context, kn, branch, ot string,
	patch map[string]any, properties map[string]*interfaces.DataProperty) (map[string]string, error) {
	if ots.rules == nil || ots.events == nil || logics.IsAutomaticRule(ctx) {
		return nil, nil
	}
	rules, err := ots.rules.ListRules(ctx, interfaces.RuleDefinitionsQueryParams{
		KNID: kn, Branch: branch, Status: interfaces.RULE_STATUS_ENABLED, TransitionOnly: true,
	})
	if err != nil {
		return nil, err
	}
	fields := map[string]string{}
	for _, rule := range rules {
		for _, b := range rule.Branches {
			if b == nil || !b.OnlyOnEnter || b.ObjectTypeID != ot {
				continue
			}
			collectTransitionFields(b.Condition, properties, fields)
		}
	}
	for name := range patch {
		if _, ok := fields[name]; ok {
			return fields, nil
		}
	}
	return nil, nil
}

func collectTransitionFields(c *interfaces.RuleCondition, properties map[string]*interfaces.DataProperty, fields map[string]string) {
	if c == nil {
		return
	}
	if p := properties[c.Field]; p != nil {
		fields[c.Field] = instancePropertySourceField(p, c.Field)
	}
	for _, child := range c.SubConds {
		collectTransitionFields(child, properties, fields)
	}
}
