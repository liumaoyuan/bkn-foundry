// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package logics

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
)

type automaticRuleKey struct{}

// WithAutomaticRule prevents an outbox execution from starting a new chain of automatic writes.
func WithAutomaticRule(ctx context.Context) context.Context {
	return context.WithValue(ctx, automaticRuleKey{}, true)
}

// IsAutomaticRule reports whether this write is already part of a rule action.
func IsAutomaticRule(ctx context.Context) bool {
	return ctx.Value(automaticRuleKey{}) == true
}

// EnqueueInstanceChange accepts the logical instance identity and optional condition inputs.
func EnqueueInstanceChange(ctx context.Context, queue interfaces.RuleTriggerAccess, event interfaces.RuleTriggerEvent) error {
	return PublishInstanceChange(ctx, queue, &event)
}

// PublishInstanceChange fills the ID for callers that need to observe this one event.
func PublishInstanceChange(ctx context.Context, queue interfaces.RuleTriggerAccess, event *interfaces.RuleTriggerEvent) error {
	if IsAutomaticRule(ctx) {
		if event.Event != interfaces.RULE_TRIGGER_EVENT_DELETE {
			return nil
		}
		event.CleanupOnly = true
	}
	if queue == nil || len(event.InstanceIdentity) == 0 {
		return errors.New("instance event queue or identity missing")
	}
	switch event.Event {
	case interfaces.RULE_TRIGGER_EVENT_CREATE, interfaces.RULE_TRIGGER_EVENT_UPDATE:
	case interfaces.RULE_TRIGGER_EVENT_DELETE:
		if len(event.Before) == 0 {
			return errors.New("missing deletion snapshot")
		}
	default:
		return errors.New("unsupported instance trigger event")
	}
	id, err := uuid.NewV7()
	if err != nil {
		return err
	}
	now := time.Now().UnixMilli()
	if event.CreateTime == 0 {
		event.CreateTime = now
	}
	event.Account, _ = ctx.Value(interfaces.ACCOUNT_INFO_KEY).(interfaces.AccountInfo)
	event.ID = id.String()
	event.Status = interfaces.RULE_TRIGGER_STATUS_PENDING
	event.NextRetryAt = now
	event.UpdateTime = now
	return queue.Enqueue(ctx, event)
}
