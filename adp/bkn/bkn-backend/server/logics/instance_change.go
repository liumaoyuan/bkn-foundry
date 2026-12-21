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

// EnqueueInstanceChange accepts the logical instance identity and, for deletes, a snapshot.
func EnqueueInstanceChange(ctx context.Context, queue interfaces.RuleTriggerAccess, event interfaces.RuleTriggerEvent) error {
	if ctx.Value(automaticRuleKey{}) == true {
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
	return queue.Enqueue(ctx, &event)
}
