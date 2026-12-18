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
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if err := logics.EnqueueInstanceChange(ctx, ots.events, event); err != nil {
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
