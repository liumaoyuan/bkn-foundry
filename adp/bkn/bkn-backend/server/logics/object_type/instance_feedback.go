// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package object_type

import (
	"context"
	"encoding/json"
	"sort"
	"time"

	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
)

// The write has committed. A timeout, permission failure or unavailable read
// must never turn it into a retryable write error.
func (ots *objectTypeService) observeInstanceUpdate(ctx context.Context, event *interfaces.RuleTriggerEvent,
	result *interfaces.ObjectInstancePropertyUpdateResult, capability *InstanceCapability,
	query *interfaces.ResourceDataQueryParams, fields map[string]string, properties map[string]*interfaces.DataProperty) {
	feedback := &interfaces.InstanceRuleFeedback{Status: "no_change"}
	result.RuleFeedback = feedback
	if result.EventWarning == "instance_event_not_queued" {
		feedback.Status = "not_queued"
		return
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	if event.ID != "" {
		feedback.TriggerID = event.ID
		feedback.Status = ots.waitForTrigger(ctx, event.ID)
		if feedback.Status != "completed" && feedback.Status != "failed" {
			return
		}
		ots.summarizeRuns(ctx, event, result)
	}

	response, err := ots.vbs.QueryResourceData(ctx, capability.DataSource.ID, query)
	if err != nil || response == nil || len(response.Entries) != 1 {
		return
	}
	row := response.Entries[0]
	for i, key := range capability.IdentityFields {
		v, ok := row[capability.IdentitySourceFields[i]]
		if !ok || !instanceValuesEqual(capability.FieldTypes[key], v, event.InstanceIdentity[key]) {
			return
		}
	}
	final := make(map[string]any, len(fields))
	var differing []string
	for name, field := range fields {
		v, ok := row[field]
		if !ok {
			return
		}
		final[name] = v
		if !instanceValuesEqual(instancePropertyType(properties[name]), v, result.UpdatedProperties[name]) {
			differing = append(differing, name)
		}
	}
	sort.Strings(differing)
	feedback.FinalProperties = final
	feedback.DifferingFields = differing
}

func (ots *objectTypeService) waitForTrigger(ctx context.Context, id string) string {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	ticker := time.NewTicker(150 * time.Millisecond)
	defer ticker.Stop()
	for {
		status, err := ots.events.TriggerStatus(ctx, id)
		if ctx.Err() != nil {
			return "pending"
		}
		if err != nil {
			return "unknown"
		}
		switch status {
		case interfaces.RULE_TRIGGER_STATUS_SUCCEEDED:
			return "completed"
		case interfaces.RULE_TRIGGER_STATUS_FAILED:
			return "failed"
		case interfaces.RULE_TRIGGER_STATUS_PROCESSING, interfaces.RULE_TRIGGER_STATUS_PENDING:
		default:
			return "unknown"
		}
		select {
		case <-ctx.Done():
			return "pending"
		case <-ticker.C:
		}
	}
}

// Use the same network permission as the run log endpoint. Never expose
// other instances, raw execution logs or field values from unrelated writes.
func (ots *objectTypeService) summarizeRuns(ctx context.Context, event *interfaces.RuleTriggerEvent,
	result *interfaces.ObjectInstancePropertyUpdateResult) {
	feedback := result.RuleFeedback
	feedback.RunsUnavailable = true
	if ots.ps == nil || ots.ps.CheckPermission(ctx, interfaces.PermissionResource{
		Type: interfaces.RESOURCE_TYPE_KN, ID: event.KNID,
	}, []string{interfaces.OPERATION_TYPE_VIEW_DETAIL}) != nil {
		return
	}
	logs, _, err := ots.events.ListRunLogs(ctx, interfaces.RuleRunLogQueryParams{
		KNID: event.KNID, Branch: event.Branch, ObjectTypeID: event.ObjectTypeID, TriggerID: event.ID,
	})
	if err != nil {
		return
	}
	feedback.RunsUnavailable = false
	for _, run := range logs {
		feedback.Runs = append(feedback.Runs, summarizeUpdateRun(run, event.ObjectTypeID, result.UpdatedProperties))
	}
}

// A trigger addresses one subject, so at most one branch can supply updates.
func summarizeUpdateRun(run *interfaces.RuleRunLog, ot string, requested map[string]any) interfaces.InstanceRuleOutcome {
	outcome := interfaces.InstanceRuleOutcome{
		RuleID: run.RuleID, RuleName: run.RuleName, Status: run.Status, Matched: run.Matched,
	}
	var execution interfaces.RuleExecuteResult
	if !run.Matched || json.Unmarshal(run.Result, &execution) != nil || len(execution.Results) != 1 {
		return outcome
	}
	instance := execution.Results[0]
	seen := map[string]bool{}
	for _, action := range instance.ActionList() {
		if action == nil {
			continue
		}
		if run.Status == interfaces.RULE_EXECUTE_STATUS_SKIPPED {
			for _, warning := range action.Warnings {
				if warning == "no_condition_transition" || warning == "duplicate_rule_instance" {
					outcome.SkipReason = warning
				}
			}
		}
		for _, change := range action.Updates {
			if change == nil || change.RuleActionPreviewUpdate == nil || change.TargetKind != "subject" ||
				change.ObjectTypeID != ot || change.Status != interfaces.RULE_EXECUTE_STATUS_SUCCEEDED {
				continue
			}
			for _, field := range change.Properties {
				if field == nil {
					continue
				}
				if _, ok := requested[field.Property]; ok && !seen[field.Property] {
					seen[field.Property] = true
					outcome.UpdatedFields = append(outcome.UpdatedFields, field.Property)
				}
			}
		}
	}
	return outcome
}
