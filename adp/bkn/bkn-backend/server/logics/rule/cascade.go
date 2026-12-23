// Copyright openbkn.ai
// Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

package rule

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/logics"
)

// Use the complete normalized key map, not the delimiter-joined display ID.
// JSON sorts map keys and distinguishes composite keys containing delimiters.
func cascadeKey(run *interfaces.RuleRunLog, keys map[string]any) ([32]byte, error) {
	if run.ChainID == "" || len(keys) == 0 {
		return [32]byte{}, fmt.Errorf("missing cascade identity")
	}
	values := make(map[string]string, len(keys))
	for name, value := range keys {
		values[name] = fmt.Sprint(value)
	}
	raw, err := json.Marshal([]any{run.ChainID, run.KNID, run.Branch, run.RuleID, run.ObjectTypeID, values})
	return sha256.Sum256(raw), err
}

func displayTriggerKeys(keys map[string]any) string {
	raw, _ := json.Marshal(keys)
	runes := []rune(string(raw))
	return string(runes[:min(len(runes), 512)])
}

// Reserve only after a condition matches. Unmatched evaluations and unchanged
// transitions must not prevent a later change in the same chain from matching.
func (rs *ruleService) applyCascadeActions(ctx context.Context, kn, branch string, def *interfaces.RuleDefinition,
	plans []*ruleExecutionPlan, mapping map[string]string) []*interfaces.RuleActionExecution {
	plan := plans[0]
	run := logics.CurrentRuleRun(ctx)
	if rs.triggers == nil && run == nil {
		return rs.applyActions(ctx, kn, branch, plans, mapping, "")
	}
	if rs.triggers == nil {
		return reservationFailure(plans)
	}
	manual := run == nil
	if manual {
		// A manually executed rule is the first step, not an untracked write
		// that can immediately re-enter that same rule.
		id, err := uuid.NewV7()
		if err != nil {
			return reservationFailure(plans)
		}
		now := time.Now().UnixMilli()
		account := ruleAccountInfo(ctx)
		run = &interfaces.RuleRunLog{
			RuleChain: interfaces.RuleChain{ChainID: id.String(), Depth: 1},
			ID: id.String(), TriggerID: id.String(), KNID: kn, Branch: branch,
			RuleID: def.RuleID, RuleName: def.RuleName, RuleVersion: def.RuleVersion,
			TriggerSource: "manual", TriggerEvent: "manual", ObjectTypeID: plan.subject,
			AccountID: account.ID, AccountType: account.Type, CreateTime: now, UpdateTime: now,
			Status: interfaces.RULE_RUN_LOG_STATUS_RUNNING, BranchIndex: plan.instance.BranchIndex,
		}
		if created, err := rs.triggers.CreateRunLog(ctx, run); err != nil || !created {
			return reservationFailure(plans)
		}
		ctx = logics.WithRuleRun(ctx, run)
	}
	outcomes := rs.claimAndApply(ctx, kn, branch, run, plans, mapping)
	if manual {
		instance := plan.instance
		result := &interfaces.RuleExecuteResult{
			Mode: interfaces.RULE_RUN_MODE_SINGLE, RuleID: def.RuleID, RuleVersion: def.RuleVersion,
			ObjectTypeID: plan.subject, Scanned: 1, Matched: 1,
			Results: []*interfaces.RuleExecuteInstanceResult{{
				InstanceID: instance.InstanceID, InstanceDisplay: instance.Display, ObjectTypeID: plan.subject,
				BranchIndex: instance.BranchIndex, Matched: true,
			}},
		}
		switch setActionResults(result.Results[0], outcomes) {
		case interfaces.RULE_EXECUTE_STATUS_SUCCEEDED:
			result.Succeeded = 1
		case interfaces.RULE_EXECUTE_STATUS_SKIPPED:
			result.Skipped = 1
		case interfaces.RULE_EXECUTE_STATUS_ACCEPTED:
			result.Accepted = 1
		case interfaces.RULE_EXECUTE_STATUS_PARTIAL:
			result.Partial = 1
		default:
			result.Failed = 1
		}
		finishRunLog(ctx, rs.triggers, run, instance.BranchIndex, result, nil)
	}
	return outcomes
}

func (rs *ruleService) claimAndApply(ctx context.Context, kn, branch string, run *interfaces.RuleRunLog,
	plans []*ruleExecutionPlan, mapping map[string]string) []*interfaces.RuleActionExecution {
	plan := plans[0]
	key, err := cascadeKey(run, plan.instance.PrimaryKeyValues)
	var claimed bool
	if err == nil {
		claimed, err = rs.triggers.ClaimRuleAction(ctx, run.ID, key)
	}
	if err != nil {
		return reservationFailure(plans)
	}
	if !claimed {
		return rs.applyActions(ctx, kn, branch, plans, mapping, "duplicate_rule_instance")
	}
	return rs.applyActions(ctx, kn, branch, plans, mapping, "")
}

func reservationFailure(plans []*ruleExecutionPlan) []*interfaces.RuleActionExecution {
	outcomes := make([]*interfaces.RuleActionExecution, 0, len(plans))
	for _, plan := range plans {
		outcomes = append(outcomes, &interfaces.RuleActionExecution{
			Kind: plan.action.Kind, ActionTypeID: plan.action.ActionTypeID,
			Status: interfaces.RULE_EXECUTE_STATUS_FAILED, Error: "cascade_reservation_failed",
		})
	}
	return outcomes
}
