// Copyright openbkn.ai
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package rule

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/openbkn-ai/bkn-foundry/comm-go/logger"
	"github.com/openbkn-ai/bkn-foundry/comm-go/otel/otellog"
	"github.com/openbkn-ai/bkn-foundry/comm-go/otel/oteltrace"
	"github.com/openbkn-ai/bkn-foundry/comm-go/rest"
	"go.opentelemetry.io/otel/codes"

	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/common"
	berrors "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/errors"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/logics"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/logics/permission"
)

// ruleTriggerExecutionTimeout bounds one claimed trigger event. A rule may call an action type or a
// function synchronously, so the budget matches the execution-factory proxy timeout.
const ruleTriggerExecutionTimeout = 5 * time.Minute

var (
	ruleTriggerOnce sync.Once
	ruleTriggerSvc  *ruleTriggerService
)

// ruleTriggerService enqueues instance writes, executes the matching rules in the outbox worker, and
// serves the run log API. One instance serves both the service and processor roles because they
// share the same dependencies and configuration.
type ruleTriggerService struct {
	appSetting *common.AppSetting
	ra         interfaces.RuleAccess
	rta        interfaces.RuleTriggerAccess
	rules      interfaces.RuleService
	ps         interfaces.PermissionService
}

// NewRuleTriggerService returns the shared instance trigger service.
func NewRuleTriggerService(appSetting *common.AppSetting) interfaces.RuleTriggerService {
	return ruleTriggerServiceInstance(appSetting)
}

// NewRuleTriggerProcessor returns the shared instance trigger processor used by the outbox worker.
func NewRuleTriggerProcessor(appSetting *common.AppSetting) interfaces.RuleTriggerProcessor {
	return ruleTriggerServiceInstance(appSetting)
}

func ruleTriggerServiceInstance(appSetting *common.AppSetting) *ruleTriggerService {
	ruleTriggerOnce.Do(func() {
		ruleTriggerSvc = &ruleTriggerService{
			appSetting: appSetting,
			ra:         logics.RA,
			rta:        logics.RTrigA,
			rules:      NewRuleService(appSetting),
			ps:         permission.NewPermissionService(appSetting),
		}
	})
	return ruleTriggerSvc
}

// EnqueueInstanceTrigger appends one outbox row. It never evaluates a rule inline, so an instance
// write succeeds even when the rule engine is unavailable.
func (ts *ruleTriggerService) EnqueueInstanceTrigger(ctx context.Context, knID string, branch string,
	objectTypeID string, event string, identity map[string]any) error {
	return logics.EnqueueInstanceChange(ctx, ts.rta, interfaces.RuleTriggerEvent{
		KNID: knID, Branch: branch, ObjectTypeID: objectTypeID, Event: event, InstanceIdentity: identity,
	})
}

// ListRuleRunLogs enforces knowledge-network view permission and returns one page of run logs.
func (ts *ruleTriggerService) ListRuleRunLogs(ctx context.Context,
	query interfaces.RuleRunLogQueryParams) ([]*interfaces.RuleRunLog, int, error) {
	_, span := oteltrace.StartNamedInternalSpan(ctx, "ListRuleRunLogs")
	defer span.End()

	if ts.rta == nil {
		return []*interfaces.RuleRunLog{}, 0, nil
	}
	if ts.ps != nil {
		if err := ts.ps.CheckPermission(ctx, interfaces.PermissionResource{
			Type: interfaces.RESOURCE_TYPE_KN,
			ID:   query.KNID,
		}, []string{interfaces.OPERATION_TYPE_VIEW_DETAIL}); err != nil {
			return nil, 0, err
		}
	}
	list, total, err := ts.rta.ListRunLogs(ctx, query)
	if err != nil {
		return nil, 0, rest.NewHTTPError(ctx, http.StatusInternalServerError,
			berrors.BknBackend_Rule_InternalError).WithErrorDetails(err.Error())
	}
	span.SetStatus(codes.Ok, "")
	return list, total, nil
}

// ProcessInstanceTrigger dispatches writes to enabled rules and initial evaluations to their
// exact target. Per-rule failures go to run logs. Only infrastructure failures cause retries.
func (ts *ruleTriggerService) ProcessInstanceTrigger(ctx context.Context,
	event *interfaces.RuleTriggerEvent) error {
	ctx, span := oteltrace.StartNamedInternalSpan(ctx, "ProcessInstanceTrigger")
	defer span.End()

	if event == nil || ts.ra == nil || ts.rta == nil || ts.rules == nil {
		return nil
	}
	// Rows queued before the cascade migration have no chain ID.
	if event.ChainID == "" {
		event.RuleChain = interfaces.RuleChain{ChainID: event.ID, Depth: 1}
	}
	ctx = context.WithValue(ctx, interfaces.ACCOUNT_INFO_KEY, event.Account)
	ctx, cancel := context.WithTimeout(ctx, ruleTriggerExecutionTimeout)
	defer cancel()

	var cleanupErr error
	if event.Event == interfaces.RULE_TRIGGER_EVENT_DELETE {
		// Mounts have no branch dimension. Never target main's links from a different branch.
		if event.Branch == interfaces.MAIN_BRANCH {
			cleanupErr = cleanupDeletedInstance(ctx, event)
		}
		if event.CleanupOnly {
			return cleanupErr
		}
	}
	var rules []*interfaces.RuleDefinition
	var err error
	if event.Event == interfaces.RULE_TRIGGER_EVENT_EXISTING {
		if event.Target == nil || event.Target.RuleID == "" {
			return fmt.Errorf("missing target for existing instance trigger")
		}
		rules, err = ts.ra.GetRulesByIDs(ctx, event.KNID, event.Branch, []string{event.Target.RuleID})
	} else {
		rules, err = ts.ra.ListRules(ctx, interfaces.RuleDefinitionsQueryParams{
			KNID:   event.KNID,
			Branch: event.Branch,
			Status: interfaces.RULE_STATUS_ENABLED,
		})
	}
	if err != nil {
		span.SetStatus(codes.Error, "List rules failed")
		return err
	}

	for _, rule := range rules {
		if event.Event == interfaces.RULE_TRIGGER_EVENT_EXISTING && !matchesInitialRule(rule, event.Target) {
			continue
		}
		branchIndex := ruleBranchIndexForObjectType(rule, event.ObjectTypeID)
		if branchIndex < 0 || isDeleteRule(rule) != (event.Event == interfaces.RULE_TRIGGER_EVENT_DELETE) {
			continue
		}
		runLog, err := ts.createRunningRunLog(ctx, event, rule, branchIndex)
		if err != nil {
			span.SetStatus(codes.Error, "Create run log failed")
			return err
		}
		if runLog == nil {
			// A retried trigger already executed this rule.
			continue
		}
		if runLog.Status == interfaces.RULE_EXECUTE_STATUS_SKIPPED {
			continue
		}
		ts.executeAndUpdateRunLog(logics.WithRuleRun(ctx, runLog), event, branchIndex, runLog)
	}
	if cleanupErr != nil {
		return cleanupErr
	}
	span.SetStatus(codes.Ok, "")
	return nil
}

// createRunningRunLog inserts one running log before execution. It returns nil when the trigger
// already logged this rule, so a retry never runs the same action twice.
func (ts *ruleTriggerService) createRunningRunLog(ctx context.Context,
	event *interfaces.RuleTriggerEvent, rule *interfaces.RuleDefinition,
	branchIndex int) (*interfaces.RuleRunLog, error) {
	id, err := uuid.NewV7()
	if err != nil {
		return nil, err
	}
	now := time.Now().UnixMilli()
	runLog := &interfaces.RuleRunLog{
		RuleChain:     event.RuleChain,
		ID:            id.String(),
		KNID:          event.KNID,
		Branch:        event.Branch,
		TriggerID:     event.ID,
		RuleID:        rule.RuleID,
		RuleName:      rule.RuleName,
		RuleVersion:   rule.RuleVersion,
		TriggerSource: interfaces.RULE_TRIGGER_SOURCE_INSTANCE_CRUD,
		TriggerEvent:  event.Event,
		ObjectTypeID:  event.ObjectTypeID,
		InstanceDisplay: displayTriggerKeys(event.InstanceIdentity),
		Status:        interfaces.RULE_RUN_LOG_STATUS_RUNNING,
		BranchIndex:   branchIndex,
		AccountID:     event.Account.ID,
		AccountType:   event.Account.Type,
		CreateTime:    now,
		UpdateTime:    now,
	}
	if event.Event == interfaces.RULE_TRIGGER_EVENT_EXISTING {
		runLog.TriggerSource = "rule_creation"
	}
	maxDepth := common.DefaultRuleTriggerMaxDepth
	if ts.appSetting != nil && ts.appSetting.ServerSetting.RuleTriggerMaxDepth > 0 {
		maxDepth = ts.appSetting.ServerSetting.RuleTriggerMaxDepth
	}
	if event.Depth > maxDepth {
		// The write already happened. Keep a terminal log, but never start another action.
		runLog.Status = interfaces.RULE_EXECUTE_STATUS_SKIPPED
		runLog.SkipReason = "depth_limit"
	}
	created, err := ts.rta.CreateRunLog(ctx, runLog)
	if err != nil {
		return nil, err
	}
	if !created {
		return nil, nil
	}
	return runLog, nil
}

// executeAndUpdateRunLog performs the real execution and writes the outcome back to the log. Log
// writes are best effort: the execution already happened, so a write failure must not retry it.
func (ts *ruleTriggerService) executeAndUpdateRunLog(ctx context.Context,
	event *interfaces.RuleTriggerEvent, branchIndex int, runLog *interfaces.RuleRunLog) {
	request := interfaces.RuleExecuteRequest{
		Trigger:            event,
		Branch:             event.Branch,
		ObjectTypeID:       event.ObjectTypeID,
		InstanceIdentities: []map[string]any{event.InstanceIdentity},
	}
	if event.Event == interfaces.RULE_TRIGGER_EVENT_DELETE {
		request.DeletedSnapshot = event.Before
	}
	result, err := ts.rules.ExecuteRule(ctx, event.KNID, runLog.RuleID, request)
	finishRunLog(ctx, ts.rta, runLog, branchIndex, result, err)
}

func finishRunLog(ctx context.Context, store interfaces.RuleTriggerAccess, runLog *interfaces.RuleRunLog,
	branchIndex int, result *interfaces.RuleExecuteResult, err error) {
	runLog.UpdateTime = time.Now().UnixMilli()
	if err != nil {
		runLog.Status = interfaces.RULE_RUN_LOG_STATUS_ERROR
		runLog.Error = ruleTriggerErrorSummary(err)
		otellog.LogError(ctx, "Instance-triggered rule execution failed", err)
	} else {
		runLog.Matched = result.Matched > 0
		runLog.Status = ruleRunLogStatus(result)
		runLog.BranchIndex = branchIndex
		if len(result.Results) > 0 {
			instance := result.Results[0]
			runLog.InstanceID = instance.InstanceID
			runLog.InstanceDisplay = instance.InstanceDisplay
			if instance.BranchIndex >= 0 {
				runLog.BranchIndex = instance.BranchIndex
			}
			if actions := instance.ActionList(); len(actions) > 0 {
				runLog.ActionKind = actions[0].Kind
				if actions[0].Status == interfaces.RULE_EXECUTE_STATUS_SKIPPED && len(actions[0].Warnings) > 0 {
					runLog.SkipReason = actions[0].Warnings[0]
				}
			}
		}
		encoded, marshalErr := json.Marshal(result)
		if marshalErr != nil {
			logger.Warnf("Failed to encode rule execute result for run log %s: %v", runLog.ID, marshalErr)
		} else {
			runLog.Result = encoded
		}
	}
	// The execution already happened; persist its outcome even when the worker is stopping.
	persistCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	if updateErr := store.UpdateRunLog(persistCtx, runLog); updateErr != nil {
		otellog.LogError(ctx, "Failed to update rule run log", updateErr)
	}
}

// ruleBranchIndexForObjectType returns the first branch whose subject is the object type, or -1.
func ruleBranchIndexForObjectType(rule *interfaces.RuleDefinition, objectTypeID string) int {
	if rule == nil {
		return -1
	}
	for index, branch := range rule.Branches {
		if branch != nil && strings.TrimSpace(branch.ObjectTypeID) == objectTypeID {
			return index
		}
	}
	return -1
}

// ruleRunLogStatus maps execution counters to one log status. One instance matches at most one
// branch, so the matched count is 0 or 1 and the dominant outcome is unambiguous.
func ruleRunLogStatus(result *interfaces.RuleExecuteResult) string {
	if result == nil || result.Matched == 0 {
		return interfaces.RULE_RUN_LOG_STATUS_UNMATCHED
	}
	switch {
	case result.Succeeded == result.Matched:
		return interfaces.RULE_EXECUTE_STATUS_SUCCEEDED
	case result.Failed == result.Matched:
		return interfaces.RULE_EXECUTE_STATUS_FAILED
	case result.Skipped == result.Matched:
		return interfaces.RULE_EXECUTE_STATUS_SKIPPED
	case result.Accepted == result.Matched:
		return interfaces.RULE_EXECUTE_STATUS_ACCEPTED
	default:
		return interfaces.RULE_EXECUTE_STATUS_PARTIAL
	}
}

func ruleTriggerErrorSummary(err error) string {
	if err == nil {
		return ""
	}
	const maxCharacters = 1024
	characters := []rune(err.Error())
	if len(characters) <= maxCharacters {
		return string(characters)
	}
	return string(characters[:maxCharacters])
}
