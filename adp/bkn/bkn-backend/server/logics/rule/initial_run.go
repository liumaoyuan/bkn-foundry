// Copyright openbkn.ai
// Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

package rule

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"

	"github.com/google/uuid"
	"github.com/openbkn-ai/bkn-foundry/comm-go/rest"

	berrors "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/errors"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
)

func matchesInitialRule(rule *interfaces.RuleDefinition, target *interfaces.RuleTriggerTarget) bool {
	return rule != nil && target != nil && rule.Status == interfaces.RULE_STATUS_ENABLED &&
		rule.RuleID == target.RuleID && rule.RuleVersion == target.Version && rule.CreateTime == target.CreateTime
}

// Capture only identities. The worker resolves live conditions and runs the first matching
// branch after the new definition and all its initial events commit together.
func (rs *ruleService) enqueueExisting(ctx context.Context, tx *sql.Tx, rule *interfaces.RuleDefinition, cache *ruleValidationCache) error {
	seen := make(map[string]bool)
	for _, branch := range rule.Branches {
		id := branch.ObjectTypeID
		if seen[id] {
			continue
		}
		seen[id] = true
		object, err := rs.loadRuleObjectType(ctx, rule.KNID, rule.Branch, id, cache)
		if err != nil {
			return err
		}
		if err = rs.enqueueExistingSubject(ctx, tx, rule, object); err != nil {
			var httpErr *rest.HTTPError
			if errors.As(err, &httpErr) {
				return httpErr
			}
			return rest.NewHTTPError(ctx, http.StatusInternalServerError,
				berrors.BknBackend_Rule_InternalError).WithErrorDetails(err.Error())
		}
	}
	return nil
}

func (rs *ruleService) enqueueExistingSubject(ctx context.Context, tx *sql.Tx, rule *interfaces.RuleDefinition, object *interfaces.ObjectType) error {
	if len(object.PrimaryKeys) == 0 {
		return rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_Rule_InvalidParameter).
			WithErrorDetails(ruleInvalidParameterDetail(ctx, "PrimaryKeyUnsupported", nil))
	}
	index, err := rs.objectTypeIndexName(ctx, object)
	if err != nil {
		return err
	}
	if index == "" {
		return rest.NewHTTPError(ctx, http.StatusNotFound, berrors.BknBackend_Rule_ObjectTypeIndexNotFound).
			WithDescription(map[string]any{"objectTypeID": object.OTID})
	}
	_, mapping := buildRuleConditionFields(object)
	fields := make([]string, 0, len(object.PrimaryKeys))
	for _, key := range object.PrimaryKeys {
		if mapping[key] == "" {
			return rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_Rule_InvalidParameter).
				WithErrorDetails(ruleInvalidParameterDetail(ctx, "PrimaryKeyInvalid", map[string]any{"key": key}))
		}
		fields = append(fields, mapping[key])
	}

	target := &interfaces.RuleTriggerTarget{RuleID: rule.RuleID, Version: rule.RuleVersion, CreateTime: rule.CreateTime}
	seen := make(map[string]struct{})
	return rs.osa.ScanFields(ctx, index, fields, func(hits []interfaces.Hit) error {
		events := make([]*interfaces.RuleTriggerEvent, 0, len(hits))
		for _, hit := range hits {
			keys, err := normalizeRulePrimaryKeyValues(ctx, object, rulePrimaryKeyValues(object, hit.Source, mapping))
			if err != nil {
				return err
			}
			key, err := json.Marshal(keys)
			if err != nil {
				return err
			}
			if _, found := seen[string(key)]; found {
				continue
			}
			seen[string(key)] = struct{}{}
			id, err := uuid.NewV7()
			if err != nil {
				return err
			}
			events = append(events, &interfaces.RuleTriggerEvent{
				RuleChain: interfaces.RuleChain{ChainID: id.String(), Depth: 1},
				ID: id.String(), KNID: rule.KNID, Branch: rule.Branch, ObjectTypeID: object.OTID,
				Event: interfaces.RULE_TRIGGER_EVENT_EXISTING, Target: target, InstanceIdentity: keys,
				Account: rule.Creator, CreateTime: rule.CreateTime, UpdateTime: rule.CreateTime,
			})
		}
		if len(events) == 0 {
			return nil
		}
		if err := rs.triggers.EnqueueBatch(ctx, tx, events); err != nil {
			return err
		}
		rule.InitialRun.Queued += len(events)
		return nil
	})
}
