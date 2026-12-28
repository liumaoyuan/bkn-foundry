// Copyright openbkn.ai
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package rule

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"sync"

	sq "github.com/Masterminds/squirrel"
	"github.com/go-sql-driver/mysql"
	libdb "github.com/openbkn-ai/bkn-foundry/comm-go/db"
	"github.com/openbkn-ai/bkn-foundry/comm-go/otel/oteltrace"
	"go.opentelemetry.io/otel/codes"

	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/common"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
)

const (
	RULE_TRIGGER_OUTBOX_TABLE_NAME = "t_rule_trigger_outbox"
	RULE_RUN_LOG_TABLE_NAME        = "t_rule_run_log"
)

var (
	ruleTriggerAccessOnce sync.Once
	rtaAccess             interfaces.RuleTriggerAccess
)

type ruleTriggerAccess struct {
	appSetting *common.AppSetting
	db         *sql.DB
}

// NewRuleTriggerAccess creates the durable store for instance trigger events and rule run logs.
func NewRuleTriggerAccess(appSetting *common.AppSetting) interfaces.RuleTriggerAccess {
	ruleTriggerAccessOnce.Do(func() {
		rtaAccess = &ruleTriggerAccess{
			appSetting: appSetting,
			db:         libdb.NewDB(&appSetting.DBSetting),
		}
	})
	return rtaAccess
}

var ruleTriggerEventColumns = []string{
	"f_chain_id", "f_parent_run_id", "f_depth",
	"f_id", "f_kn_id", "f_branch", "f_object_type_id", "f_event", "f_instance_identity",
	"f_account_id", "f_account_type", "f_status", "f_attempt_count", "f_next_retry_at",
	"f_lease_owner", "f_lease_until", "f_last_error", "f_create_time", "f_update_time",
}

var ruleRunLogColumns = []string{
	"f_chain_id", "f_parent_run_id", "f_depth", "f_skip_reason",
	"f_id", "f_kn_id", "f_branch", "f_trigger_id", "f_rule_id", "f_rule_name", "f_rule_version",
	"f_trigger_source", "f_trigger_event", "f_object_type_id", "f_instance_id", "f_instance_display",
	"f_status", "f_matched", "f_branch_index", "f_action_kind", "f_error", "f_result",
	"f_account_id", "f_account_type", "f_create_time", "f_update_time",
}

func (a *ruleTriggerAccess) Enqueue(ctx context.Context, event *interfaces.RuleTriggerEvent) error {
	return a.EnqueueBatch(ctx, nil, []*interfaces.RuleTriggerEvent{event})
}

func (a *ruleTriggerAccess) EnqueueBatch(ctx context.Context, tx *sql.Tx, events []*interfaces.RuleTriggerEvent) error {
	_, span := oteltrace.StartNamedClientSpan(ctx, "EnqueueRuleTrigger")
	defer span.End()

	builder := sq.Insert(RULE_TRIGGER_OUTBOX_TABLE_NAME).Columns(ruleTriggerEventColumns...)
	for _, event := range events {
		identity, err := encodeInstancePayload(event)
		if err != nil {
			span.SetStatus(codes.Error, "Encode instance identity failed")
			return err
		}
		builder = builder.Values(event.ChainID, event.ParentRunID, event.Depth,
			event.ID, event.KNID, event.Branch, event.ObjectTypeID, event.Event, string(identity),
			event.Account.ID, event.Account.Type, interfaces.RULE_TRIGGER_STATUS_PENDING, 0,
			event.CreateTime, "", int64(0), "", event.CreateTime, event.UpdateTime)
	}
	sqlStr, vals, err := builder.ToSql()
	if err != nil {
		span.SetStatus(codes.Error, "Build sql failed")
		return err
	}
	exec := a.db.ExecContext
	if tx != nil {
		exec = tx.ExecContext
	}
	if _, err = exec(ctx, sqlStr, vals...); err != nil {
		span.SetStatus(codes.Error, "Insert data failed")
		return err
	}
	span.SetStatus(codes.Ok, "")
	return nil
}

// Claim leases due events in one transaction. FOR UPDATE SKIP LOCKED lets several replicas
// claim different rows without scanning past a locked one.
func (a *ruleTriggerAccess) Claim(ctx context.Context, owner string, now int64,
	leaseUntil int64, limit int) ([]*interfaces.RuleTriggerEvent, error) {
	_, span := oteltrace.StartNamedClientSpan(ctx, "ClaimRuleTriggers")
	defer span.End()

	if limit <= 0 {
		return []*interfaces.RuleTriggerEvent{}, nil
	}
	tx, err := a.db.BeginTx(ctx, nil)
	if err != nil {
		span.SetStatus(codes.Error, "Begin transaction failed")
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

	const claimSQL = `SELECT f_chain_id, f_parent_run_id, f_depth, f_id, f_kn_id, f_branch, f_object_type_id, f_event, f_instance_identity,
       f_account_id, f_account_type, f_attempt_count, f_create_time
FROM t_rule_trigger_outbox
WHERE (f_status = 'pending' AND f_next_retry_at <= ? AND f_lease_until <= ?)
   OR (f_status = 'processing' AND f_lease_until <= ?)
ORDER BY f_create_time, f_id
LIMIT ? FOR UPDATE SKIP LOCKED`
	rows, err := tx.QueryContext(ctx, claimSQL, now, now, now, limit)
	if err != nil {
		span.SetStatus(codes.Error, "Query data failed")
		return nil, err
	}
	events := make([]*interfaces.RuleTriggerEvent, 0, limit)
	for rows.Next() {
		event := &interfaces.RuleTriggerEvent{Status: interfaces.RULE_TRIGGER_STATUS_PROCESSING}
		var identity []byte
		if err = rows.Scan(&event.ChainID, &event.ParentRunID, &event.Depth, &event.ID, &event.KNID, &event.Branch, &event.ObjectTypeID, &event.Event,
			&identity, &event.Account.ID, &event.Account.Type, &event.AttemptCount,
			&event.CreateTime); err != nil {
			_ = rows.Close()
			span.SetStatus(codes.Error, "Scan data failed")
			return nil, err
		}
		if len(identity) > 0 {
			if err = decodeInstancePayload(identity, event); err != nil {
				_ = rows.Close()
				span.SetStatus(codes.Error, "Decode instance identity failed")
				return nil, err
			}
		}
		event.LeaseUntil = leaseUntil
		event.UpdateTime = now
		events = append(events, event)
	}
	if err = rows.Err(); err != nil {
		_ = rows.Close()
		span.SetStatus(codes.Error, "Iterate data failed")
		return nil, err
	}
	if err = rows.Close(); err != nil {
		span.SetStatus(codes.Error, "Close rows failed")
		return nil, err
	}

	for _, event := range events {
		sqlStr, vals, buildErr := sq.Update(RULE_TRIGGER_OUTBOX_TABLE_NAME).
			SetMap(map[string]any{
				"f_status":        interfaces.RULE_TRIGGER_STATUS_PROCESSING,
				"f_attempt_count": sq.Expr("f_attempt_count + 1"),
				"f_lease_owner":   owner,
				"f_lease_until":   leaseUntil,
				"f_update_time":   now,
			}).
			Where(sq.Eq{"f_id": event.ID}).
			ToSql()
		if buildErr != nil {
			span.SetStatus(codes.Error, "Build sql failed")
			return nil, buildErr
		}
		if _, err = tx.ExecContext(ctx, sqlStr, vals...); err != nil {
			span.SetStatus(codes.Error, "Update data failed")
			return nil, err
		}
		event.AttemptCount++
	}
	if err = tx.Commit(); err != nil {
		span.SetStatus(codes.Error, "Commit transaction failed")
		return nil, err
	}
	span.SetStatus(codes.Ok, "")
	return events, nil
}

// Terminal events retain the original update identity, never the transient
// condition values. A pending retry must keep its complete payload.
func discardUpdateSnapshot(builder sq.UpdateBuilder, event *interfaces.RuleTriggerEvent) (sq.UpdateBuilder, error) {
	if event.Event != interfaces.RULE_TRIGGER_EVENT_UPDATE || len(event.Changes) == 0 {
		return builder, nil
	}
	keys, err := json.Marshal(event.InstanceIdentity)
	if err != nil {
		return builder, err
	}
	return builder.Set("f_instance_identity", string(keys)), nil
}

func (a *ruleTriggerAccess) Complete(ctx context.Context, event *interfaces.RuleTriggerEvent) error {
	_, span := oteltrace.StartNamedClientSpan(ctx, "CompleteRuleTrigger")
	defer span.End()

	builder, err := discardUpdateSnapshot(sq.Update(RULE_TRIGGER_OUTBOX_TABLE_NAME), event)
	if err != nil {
		return err
	}
	if event.Event == interfaces.RULE_TRIGGER_EVENT_DELETE {
		builder = builder.Set("f_instance_identity", nil)
	}
	sqlStr, vals, err := builder.SetMap(map[string]any{
		"f_status":      interfaces.RULE_TRIGGER_STATUS_SUCCEEDED,
		"f_lease_owner": "",
		"f_lease_until": int64(0),
		"f_last_error":  "",
	}).
		Where(sq.Eq{"f_id": event.ID, "f_status": interfaces.RULE_TRIGGER_STATUS_PROCESSING}).
		ToSql()
	if err != nil {
		span.SetStatus(codes.Error, "Build sql failed")
		return err
	}
	if _, err = a.db.ExecContext(ctx, sqlStr, vals...); err != nil {
		span.SetStatus(codes.Error, "Update data failed")
		return err
	}
	span.SetStatus(codes.Ok, "")
	return nil
}

func (a *ruleTriggerAccess) Fail(ctx context.Context, event *interfaces.RuleTriggerEvent, status string, nextRetryAt int64,
	message string) error {
	_, span := oteltrace.StartNamedClientSpan(ctx, "FailRuleTrigger")
	defer span.End()

	if status != interfaces.RULE_TRIGGER_STATUS_PENDING && status != interfaces.RULE_TRIGGER_STATUS_FAILED {
		return errors.New("invalid rule trigger failure status")
	}
	builder := sq.Update(RULE_TRIGGER_OUTBOX_TABLE_NAME)
	if status == interfaces.RULE_TRIGGER_STATUS_FAILED {
		var err error
		builder, err = discardUpdateSnapshot(builder, event)
		if err != nil {
			return err
		}
	}
	sqlStr, vals, err := builder.SetMap(map[string]any{
		"f_status":        status,
		"f_next_retry_at": nextRetryAt,
		"f_lease_owner":   "",
		"f_lease_until":   int64(0),
		"f_last_error":    message,
	}).
		Where(sq.Eq{"f_id": event.ID, "f_status": interfaces.RULE_TRIGGER_STATUS_PROCESSING}).
		ToSql()
	if err != nil {
		span.SetStatus(codes.Error, "Build sql failed")
		return err
	}
	if _, err = a.db.ExecContext(ctx, sqlStr, vals...); err != nil {
		span.SetStatus(codes.Error, "Update data failed")
		return err
	}
	span.SetStatus(codes.Ok, "")
	return nil
}

// CreateRunLog inserts with IGNORE so a retried trigger never logs or executes the same rule twice.
func (a *ruleTriggerAccess) CreateRunLog(ctx context.Context, log *interfaces.RuleRunLog) (bool, error) {
	_, span := oteltrace.StartNamedClientSpan(ctx, "CreateRuleRunLog")
	defer span.End()

	sqlStr, vals, err := sq.Insert(RULE_RUN_LOG_TABLE_NAME).
		Options("IGNORE").
		Columns(ruleRunLogColumns...).
		Values(log.ChainID, log.ParentRunID, log.Depth, log.SkipReason,
			log.ID, log.KNID, log.Branch, log.TriggerID, log.RuleID, log.RuleName, log.RuleVersion,
			log.TriggerSource, log.TriggerEvent, log.ObjectTypeID, log.InstanceID, log.InstanceDisplay,
			log.Status, log.Matched, log.BranchIndex, log.ActionKind, log.Error, []byte(log.Result),
			log.AccountID, log.AccountType, log.CreateTime, log.UpdateTime).
		ToSql()
	if err != nil {
		span.SetStatus(codes.Error, "Build sql failed")
		return false, err
	}
	result, err := a.db.ExecContext(ctx, sqlStr, vals...)
	if err != nil {
		span.SetStatus(codes.Error, "Insert data failed")
		return false, err
	}
	rowsAffected, err := result.RowsAffected()
	if err != nil {
		span.SetStatus(codes.Error, "Get RowsAffected failed")
		return false, err
	}
	span.SetStatus(codes.Ok, "")
	return rowsAffected > 0, nil
}

// The unique index arbitrates concurrent branches before either can write.
// NULL remains available for unmatched, transition-skipped and duplicate runs.
func (a *ruleTriggerAccess) ClaimRuleAction(ctx context.Context, runID string, key [32]byte) (bool, error) {
	res, err := a.db.ExecContext(ctx, `UPDATE t_rule_run_log SET f_action_key = ?
WHERE f_id = ? AND f_action_key IS NULL AND f_status = 'running'`, key[:], runID)
	if err != nil {
		var duplicate *mysql.MySQLError
		if errors.As(err, &duplicate) && duplicate.Number == 1062 {
			return false, nil
		}
		return false, err
	}
	n, err := res.RowsAffected()
	return n == 1, err
}

func (a *ruleTriggerAccess) UpdateRunLog(ctx context.Context, log *interfaces.RuleRunLog) error {
	_, span := oteltrace.StartNamedClientSpan(ctx, "UpdateRuleRunLog")
	defer span.End()

	sqlStr, vals, err := sq.Update(RULE_RUN_LOG_TABLE_NAME).
		SetMap(map[string]any{
			"f_status":           log.Status,
			"f_skip_reason":      log.SkipReason,
			"f_matched":          log.Matched,
			"f_branch_index":     log.BranchIndex,
			"f_action_kind":      log.ActionKind,
			"f_error":            log.Error,
			"f_result":           []byte(log.Result),
			"f_instance_id":      log.InstanceID,
			"f_instance_display": log.InstanceDisplay,
			"f_update_time":      log.UpdateTime,
		}).
		Where(sq.Eq{"f_id": log.ID}).
		ToSql()
	if err != nil {
		span.SetStatus(codes.Error, "Build sql failed")
		return err
	}
	if _, err = a.db.ExecContext(ctx, sqlStr, vals...); err != nil {
		span.SetStatus(codes.Error, "Update data failed")
		return err
	}
	span.SetStatus(codes.Ok, "")
	return nil
}

func (a *ruleTriggerAccess) ListRunLogs(ctx context.Context,
	query interfaces.RuleRunLogQueryParams) ([]*interfaces.RuleRunLog, int, error) {
	_, span := oteltrace.StartNamedClientSpan(ctx, "ListRuleRunLogs")
	defer span.End()

	builder := processRuleRunLogQueryCondition(query,
		sq.Select(ruleRunLogColumns...).From(RULE_RUN_LOG_TABLE_NAME))
	total, err := a.countRunLogs(ctx, query)
	if err != nil {
		span.SetStatus(codes.Error, "Query data failed")
		return nil, 0, err
	}
	if total == 0 {
		span.SetStatus(codes.Ok, "")
		return []*interfaces.RuleRunLog{}, 0, nil
	}

	direction := query.Direction
	if direction == "" {
		direction = interfaces.DESC_DIRECTION
	}
	column := query.Sort
	if column == "" {
		column = interfaces.RuleRunLogSort["create_time"]
	}
	orderBy, err := common.SafeOrderBy(column, direction)
	if err != nil {
		span.SetStatus(codes.Error, "Build order by failed")
		return nil, 0, err
	}
	if query.ChainID != "" {
		builder = builder.OrderBy("f_depth ASC")
	}
	builder = builder.OrderBy(orderBy, "f_id ASC")
	if query.Limit > 0 {
		builder = builder.Limit(uint64(query.Limit))
		if query.Offset > 0 {
			builder = builder.Offset(uint64(query.Offset))
		}
	}

	sqlStr, vals, err := builder.ToSql()
	if err != nil {
		span.SetStatus(codes.Error, "Build sql failed")
		return nil, 0, err
	}
	rows, err := a.db.QueryContext(ctx, sqlStr, vals...)
	if err != nil {
		span.SetStatus(codes.Error, "Query data failed")
		return nil, 0, err
	}
	defer func() { _ = rows.Close() }()

	logs := []*interfaces.RuleRunLog{}
	for rows.Next() {
		log, scanErr := scanRuleRunLog(rows)
		if scanErr != nil {
			span.SetStatus(codes.Error, "Scan data failed")
			return nil, 0, scanErr
		}
		logs = append(logs, log)
	}
	if err = rows.Err(); err != nil {
		span.SetStatus(codes.Error, "Iterate data failed")
		return nil, 0, err
	}
	span.SetStatus(codes.Ok, "")
	return logs, total, nil
}

func (a *ruleTriggerAccess) countRunLogs(ctx context.Context, query interfaces.RuleRunLogQueryParams) (int, error) {
	builder := processRuleRunLogQueryCondition(query,
		sq.Select("COUNT(f_id)").From(RULE_RUN_LOG_TABLE_NAME))
	sqlStr, vals, err := builder.ToSql()
	if err != nil {
		return 0, err
	}
	var total int
	if err = a.db.QueryRowContext(ctx, sqlStr, vals...).Scan(&total); err != nil {
		return 0, err
	}
	return total, nil
}

func processRuleRunLogQueryCondition(query interfaces.RuleRunLogQueryParams,
	builder sq.SelectBuilder) sq.SelectBuilder {
	if query.KNID != "" {
		builder = builder.Where(sq.Eq{"f_kn_id": query.KNID})
	}
	if query.Branch != "" {
		builder = builder.Where(sq.Eq{"f_branch": query.Branch})
	} else {
		builder = builder.Where(sq.Eq{"f_branch": interfaces.MAIN_BRANCH})
	}
	if query.RuleID != "" {
		builder = builder.Where(sq.Eq{"f_rule_id": query.RuleID})
	}
	if query.ObjectTypeID != "" {
		builder = builder.Where(sq.Eq{"f_object_type_id": query.ObjectTypeID})
	}
	if query.ChainID != "" {
		builder = builder.Where(sq.Eq{"f_chain_id": query.ChainID})
	}
	if query.TriggerID != "" {
		builder = builder.Where(sq.Eq{"f_trigger_id": query.TriggerID})
	}
	if query.TriggerEvent != "" {
		builder = builder.Where(sq.Eq{"f_trigger_event": query.TriggerEvent})
	}
	if query.Status != "" {
		builder = builder.Where(sq.Eq{"f_status": query.Status})
	}
	return builder
}

func scanRuleRunLog(row rowScanner) (*interfaces.RuleRunLog, error) {
	log := &interfaces.RuleRunLog{}
	var result []byte
	if err := row.Scan(
		&log.ChainID, &log.ParentRunID, &log.Depth, &log.SkipReason,
		&log.ID, &log.KNID, &log.Branch, &log.TriggerID, &log.RuleID, &log.RuleName,
		&log.RuleVersion, &log.TriggerSource, &log.TriggerEvent, &log.ObjectTypeID,
		&log.InstanceID, &log.InstanceDisplay, &log.Status, &log.Matched, &log.BranchIndex,
		&log.ActionKind, &log.Error, &result, &log.AccountID, &log.AccountType,
		&log.CreateTime, &log.UpdateTime,
	); err != nil {
		return nil, err
	}
	if len(result) > 0 {
		log.Result = json.RawMessage(result)
	}
	return log, nil
}

func (a *ruleTriggerAccess) TriggerStatus(ctx context.Context, id string) (string, error) {
	var status string
	// A child is enqueued before its parent completes, so no open leaf can be missed.
	err := a.db.QueryRowContext(ctx, `SELECT CASE
WHEN COUNT(*) = 0 THEN 'unknown'
WHEN SUM(f_status IN ('pending','processing')) > 0 THEN 'pending'
WHEN SUM(f_status = 'failed') > 0 THEN 'failed'
ELSE 'succeeded' END FROM t_rule_trigger_outbox WHERE f_chain_id = ? OR f_id = ?`, id, id).Scan(&status)
	return status, err
}

// Create and legacy update payloads are bare primary keys. A snapshot has
// nested keys, which cannot collide with a scalar primary key of the same name.
type instanceSnapshot struct {
	Target      *interfaces.RuleTriggerTarget `json:"target,omitempty"`
	CleanupOnly bool                          `json:"cleanup_only,omitempty"`
	Keys        map[string]any                `json:"primary_key_values"`
	Before      map[string]any                `json:"before,omitempty"`
	Changes     map[string]any                `json:"changes,omitempty"`
}

func encodeInstancePayload(e *interfaces.RuleTriggerEvent) ([]byte, error) {
	if e.Event == interfaces.RULE_TRIGGER_EVENT_EXISTING {
		return json.Marshal(instanceSnapshot{Keys: e.InstanceIdentity, Target: e.Target})
	}
	if e.Event == interfaces.RULE_TRIGGER_EVENT_DELETE || (e.Event == interfaces.RULE_TRIGGER_EVENT_UPDATE && len(e.Changes) > 0) {
		return json.Marshal(instanceSnapshot{
			Keys: e.InstanceIdentity, Before: e.Before, Changes: e.Changes, CleanupOnly: e.CleanupOnly,
		})
	}
	return json.Marshal(e.InstanceIdentity)
}

func decodeInstancePayload(data []byte, e *interfaces.RuleTriggerEvent) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	if e.Event != interfaces.RULE_TRIGGER_EVENT_DELETE && e.Event != interfaces.RULE_TRIGGER_EVENT_EXISTING {
		if err := decoder.Decode(&e.InstanceIdentity); err != nil {
			return err
		}
		keys, ok := e.InstanceIdentity["primary_key_values"].(map[string]any)
		if e.Event == interfaces.RULE_TRIGGER_EVENT_UPDATE && ok {
			e.Before, _ = e.InstanceIdentity["before"].(map[string]any)
			e.Changes, _ = e.InstanceIdentity["changes"].(map[string]any)
			e.InstanceIdentity = keys
		}
		return nil
	}
	var payload instanceSnapshot
	if err := decoder.Decode(&payload); err != nil {
		return err
	}
	e.InstanceIdentity, e.Before, e.CleanupOnly = payload.Keys, payload.Before, payload.CleanupOnly
	if e.Event == interfaces.RULE_TRIGGER_EVENT_EXISTING {
		e.Target = payload.Target
	}
	return nil
}
