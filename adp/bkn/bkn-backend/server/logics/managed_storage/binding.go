// Copyright openbkn.ai
//
// Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

package managed_storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/http"

	"github.com/google/uuid"

	i "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/logics"
)

// Serialize competing entries for an existing network without holding a
// transaction open during external DDL. A new network has its own generation.
func claimTable(ctx context.Context, kn, branch string, target Target, t table, args []any) error {
	const insert = `INSERT INTO t_bkn_storage_item
	(f_request,f_kind,f_model,f_generation,f_kn,f_branch,f_actor,f_actor_type,f_plan,f_state)
	VALUES(?,?,?,?,?,?,?,?,?,'creating')`
	if target.Generation == Request(ctx) && target.Creating {
		_, err := logics.DB.ExecContext(ctx, insert, args...)
		return err
	}
	tx, err := logics.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var created int64
	if err = tx.QueryRowContext(ctx, "SELECT f_create_time FROM t_knowledge_network WHERE f_id=? AND f_branch=? FOR UPDATE", kn, branch).Scan(&created); err != nil {
		return err
	}
	if target.Created != created {
		return Problem(ctx, "network_conflict")
	}
	var count int
	err = tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM t_bkn_storage_item
		WHERE f_generation=? AND f_kind=? AND f_model=? AND f_state<>'retained'`, target.Generation, t.kind, t.model).Scan(&count)
	if err != nil {
		return err
	}
	if count != 0 {
		return Problem(ctx, "request_conflict")
	}
	if _, err = tx.ExecContext(ctx, insert, args...); err != nil {
		return err
	}
	return tx.Commit()
}

// Legacy and AI networks may opt into storage per unbound object on import.
// Keep the network itself unmanaged and reuse the first import's destination.
func ImportTarget(ctx context.Context, kn, branch string) (Target, error) {
	t, err := Network(ctx, kn, branch)
	if err != nil || t.Generation != "" {
		return t, err
	}
	if logics.DB == nil || logics.DB.QueryRowContext(ctx, "SELECT f_name,f_create_time FROM t_knowledge_network WHERE f_id=? AND f_branch=?", kn, branch).Scan(&t.NetworkName, &t.Created) != nil {
		return t, Problem(ctx, "storage_unavailable")
	}
	t.Generation = uuid.NewSHA1(uuid.NameSpaceOID, []byte(fmt.Sprintf("bkn-import:%s:%s:%d", kn, branch, t.Created))).String()
	var prior string
	err = logics.DB.QueryRowContext(ctx, `SELECT f_resource FROM t_bkn_storage_item
		WHERE f_generation=? AND f_resource IS NOT NULL AND f_state<>'retained' ORDER BY f_changed LIMIT 1`, t.Generation).Scan(&prior)
	if errors.Is(err, sql.ErrNoRows) {
		d, e := Default(ctx)
		t.Catalog, t.Schema = d.Catalog, d.Schema
		return t, e
	}
	if err != nil {
		return t, Problem(ctx, "storage_unavailable")
	}
	res, err := logics.VBA.GetResourceByID(ctx, prior)
	if err != nil || res == nil || res.SourceMetadata["bkn_owner_kn_id"] != kn {
		return t, Problem(ctx, "protected_binding")
	}
	t.Catalog, t.Schema = res.CatalogID, res.Schema
	return t, nil
}

// Resolve a lost binding only from a live entry for the same incarnation.
func JournalResource(ctx context.Context, generation, kind, model string) (string, error) {
	var id string
	err := logics.DB.QueryRowContext(ctx, `SELECT f_resource FROM t_bkn_storage_item
	WHERE f_generation=? AND f_kind=? AND f_model=? AND f_state IN ('pending','leased','building','ready','failed')`,
		generation, kind, model).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", Problem(ctx, "storage_unavailable")
	}
	return id, nil
}

type importKey struct{}

type ImportBinding struct {
	Version int64
	Created bool
}

func WithBinding(ctx context.Context, version int64, created bool) context.Context {
	return context.WithValue(ctx, importKey{}, ImportBinding{Version: version, Created: created})
}

func Binding(ctx context.Context) (ImportBinding, bool) {
	b, ok := ctx.Value(importKey{}).(ImportBinding)
	return b, ok
}

func QueueBinding(ctx context.Context, tx *sql.Tx, o *i.ObjectType) error {
	res, err := tx.ExecContext(ctx, `UPDATE t_bkn_storage_item SET f_state='pending'
		WHERE f_request=? AND f_kn=? AND f_branch=? AND f_kind='object' AND f_model=? AND f_resource=? AND f_state='reserved'`,
		Request(ctx), o.KNID, o.Branch, o.OTID, o.DataSource.ID)
	if err != nil {
		return Problem(ctx, "storage_unavailable")
	}
	if count, err := res.RowsAffected(); err != nil || count != 1 {
		return Problem(ctx, "request_conflict")
	}
	return nil
}

type storageInspector interface {
	InspectStorage(context.Context, string, string, string, bool) (*i.StorageCheck, int, error)
}

func Inspect(ctx context.Context, kn, owner, id string, repair bool) (*i.StorageCheck, error) {
	s, ok := logics.VBA.(storageInspector)
	if !ok {
		return nil, Problem(ctx, "storage_unavailable")
	}
	result, status, err := s.InspectStorage(ctx, id, kn, owner, repair)
	switch status {
	case http.StatusForbidden:
		return nil, Problem(ctx, "catalog_forbidden")
	case http.StatusNotFound:
		return nil, Problem(ctx, "missing_resource")
	}
	if err != nil || result == nil || status != http.StatusOK {
		return nil, Problem(ctx, "storage_unavailable")
	}
	return result, nil
}

// The resource status describes the last usable index, while this journal
// also tells the UI when a new build is queued or has stopped retrying.
func IndexState(ctx context.Context, kn, branch, kind, model, id string) (string, error) {
	var state string
	err := logics.DB.QueryRowContext(ctx, `SELECT f_state FROM t_bkn_storage_item
		WHERE f_resource=? AND f_kn=? AND f_branch=? AND f_kind=? AND f_model=?`,
		id, kn, branch, kind, model).Scan(&state)
	if errors.Is(err, sql.ErrNoRows) || missingTable(err) {
		return "", nil
	}
	if err != nil {
		return "", Problem(ctx, "storage_unavailable")
	}
	return state, nil
}

func RefreshIndex(ctx context.Context, kn, branch, kind, model, id string, rebuild bool) (bool, error) {
	a, _ := ctx.Value(i.ACCOUNT_INFO_KEY).(i.AccountInfo)
	// Coalesce repeated imports and retries while a task is already active.
	res, err := logics.DB.ExecContext(ctx, `UPDATE t_bkn_storage_item
	SET f_actor=?,f_actor_type=?,f_next=0,f_attempts=0,f_task='',f_reason='',f_state='pending'
	WHERE f_resource=? AND f_kn=? AND f_branch=? AND f_kind=? AND f_model=?
	AND (f_state='failed' OR (f_state='ready' AND ?))`, a.ID, a.Type, id, kn, branch, kind, model, rebuild)
	if err != nil {
		return false, Problem(ctx, "storage_unavailable")
	}
	if count, e := res.RowsAffected(); e != nil || count > 0 {
		return count > 0, e
	}
	state, err := IndexState(ctx, kn, branch, kind, model, id)
	if err != nil || state != "" {
		return state == "pending" || state == "building" || state == "leased", err
	}
	if !rebuild {
		return false, nil
	}
	// A verified older import may predate the journal. Register only the
	// existing binding, never submit a new DDL request for it.
	target, err := ImportTarget(ctx, kn, branch)
	if err != nil {
		return false, err
	}
	_, err = logics.DB.ExecContext(ctx, `INSERT INTO t_bkn_storage_item
		(f_request,f_kind,f_model,f_generation,f_kn,f_branch,f_actor,f_actor_type,f_plan,f_resource,f_state)
		VALUES(?,?,?,?,?,?,?,?,?,?,'pending')`, uuid.NewString(), kind, model, target.Generation,
		kn, branch, a.ID, a.Type, "verified", id)
	if err != nil {
		return false, Problem(ctx, "request_conflict")
	}
	return true, nil
}
