// Copyright openbkn.ai
//
// Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

package managed_storage

import (
	"context"
	"database/sql"
	"time"

	i "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/logics"
)

type Progress struct {
	Managed bool     `json:"managed"`
	Total   int      `json:"total"`
	Ready   int      `json:"ready"`
	Failed  int      `json:"failed"`
	Reasons []string `json:"reasons,omitempty"`
}

func Status(ctx context.Context, t Target) (Progress, error) {
	p := Progress{Managed: t.Generation != ""}
	if !p.Managed {
		return p, nil
	}
	err := logics.DB.QueryRowContext(ctx, `SELECT COUNT(*),COALESCE(SUM(f_state='ready'),0),COALESCE(SUM(f_state='failed'),0)
	FROM t_bkn_storage_item WHERE f_generation=? AND f_state NOT IN ('reserved','creating','retained')`, t.Generation).Scan(&p.Total, &p.Ready, &p.Failed)
	if err != nil {
		return p, Problem(ctx, "storage_unavailable")
	}
	if p.Failed > 0 {
		rows, err := logics.DB.QueryContext(ctx, "SELECT DISTINCT f_reason FROM t_bkn_storage_item WHERE f_generation=? AND f_state='failed' AND f_reason<>''", t.Generation)
		if err != nil {
			return p, Problem(ctx, "storage_unavailable")
		}
		defer rows.Close()
		for rows.Next() {
			var reason string
			if rows.Scan(&reason) != nil {
				return p, Problem(ctx, "storage_unavailable")
			}
			p.Reasons = append(p.Reasons, reason)
		}
		if rows.Err() != nil {
			return p, Problem(ctx, "storage_unavailable")
		}
	}
	return p, nil
}

func Retry(ctx context.Context, t Target) error {
	a, _ := ctx.Value(i.ACCOUNT_INFO_KEY).(i.AccountInfo)
	_, err := logics.DB.ExecContext(ctx, `UPDATE t_bkn_storage_item SET f_actor=?,f_actor_type=?,f_next=0,f_attempts=0,f_state='pending',f_reason='',f_task=''
	WHERE f_generation=? AND f_state='failed'`, a.ID, a.Type, t.Generation)
	if err != nil {
		return Problem(ctx, "storage_unavailable")
	}
	return nil
}

type job struct {
	request, kind, model, resource, task, kn, branch, state string
	reason                                                  string
	actor                                                   i.AccountInfo
	attempts                                                int
	next                                                    int64
}

// The lease and completion compare-and-swap also protect against a schema
// change requeuing the same resource while its previous build is running.
func Run(ctx context.Context) {
	ticker := time.NewTicker(3 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			for n := 0; n < 8; n++ {
				if logics.DB == nil || !step(ctx) {
					break
				}
			}
		}
	}
}

func step(parent context.Context) bool {
	ctx, cancel := context.WithTimeout(parent, 25*time.Second)
	defer cancel()
	var j job
	now := time.Now().UnixMilli()
	row := logics.DB.QueryRowContext(ctx, `SELECT f_request,f_kind,f_model,f_resource,f_task,f_actor,f_actor_type,f_attempts,f_state,f_next,f_kn,f_branch
	FROM t_bkn_storage_item WHERE f_state IN ('pending','building','leased','ready') AND f_next<=? ORDER BY f_next LIMIT 1`, now)
	if row.Scan(&j.request, &j.kind, &j.model, &j.resource, &j.task, &j.actor.ID, &j.actor.Type, &j.attempts, &j.state, &j.next, &j.kn, &j.branch) != nil {
		return false
	}
	if j.state == "ready" {
		// Claim the next health check without making a healthy index look busy.
		next := now + 300000
		res, err := logics.DB.ExecContext(ctx, "UPDATE t_bkn_storage_item SET f_next=? WHERE f_resource=? AND f_next=? AND f_state='ready'", next, j.resource, j.next)
		if err != nil {
			return false
		}
		if n, e := res.RowsAffected(); e != nil || n != 1 {
			return false
		}
		if j.actor.ID == "" || logics.VBA == nil {
			return false
		}
		r, e := logics.VBA.GetResourceByID(context.WithValue(ctx, i.ACCOUNT_INFO_KEY, j.actor), j.resource)
		if e == nil && r != nil && (r.LocalIndexStatus == "stale" || r.LocalIndexStatus == "unavailable") {
			_, _ = logics.DB.ExecContext(ctx, "UPDATE t_bkn_storage_item SET f_state='pending',f_task='',f_next=0,f_attempts=0 WHERE f_resource=? AND f_next=? AND f_state='ready'", j.resource, next)
		}
		return true
	}
	lease := now + 60000
	result, err := logics.DB.ExecContext(ctx, `UPDATE t_bkn_storage_item SET f_state='leased',f_next=? WHERE f_resource=? AND f_next=? AND f_state=?`, lease, j.resource, j.next, j.state)
	if err != nil {
		return false
	}
	if n, err := result.RowsAffected(); err != nil || n != 1 {
		return false
	}
	state := j.process(context.WithValue(ctx, i.ACCOUNT_INFO_KEY, j.actor))
	wait := int64(4000)
	if state == "ready" {
		wait = 300000
		j.task = ""
		j.attempts = 0
	}
	if state == "retry" {
		j.attempts++
		wait = 10000 * int64(j.attempts)
		state = "pending"
		if j.attempts >= 5 {
			state = "failed"
		}
	}
	if state != "failed" {
		j.reason = ""
	}
	_, err = logics.DB.ExecContext(parent, `UPDATE t_bkn_storage_item SET f_task=?,f_attempts=?,f_state=?,f_next=?,f_reason=? WHERE f_resource=? AND f_next=? AND f_state='leased'`, j.task, j.attempts, state, now+wait, j.reason, j.resource, lease)
	return err == nil
}

func (j *job) process(ctx context.Context) string {
	v, ok := logics.VBA.(client)
	j.reason = "index_failed"
	if !ok || j.actor.ID == "" {
		return "failed"
	}
	if j.task != "" {
		status, err := v.ManagedTask(ctx, j.task)
		if err != nil {
			return "retry"
		}
		switch status {
		case "pending", "running", "stopping":
			return "building"
		case "completed":
			r, err := logics.VBA.GetResourceByID(ctx, j.resource)
			if err != nil {
				return "retry"
			}
			if r != nil && r.LocalIndexStatus == "available" {
				return "ready"
			}
		}
		j.task = ""
		return "retry"
	}
	resource, err := logics.VBA.GetResourceByID(ctx, j.resource)
	if err != nil || resource == nil {
		j.reason = "missing_resource"
		return "retry"
	}
	owner := j.model
	if j.kind == "relation" {
		owner = "relation:" + owner
	}
	if resource.ID != j.resource || resource.SourceMetadata["bkn_owner_kn_id"] != j.kn ||
		resource.SourceMetadata["bkn_owner_object_type_id"] != owner {
		j.reason = "protected_binding"
		return "failed"
	}
	task, status, err := v.ManagedPost(ctx, true, map[string]string{"resource_id": j.resource, "mode": "batch", "execute_type": "full"})
	if status == 403 {
		j.reason = "task_forbidden"
		return "failed"
	}
	if err != nil {
		return "retry"
	}
	j.task = task
	return "building"
}

// Deletion releases model references only. Keep the table and its resource
// for recovery; no unverified DROP or cross-network cleanup is allowed.
func Retain(ctx context.Context, tx *sql.Tx, kn, branch, kind string, ids []string) error {
	if tx == nil || logics.DB == nil {
		return nil
	}
	query := "UPDATE t_bkn_storage_item SET f_state='retained' WHERE f_kn=? AND f_branch=? AND f_state NOT IN ('creating','reserved','retained')"
	if kind == "" {
		if _, err := tx.ExecContext(ctx, query, kn, branch); err != nil && !missingTable(err) {
			return Problem(ctx, "storage_unavailable")
		}
	} else {
		for _, id := range ids {
			if _, err := tx.ExecContext(ctx, query+" AND f_kind=? AND f_model=?", kn, branch, kind, id); err != nil && !missingTable(err) {
				return Problem(ctx, "storage_unavailable")
			}
		}
	}
	return nil
}
