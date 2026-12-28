// Copyright openbkn.ai
//
// Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

package managed_storage

import (
	"context"
	"database/sql"
	"errors"
	"net/http"
	"strings"

	"github.com/go-sql-driver/mysql"
	"github.com/google/uuid"
	"github.com/openbkn-ai/bkn-foundry/comm-go/rest"

	berrors "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/errors"
	i "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/logics"
)

type Target struct {
	Catalog     string `json:"catalog_id"`
	Schema      string `json:"schema"`
	Generation  string `json:"-"`
	NetworkName string `json:"-"`
	Created     int64  `json:"-"`
	Creating    bool   `json:"-"`
}

type requestKey struct{}

func WithRequest(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, requestKey{}, id)
}

func Request(ctx context.Context) string {
	id, _ := ctx.Value(requestKey{}).(string)
	return id
}

func NewRequest(raw string) string {
	if id, err := uuid.Parse(raw); err == nil && id != uuid.Nil {
		return id.String()
	}
	return uuid.NewString()
}

func Problem(ctx context.Context, code string) *rest.HTTPError {
	return rest.NewHTTPError(ctx, http.StatusConflict, berrors.BknBackend_KnowledgeNetwork_InvalidParameter).
		WithErrorDetails(map[string]string{"managed_storage": code})
}

func Default(ctx context.Context) (Target, error) {
	var t Target
	err := logics.DB.QueryRowContext(ctx, "SELECT f_catalog,f_schema FROM t_bkn_storage_default WHERE f_id=1").Scan(&t.Catalog, &t.Schema)
	if errors.Is(err, sql.ErrNoRows) {
		return Target{}, nil
	}
	if err != nil {
		return t, Problem(ctx, "storage_unavailable")
	}
	return t, nil
}

func Admin(a i.AccountInfo) bool {
	return a.ID == i.ADMIN_ACCOUNT_ID && a.Type == i.ADMIN_ACCOUNT_TYPE
}

func Configure(ctx context.Context, t Target) error {
	a, _ := ctx.Value(i.ACCOUNT_INFO_KEY).(i.AccountInfo)
	if !Admin(a) {
		return Problem(ctx, "admin_required")
	}
	t.Catalog, t.Schema = strings.TrimSpace(t.Catalog), strings.TrimSpace(t.Schema)
	if t.Catalog == "" || t.Schema == "" || len(t.Catalog) > 128 || len(t.Schema) > 128 {
		return Problem(ctx, "invalid_target")
	}
	v, ok := logics.VBA.(client)
	if !ok || !v.ManagedCatalog(ctx, t.Catalog, t.Schema) {
		return Problem(ctx, "invalid_target")
	}
	_, err := logics.DB.ExecContext(ctx, "INSERT INTO t_bkn_storage_default (f_id,f_catalog,f_schema,f_updater) VALUES (1,?,?,?) ON DUPLICATE KEY UPDATE f_catalog=VALUES(f_catalog),f_schema=VALUES(f_schema),f_updater=VALUES(f_updater)", t.Catalog, t.Schema, a.ID)
	if err != nil {
		return Problem(ctx, "storage_unavailable")
	}
	return nil
}

// Match the model incarnation as well as its name: deleting and later reusing a
// network identifier must never confer ownership of a previous network's tables.
const currentNetwork = " FROM t_bkn_storage_network n JOIN t_knowledge_network k ON k.f_id=n.f_kn AND k.f_branch=n.f_branch AND k.f_create_time=n.f_created "

func missingTable(err error) bool {
	var e *mysql.MySQLError
	return errors.As(err, &e) && e.Number == 1146
}

func Network(ctx context.Context, kn, branch string) (Target, error) {
	if logics.DB == nil {
		return Target{}, nil
	}
	var t Target
	err := logics.DB.QueryRowContext(ctx, "SELECT n.f_catalog,n.f_schema,n.f_generation,k.f_name,n.f_created"+currentNetwork+"WHERE n.f_kn=? AND n.f_branch=?", kn, branch).Scan(&t.Catalog, &t.Schema, &t.Generation, &t.NetworkName, &t.Created)
	if errors.Is(err, sql.ErrNoRows) || missingTable(err) {
		return Target{}, nil
	}
	if err != nil {
		return t, Problem(ctx, "storage_unavailable")
	}
	return t, nil
}

// Activate the journal in the same transaction as the model. The index worker
// cannot observe incomplete models, even if a process stops after the commit.
func Activate(ctx context.Context, tx *sql.Tx, kn *i.KN, target Target) error {
	request := Request(ctx)
	if request == "" {
		return nil
	}
	if kn != nil {
		_, err := tx.ExecContext(ctx, "INSERT INTO t_bkn_storage_network(f_kn,f_branch,f_created,f_generation,f_catalog,f_schema) VALUES(?,?,?,?,?,?)", kn.KNID, kn.Branch, kn.CreateTime, request, target.Catalog, target.Schema)
		if err != nil {
			return Problem(ctx, "network_conflict")
		}
	}
	return nil
}

func Queue(ctx context.Context, tx *sql.Tx, resource string) error {
	if Request(ctx) == "" {
		return nil
	}
	result, err := tx.ExecContext(ctx, `UPDATE t_bkn_storage_item s
		JOIN t_bkn_storage_network n ON n.f_generation=s.f_generation AND n.f_kn=s.f_kn AND n.f_branch=s.f_branch
		JOIN t_knowledge_network k ON k.f_id=n.f_kn AND k.f_branch=n.f_branch AND k.f_create_time=n.f_created
		SET s.f_state='pending' WHERE s.f_request=? AND s.f_resource=? AND s.f_state='reserved'`, Request(ctx), resource)
	if err != nil {
		return Problem(ctx, "storage_unavailable")
	}
	if n, err := result.RowsAffected(); err != nil || n != 1 {
		return Problem(ctx, "request_conflict")
	}
	return nil
}

func QueueModels(ctx context.Context, tx *sql.Tx, objects []*i.ObjectType, relations []*i.RelationType) error {
	for _, o := range objects {
		if o.DataSource == nil {
			return Problem(ctx, "missing_resource")
		}
		if err := Queue(ctx, tx, o.DataSource.ID); err != nil {
			return err
		}
	}
	for _, r := range relations {
		if r.Type != i.RELATION_TYPE_INDIRECT {
			continue
		}
		m, ok := r.MappingRules.(*i.InDirectMapping)
		if !ok || m == nil || m.BackingDataSource == nil {
			return Problem(ctx, "missing_resource")
		}
		if err := Queue(ctx, tx, m.BackingDataSource.ID); err != nil {
			return err
		}
	}
	return nil
}

func Rebuild(ctx context.Context, tx *sql.Tx, resource string) error {
	_, err := tx.ExecContext(ctx, "UPDATE t_bkn_storage_item SET f_state='pending',f_task='',f_attempts=0,f_next=0 WHERE f_resource=? AND f_state NOT IN ('reserved','retained')", resource)
	if err != nil && !missingTable(err) {
		return Problem(ctx, "storage_unavailable")
	}
	return nil
}
