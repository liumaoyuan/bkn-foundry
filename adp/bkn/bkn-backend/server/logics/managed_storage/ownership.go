// Copyright openbkn.ai
//
// Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

package managed_storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"
	"strings"

	i "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/logics"
)

// Only protect resources owned by this incarnation. Older and AI-built
// networks may legitimately use shared external resources.
func owned(ctx context.Context, tx *sql.Tx, kn, branch, kind, model string) (string, error) {
	if logics.DB == nil {
		return "", nil
	}
	var q interface {
		QueryRowContext(context.Context, string, ...any) *sql.Row
	} = logics.DB
	if tx != nil {
		q = tx
	}
	var resource string
	err := q.QueryRowContext(ctx, "SELECT s.f_resource"+currentNetwork+
		"JOIN t_bkn_storage_item s ON s.f_generation=n.f_generation WHERE n.f_kn=? AND n.f_branch=? AND s.f_kind=? AND s.f_model=? AND s.f_state IN ('pending','leased','building','ready','failed')", kn, branch, kind, model).Scan(&resource)
	if errors.Is(err, sql.ErrNoRows) || missingTable(err) {
		return "", nil
	}
	if err != nil {
		return "", Problem(ctx, "storage_unavailable")
	}
	return resource, nil
}

func GuardOverwrite(ctx context.Context, tx *sql.Tx, kn, branch, kind, model string) error {
	id, err := owned(ctx, tx, kn, branch, kind, model)
	if err != nil {
		return err
	}
	if id != "" {
		return Problem(ctx, "protected_binding")
	}
	return nil
}

func GuardObject(ctx context.Context, tx *sql.Tx, o, old *i.ObjectType, confirmation *i.ResourceSyncRequest) error {
	resource, err := owned(ctx, tx, o.KNID, o.Branch, "object", o.OTID)
	if err != nil || resource == "" {
		return err
	}
	if old == nil || o.DataSource == nil || o.DataSource.ID != resource || !slices.Equal(old.PrimaryKeys, o.PrimaryKeys) {
		return Problem(ctx, "protected_binding")
	}
	for _, p := range o.DataProperties {
		if p == nil || p.MappedField == nil || p.MappedField.Name != p.Name {
			return Problem(ctx, "protected_binding")
		}
		prior := field(old, p.Name)
		if prior != nil && prior.Type != p.Type {
			return Problem(ctx, "protected_binding")
		}
		if prior == nil && (confirmation == nil || !slices.Contains(confirmation.AddFields, p.Name)) {
			return Problem(ctx, "protected_binding")
		}
	}
	return nil
}

func GuardRelation(ctx context.Context, tx *sql.Tx, r *i.RelationType) error {
	resource, err := owned(ctx, tx, r.KNID, r.Branch, "relation", r.RTID)
	if err != nil || resource == "" {
		return err
	}
	m, ok := r.MappingRules.(*i.InDirectMapping)
	if !ok || m == nil || m.BackingDataSource == nil || m.BackingDataSource.ID != resource {
		return Problem(ctx, "protected_binding")
	}
	return nil
}

// RelationDataPresent reports whether a managed indirect relation already has
// rows. Deleting its model while rows exist would leave data with no model
// owner, so callers should reject that deletion.
func RelationDataPresent(ctx context.Context, relation *i.RelationType, vbs i.VegaBackendService) (bool, error) {
	resource, err := owned(ctx, nil, relation.KNID, relation.Branch, "relation", relation.RTID)
	if err != nil || resource == "" {
		return false, err
	}
	mapping, ok := relation.MappingRules.(*i.InDirectMapping)
	if !ok && relation.MappingRules != nil {
		var decoded i.InDirectMapping
		if raw, marshalErr := json.Marshal(relation.MappingRules); marshalErr == nil && json.Unmarshal(raw, &decoded) == nil {
			mapping = &decoded
			ok = true
		}
	}
	if !ok || mapping == nil || mapping.BackingDataSource == nil || mapping.BackingDataSource.ID != resource {
		return false, nil
	}
	if vbs == nil {
		return false, Problem(ctx, "storage_unavailable")
	}
	queryCtx := i.WithDependencyBindingScope(ctx, relation.KNID, i.MODULE_TYPE_RELATION_TYPE, relation.RTID)
	response, err := vbs.QueryResourceData(queryCtx, resource, &i.ResourceDataQueryParams{
		Paging:    i.ResourceDataPagingRequest{Mode: "single", Limit: 1},
		NeedTotal: true,
	})
	if err != nil || response == nil {
		return false, Problem(ctx, "storage_unavailable")
	}
	return response.TotalCount > 0, nil
}

func AutoKey(ctx context.Context, o *i.ObjectType, key string) bool {
	if len(o.PrimaryKeys) != 1 || o.PrimaryKeys[0] != key || strings.TrimRight(key, "_") != "bkn_instance_id" || o.DataSource == nil {
		return false
	}
	p := field(o, key)
	if p == nil || p.Type != "string" {
		return false
	}
	id, err := owned(ctx, nil, o.KNID, o.Branch, "object", o.OTID)
	if err == nil && id == "" && logics.DB != nil {
		// Standalone imports have an object journal but do not convert the
		// rest of a legacy network into managed models.
		err = logics.DB.QueryRowContext(ctx, `SELECT f_resource FROM t_bkn_storage_item
			WHERE f_kn=? AND f_branch=? AND f_kind='object' AND f_model=? AND f_resource=?
			AND f_state IN ('pending','leased','building','ready','failed')`, o.KNID, o.Branch, o.OTID, o.DataSource.ID).Scan(&id)
	}
	return err == nil && id != "" && id == o.DataSource.ID
}

type Record struct {
	Network  string `json:"network"`
	Model    string `json:"model"`
	Kind     string `json:"kind"`
	State    string `json:"state"`
	Resource string `json:"resource"`
	Request  string `json:"request"`
}

// Administrators can reconcile abandoned reservations and retained resources.
// No storage credentials, source data or user identifiers are returned.
func Inventory(ctx context.Context) ([]Record, error) {
	a, _ := ctx.Value(i.ACCOUNT_INFO_KEY).(i.AccountInfo)
	if !Admin(a) {
		return nil, Problem(ctx, "admin_required")
	}
	rows, err := logics.DB.QueryContext(ctx, `SELECT f_kn,f_model,f_kind,f_state,COALESCE(f_resource,''),f_request
	FROM t_bkn_storage_item WHERE f_state='retained' OR
	(f_state IN ('reserved','creating') AND f_changed<CURRENT_TIMESTAMP - INTERVAL 30 MINUTE)
	ORDER BY f_changed DESC LIMIT 100`)
	if err != nil {
		return nil, Problem(ctx, "storage_unavailable")
	}
	defer rows.Close()
	out := []Record{}
	for rows.Next() {
		var r Record
		if err := rows.Scan(&r.Network, &r.Model, &r.Kind, &r.State, &r.Resource, &r.Request); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func Created(ctx context.Context, request string) (int, error) {
	a, _ := ctx.Value(i.ACCOUNT_INFO_KEY).(i.AccountInfo)
	var count int
	err := logics.DB.QueryRowContext(ctx, "SELECT COUNT(*) FROM t_bkn_storage_item WHERE f_request=? AND f_actor=? AND f_actor_type=? AND f_resource IS NOT NULL", request, a.ID, a.Type).Scan(&count)
	return count, err
}
