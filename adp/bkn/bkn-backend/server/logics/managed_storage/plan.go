// Copyright openbkn.ai
//
// Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

package managed_storage

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	i "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/logics"
)

type client interface {
	ManagedCatalog(context.Context, string, string) bool
	ManagedPost(context.Context, bool, any) (string, int, error)
	ManagedTask(context.Context, string) (string, error)
}

type column struct {
	Name        string `json:"name"`
	Original    string `json:"original_name"`
	Label       string `json:"display_name"`
	Type        string `json:"type"`
	Description string `json:"description"`
}

type table struct {
	kind, model, name, owner string
	description              string
	columns                  []column
	keys                     []string
	source                   *i.ResourceInfo
}

// Missing model IDs must be stable across retries of the same import.
func ModelID(ctx context.Context, kind, name string) string {
	if Request(ctx) == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(Request(ctx) + "\x00" + kind + "\x00" + name))
	return fmt.Sprintf("%s_%x", kind, sum[:16])
}

func field(o *i.ObjectType, name string) *i.DataProperty {
	if o != nil {
		for _, p := range o.DataProperties {
			if p != nil && p.Name == name {
				return p
			}
		}
	}
	return nil
}

func ensureObjectKeys(o *i.ObjectType) {
	if len(o.PrimaryKeys) == 0 {
		key := "bkn_instance_id"
		for field(o, key) != nil {
			key += "_"
		}
		o.DataProperties = append(o.DataProperties, &i.DataProperty{Name: key, DisplayName: "实例 ID", Type: "string"})
		o.PrimaryKeys = []string{key}
	}
	if o.DisplayKey == "" {
		o.DisplayKey = o.PrimaryKeys[0]
	}
}

func objectTable(ctx context.Context, o *i.ObjectType) (table, error) {
	ensureObjectKeys(o)
	t := table{kind: "object", model: o.OTID, name: o.OTName, owner: o.OTID, keys: o.PrimaryKeys, description: o.Comment}
	for _, p := range o.DataProperties {
		if p == nil {
			return t, Problem(ctx, "invalid_field")
		}
		p.MappedField = &i.Field{Name: p.Name, DisplayName: p.DisplayName, Type: p.Type}
		t.columns = append(t.columns, column{p.Name, p.Name, p.DisplayName, p.Type, p.Comment})
	}
	o.DataSource = &i.ResourceInfo{Type: i.DATA_SOURCE_TYPE_RESOURCE, Name: t.name}
	t.source = o.DataSource
	return t, nil
}

// Keep the model-side field names. Bridge columns are private to the new
// network and use separate namespaces even for self and composite joins.
func relationTable(ctx context.Context, r *i.RelationType, objects map[string]*i.ObjectType) (table, error) {
	t := table{kind: "relation", model: r.RTID, name: r.RTName, owner: "relation:" + r.RTID}
	a, b := objects[r.SourceObjectTypeID], objects[r.TargetObjectTypeID]
	if a == nil || b == nil {
		return t, Problem(ctx, "missing_endpoint")
	}
	t.description = a.OTName + " → " + b.OTName
	var original i.InDirectMapping
	if r.MappingRules != nil {
		data, err := json.Marshal(r.MappingRules)
		if err != nil || json.Unmarshal(data, &original) != nil {
			return t, Problem(ctx, "invalid_mapping")
		}
	}
	m := &i.InDirectMapping{BackingDataSource: &i.ResourceInfo{Type: i.DATA_SOURCE_TYPE_RESOURCE, Name: t.name}}
	for side, o := range []*i.ObjectType{a, b} {
		keys := o.PrimaryKeys
		if side == 0 && len(original.SourceMappingRules) > 0 {
			keys = nil
			for _, rule := range original.SourceMappingRules {
				keys = append(keys, rule.SourceProp.Name)
			}
		}
		if side == 1 && len(original.TargetMappingRules) > 0 {
			keys = nil
			for _, rule := range original.TargetMappingRules {
				keys = append(keys, rule.TargetProp.Name)
			}
		}
		if len(keys) == 0 {
			return t, Problem(ctx, "missing_key")
		}
		for n, k := range keys {
			p := field(o, k)
			if p == nil {
				return t, Problem(ctx, "invalid_mapping")
			}
			name := bridgeKey(o, k, side, n, t.keys)
			t.keys = append(t.keys, name)
			// Labels must stay unique for self joins and identical endpoint keys.
			endpoint := []string{"起点", "终点"}[side]
			t.columns = append(t.columns, column{name, name, name, p.Type, strings.TrimSpace(endpoint + " " + o.OTName + " " + p.DisplayName)})
			prop := i.SimpleProperty{Name: k, DisplayName: p.DisplayName}
			bridge := i.SimpleProperty{Name: name, DisplayName: name}
			if side == 0 {
				m.SourceMappingRules = append(m.SourceMappingRules, i.Mapping{SourceProp: prop, TargetProp: bridge})
			} else {
				m.TargetMappingRules = append(m.TargetMappingRules, i.Mapping{SourceProp: bridge, TargetProp: prop})
			}
		}
	}
	t.source = m.BackingDataSource
	r.MappingRules = m
	return t, nil
}

func bridgeKey(o *i.ObjectType, key string, side, n int, used []string) string {
	name := key
	if key == "id" || strings.TrimRight(key, "_") == "bkn_instance_id" {
		name = o.OTID + "_id"
	}
	if name == "" || len(name) > 64 || strings.ContainsAny(name, "-. ") {
		name = fmt.Sprintf("endpoint_%d_%d", side, n)
	}
	for suffix := 0; ; suffix++ {
		found := false
		for _, prior := range used {
			if strings.EqualFold(prior, name) {
				found = true
				break
			}
		}
		if !found {
			return name
		}
		name = fmt.Sprintf("endpoint_%d_%d", side, n+suffix)
	}
}

func ResourceName(network, model string) string {
	if network == "" {
		return model
	}
	name := []rune(network + "_" + model)
	return string(name[:min(len(name), 255)])
}

func (t table) payload(ctx context.Context, kn string, target Target) (map[string]any, error) {
	fields := map[string]string{}
	for _, c := range t.columns {
		key := strings.ToLower(c.Name)
		if key == "" || fields[key] != "" || len(c.Name) > 64 || c.Type == "" {
			return nil, Problem(ctx, "invalid_field")
		}
		switch c.Type {
		case "string", "text", "integer", "large_integer", "unsigned integer", "float", "decimal", "date", "time", "datetime", "timestamp", "ip", "boolean", "binary", "json":
		default:
			return nil, Problem(ctx, "unsupported_field")
		}
		fields[key] = c.Type
	}
	if len(t.keys) == 0 || t.model == "" {
		return nil, Problem(ctx, "missing_key")
	}
	seen := map[string]bool{}
	for _, key := range t.keys {
		if seen[key] {
			return nil, Problem(ctx, "invalid_mapping")
		}
		seen[key] = true
		switch fields[strings.ToLower(key)] {
		case "integer", "unsigned integer", "string":
		default:
			return nil, Problem(ctx, "unsupported_key")
		}
	}
	clock := "bkn_updated_at"
	for fields[clock] != "" {
		clock += "_"
	}
	columns := append(t.columns, column{clock, clock, clock, "datetime", "Managed change cursor"})
	network := target.NetworkName
	if network == "" {
		network = kn
	}
	label := "对象类"
	if t.kind == "relation" {
		label = "关系类"
	}
	comment := network + "｜" + label + "：" + t.name
	if t.description != "" {
		comment += "｜" + t.description
	}
	t.source.Name = ResourceName(network, t.name)
	return map[string]any{
		"category": "table", "catalog_id": target.Catalog, "schema": target.Schema, "name": t.source.Name,
		"enabled": true, "status": "active", "auto_create_table": true, "managed_clock": clock,
		"object_owner":      map[string]string{"kn_id": kn, "object_type_id": t.owner, "table_comment": comment},
		"schema_definition": columns, "source_metadata": map[string]any{"primary_keys": t.keys},
		"index_config": map[string]any{"primary_key_fields": t.keys, "incremental_fields": []string{clock}},
	}, nil
}

func Provision(ctx context.Context, kn, branch string, target Target, objects, existing []*i.ObjectType, relations []*i.RelationType) error {
	if target.Catalog == "" || target.Schema == "" {
		return Problem(ctx, "missing_default")
	}
	if Request(ctx) == "" || target.Generation == "" {
		return Problem(ctx, "request_conflict")
	}
	byID := map[string]*i.ObjectType{}
	for _, o := range existing {
		byID[o.OTID] = o
	}
	if target.Creating {
		// A fresh network can include the reference in the initial CREATE TABLE.
		for _, o := range objects {
			ensureObjectKeys(o)
			byID[o.OTID] = o
		}
		for _, r := range relations {
			if r.Type != i.RELATION_TYPE_DIRECT {
				continue
			}
			raw, err := json.Marshal(r.MappingRules)
			if err != nil || (string(raw) != "null" && string(raw) != "[]") {
				continue
			}
			owner, fields, err := PlanDirectReference(ctx, r, byID[r.SourceObjectTypeID], byID[r.TargetObjectTypeID])
			if err != nil {
				return err
			}
			owner.DataProperties = append(owner.DataProperties, fields...)
		}
	}
	var tables []table
	for _, o := range objects {
		byID[o.OTID] = o
		t, err := objectTable(ctx, o)
		if err != nil {
			return err
		}
		tables = append(tables, t)
	}
	for _, r := range relations {
		if r.Type == i.RELATION_TYPE_DIRECT {
			var mappings []i.Mapping
			data, err := json.Marshal(r.MappingRules)
			if err != nil || json.Unmarshal(data, &mappings) != nil || len(mappings) == 0 {
				return Problem(ctx, "invalid_mapping")
			}
			for _, pair := range mappings {
				a, b := field(byID[r.SourceObjectTypeID], pair.SourceProp.Name), field(byID[r.TargetObjectTypeID], pair.TargetProp.Name)
				if a == nil || b == nil || a.Type != b.Type {
					return Problem(ctx, "invalid_mapping")
				}
			}
			continue
		}
		if r.Type != i.RELATION_TYPE_INDIRECT {
			continue
		}
		t, err := relationTable(ctx, r, byID)
		if err != nil {
			return err
		}
		tables = append(tables, t)
	}
	payloads := make([]map[string]any, len(tables))
	for n, t := range tables {
		payload, err := t.payload(ctx, kn, target)
		if err != nil {
			return err
		}
		payloads[n] = payload
	}
	for n, t := range tables {
		if err := reserve(ctx, kn, branch, target, t, payloads[n]); err != nil {
			return err
		}
	}
	return nil
}

// The external DDL cannot join the model transaction. Record a durable claim
// before sending it, and never replay an ambiguous (lost response) write.
func reserve(ctx context.Context, kn, branch string, target Target, t table, payload map[string]any) error {
	a, _ := ctx.Value(i.ACCOUNT_INFO_KEY).(i.AccountInfo)
	v, ok := logics.VBA.(client)
	if !ok || a.ID == "" || logics.DB == nil {
		return Problem(ctx, "storage_unavailable")
	}
	body, _ := json.Marshal(payload)
	hash := fmt.Sprintf("%x", sha256.Sum256(body))
	args := []any{Request(ctx), t.kind, t.model, target.Generation, kn, branch, a.ID, a.Type, hash}
	err := claimTable(ctx, kn, branch, target, t, args)
	const match = " WHERE f_request=? AND f_kind=? AND f_model=? AND f_generation=? AND f_kn=? AND f_branch=? AND f_actor=? AND f_actor_type=? AND f_plan=?"
	if err != nil {
		var id string
		err = logics.DB.QueryRowContext(ctx, "SELECT f_resource FROM t_bkn_storage_item"+match+" AND f_state='reserved'", args...).Scan(&id)
		if err != nil || id == "" {
			return Problem(ctx, "request_conflict")
		}
		resource, e := logics.VBA.GetResourceByID(ctx, id)
		if e != nil || resource == nil || resource.CatalogID != target.Catalog || resource.ID != id ||
			resource.SourceMetadata["bkn_owner_kn_id"] != kn || resource.SourceMetadata["bkn_owner_object_type_id"] != t.owner {
			return Problem(ctx, "protected_binding")
		}
		t.source.ID = id
		return nil
	}
	id, status, err := v.ManagedPost(ctx, false, payload)
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if err != nil {
		if status >= 400 && status < 500 && status != 408 {
			_, _ = logics.DB.ExecContext(cleanup, "DELETE FROM t_bkn_storage_item"+match+" AND f_state='creating'", args...)
		}
		if status == 403 {
			return Problem(ctx, "catalog_forbidden")
		}
		return Problem(ctx, "create_table_failed")
	}
	_, err = logics.DB.ExecContext(cleanup, "UPDATE t_bkn_storage_item SET f_resource=?,f_state='reserved'"+match, append([]any{id}, args...)...)
	if err != nil {
		return Problem(ctx, "storage_unavailable")
	}
	t.source.ID = id
	return nil
}
