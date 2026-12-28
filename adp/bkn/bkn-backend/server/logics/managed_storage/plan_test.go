// Copyright openbkn.ai
//
// Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

package managed_storage

import (
	"context"
	"testing"

	i "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
)

func TestFreshManagedObject(t *testing.T) {
	ctx := context.Background()
	o := &i.ObjectType{}
	o.OTID, o.OTName = "order", "Orders"
	o.DataSource = &i.ResourceInfo{ID: "shared-source"}
	o.DataProperties = []*i.DataProperty{
		{Name: "number", DisplayName: "Order number", Type: "string", MappedField: &i.Field{Name: "old_number"}},
		{Name: "bkn_updated_at", DisplayName: "Original time", Type: "datetime"},
	}
	plan, err := objectTable(ctx, o)
	if err != nil {
		t.Fatal(err)
	}
	if o.DataSource.ID != "" || plan.source != o.DataSource || o.DataProperties[0].MappedField.Name != "number" {
		t.Fatal("original binding or field mapping survived import")
	}
	if len(plan.keys) != 1 || plan.keys[0] != "bkn_instance_id" || o.DisplayKey != plan.keys[0] {
		t.Fatal("missing generated key")
	}
	payload, err := plan.payload(ctx, "network", Target{Catalog: "mysql", Schema: "orders", NetworkName: "Shop"})
	if err != nil {
		t.Fatal(err)
	}
	if payload["managed_clock"] != "bkn_updated_at_" || payload["auto_create_table"] != true || len(o.DataProperties) != 3 {
		t.Fatal("clock must be a private, non-colliding column")
	}
	if payload["name"] != "Shop_Orders" || plan.source.Name != "Shop_Orders" ||
		payload["object_owner"].(map[string]string)["table_comment"] != "Shop｜对象类：Orders" {
		t.Fatal("the binding and resource must use the same network-qualified name")
	}
}

func TestCompositeSelfJoin(t *testing.T) {
	o := &i.ObjectType{}
	o.OTID = "node"
	o.PrimaryKeys = []string{"tenant", "id"}
	o.DataProperties = []*i.DataProperty{{Name: "tenant", Type: "string"}, {Name: "id", Type: "integer"}}
	r := &i.RelationType{}
	r.RTID, r.SourceObjectTypeID, r.TargetObjectTypeID = "parent", "node", "node"
	plan, err := relationTable(context.Background(), r, map[string]*i.ObjectType{"node": o})
	if err != nil {
		t.Fatal(err)
	}
	m := r.MappingRules.(*i.InDirectMapping)
	if len(plan.keys) != 4 || m.SourceMappingRules[1].SourceProp.Name != "id" ||
		m.TargetMappingRules[1].TargetProp.Name != "id" || m.SourceMappingRules[1].TargetProp.Name == m.TargetMappingRules[1].SourceProp.Name {
		t.Fatal("both endpoints must retain their own key columns")
	}
	labels := map[string]bool{}
	for _, c := range plan.columns {
		if c.Label == "" || labels[c.Label] {
			t.Fatal("duplicate bridge label", c.Label)
		}
		labels[c.Label] = true
	}
}

func TestBridgeUsesBusinessKeysAndEndpointComment(t *testing.T) {
	a, b := &i.ObjectType{}, &i.ObjectType{}
	a.OTName, b.OTName = "商品", "仓库"
	a.PrimaryKeys, b.PrimaryKeys = []string{"product_id"}, []string{"warehouse_id"}
	a.DataProperties = []*i.DataProperty{{Name: "product_id", Type: "string"}}
	b.DataProperties = []*i.DataProperty{{Name: "warehouse_id", Type: "string"}}
	rel := &i.RelationType{}
	rel.RTID, rel.RTName, rel.SourceObjectTypeID, rel.TargetObjectTypeID = "stored", "存放", "product", "warehouse"
	ctx := context.Background()
	plan, err := relationTable(ctx, rel, map[string]*i.ObjectType{"product": a, "warehouse": b})
	if err != nil {
		t.Fatal(err)
	}
	value, err := plan.payload(ctx, "kn", Target{NetworkName: "履约"})
	if err != nil {
		t.Fatal(err)
	}
	owner := value["object_owner"].(map[string]string)
	if owner["object_type_id"] != "relation:stored" || owner["table_comment"] != "履约｜关系类：存放｜商品 → 仓库" ||
		plan.keys[0] != "product_id" || plan.keys[1] != "warehouse_id" {
		t.Fatal("wrong relation owner, description or keys", owner, plan.keys)
	}
}

func TestImportedBridgeKeepsEndpointProperties(t *testing.T) {
	o := &i.ObjectType{}
	o.PrimaryKeys = []string{"id"}
	o.DataProperties = []*i.DataProperty{{Name: "code", Type: "string"}, {Name: "id", Type: "integer"}}
	r := &i.RelationType{}
	r.SourceObjectTypeID, r.TargetObjectTypeID = "a", "b"
	r.MappingRules = &i.InDirectMapping{
		BackingDataSource:  &i.ResourceInfo{ID: "old"},
		SourceMappingRules: []i.Mapping{{SourceProp: i.SimpleProperty{Name: "code"}}},
	}
	plan, err := relationTable(context.Background(), r, map[string]*i.ObjectType{"a": o, "b": o})
	if err != nil {
		t.Fatal(err)
	}
	if plan.source.ID != "" || plan.columns[0].Type != "string" || plan.columns[1].Type != "integer" {
		t.Fatal("unexpected bridge mapping")
	}
}
