// Copyright openbkn.ai
//
// Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

package managed_storage

import (
	"context"
	"testing"

	i "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
)

func TestManagedReferencesReuseOnlyCompatibleNonKeyFields(t *testing.T) {
	ctx := WithRequest(context.Background(), "01a2aae7-0637-7eba-b4c1-ccadaa457d8a")
	owner, ref := &i.ObjectType{}, &i.ObjectType{}
	ref.OTID, ref.OTName = "customer", "客户"
	ref.PrimaryKeys = []string{"id", "tenant"}
	ref.DataProperties = []*i.DataProperty{{Name: "id", Type: "string"}, {Name: "tenant", Type: "integer"}}
	owner.PrimaryKeys = []string{"tenant"}
	owner.DataProperties = []*i.DataProperty{{Name: "customer_id", Type: "string"}, {Name: "tenant", Type: "integer"}}
	rules, add, err := directReferenceFields(ctx, owner, ref)
	if err != nil || len(rules) != 2 || len(add) != 1 || rules[0].SourceProp.Name != "customer_id" ||
		rules[0].TargetProp.Name != "id" || rules[1].SourceProp.Name == "tenant" || add[0].Type != "integer" {
		t.Fatalf("unexpected reference plan: %v, %v, %v", rules, add, err)
	}
	owner.DataProperties = append(owner.DataProperties, add...)
	retry, add, err := directReferenceFields(ctx, owner, ref)
	if err != nil || len(add) != 0 || retry[1].SourceProp.Name != rules[1].SourceProp.Name {
		t.Fatal("replaying the request must not create another column")
	}
}

func TestTargetHoldsReferenceForOneToMany(t *testing.T) {
	source, target, rel := &i.ObjectType{}, &i.ObjectType{}, &i.RelationType{}
	source.OTID, source.OTName = "order", "订单"
	source.PrimaryKeys = []string{"id"}
	source.DataProperties = []*i.DataProperty{{Name: "id", Type: "string"}}
	rel.ReferenceSide = "target"
	owner, fields, err := PlanDirectReference(context.Background(), rel, source, target)
	if err != nil || owner != target || len(fields) != 1 || fields[0].Name != "order_id" {
		t.Fatalf("unexpected target reference plan: %v %v", fields, err)
	}
	m := rel.MappingRules.([]i.Mapping)[0]
	if m.SourceProp.Name != "id" || m.TargetProp.Name != "order_id" || rel.ReferenceSide != "" {
		t.Fatal("reversed reference mapping was not normalized")
	}
}
