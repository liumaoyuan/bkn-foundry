// Copyright openbkn.ai
//
// Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

package object_type

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
)

func TestPlanObjectResourceChange(t *testing.T) {
	property := func(name, column string) *interfaces.DataProperty {
		return &interfaces.DataProperty{Name: name, DisplayName: name, Type: "string", MappedField: &interfaces.Field{Name: column, Type: "string"}}
	}
	before := &interfaces.ObjectType{KNID: "kn", UpdateTime: 1}
	before.OTID = "orders"
	before.DataSource = &interfaces.ResourceInfo{ID: "r", Type: interfaces.DATA_SOURCE_TYPE_RESOURCE}
	before.PrimaryKeys = []string{"id"}
	before.DataProperties = []*interfaces.DataProperty{property("id", "id"), property("note", "note")}
	after := *before
	after.PrimaryKeys = []string{"order_id"}
	after.DataProperties = []*interfaces.DataProperty{property("order_id", "id"), property("status", "status")}
	before.DataProperties[0].Required = true
	keepUndeclared(&after, before)
	require.True(t, after.DataProperties[0].Required)
	require.False(t, after.DataProperties[1].Required)
	confirm := &interfaces.ResourceSyncRequest{ObjectVersion: 1, ResourceVersion: 2, AddFields: []string{"status"}}
	change, err := planObjectResourceChange(before, &after, confirm)
	require.NoError(t, err)
	require.Len(t, change.Fields, 2)
	require.Equal(t, "id", change.Fields[0].Name)
	require.False(t, change.Fields[0].Add)
	require.Equal(t, "status", change.Fields[1].Name)
	require.True(t, change.Fields[1].Add)
	for _, modify := range []func(*interfaces.ObjectType){
		func(ot *interfaces.ObjectType) { ot.PrimaryKeys = []string{"status"} },
		func(ot *interfaces.ObjectType) {
			ot.DataSource = &interfaces.ResourceInfo{ID: "other", Type: interfaces.DATA_SOURCE_TYPE_RESOURCE}
		},
		func(ot *interfaces.ObjectType) {
			ot.DataProperties = []*interfaces.DataProperty{property("order_id", "id")}
		},
		func(ot *interfaces.ObjectType) {
			p := property("order_id", "id")
			p.Type = "integer"
			p.MappedField.Type = p.Type
			ot.DataProperties = []*interfaces.DataProperty{p, property("status", "status")}
		},
	} {
		invalid := after
		modify(&invalid)
		_, err = planObjectResourceChange(before, &invalid, confirm)
		require.Error(t, err)
	}
	confirm.ObjectVersion = 3
	_, err = planObjectResourceChange(before, &after, confirm)
	require.Error(t, err)
}
