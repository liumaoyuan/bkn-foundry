// Copyright openbkn.ai
//
// Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

package resource

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/openbkn-ai/bkn-foundry/vega/vega-backend/server/interfaces"
)

func TestPrepareObjectSync(t *testing.T) {
	rs, _, _, _, _, _, _ := newTestService(t)
	current := &interfaces.Resource{
		Category: interfaces.ResourceCategoryTable, Enabled: true, Schema: "app", UpdateTime: 8, CatalogID: "catalog",
		SourceMetadata:   map[string]any{ownerNetwork: "kn", ownerObject: "orders"},
		SchemaDefinition: []*interfaces.Property{{Name: "id", Type: "string"}, {Name: "note", Type: "string"}},
	}
	label := "Order number"
	change := &interfaces.ObjectTableSync{
		ObjectOwner: interfaces.ObjectOwner{Network: "kn", Object: "orders"}, Version: 8,
		Fields: []interfaces.ObjectFieldChange{{Name: "id", Type: "string", DisplayName: &label}, {Name: "status", Type: "string", Add: true}},
	}
	prepare := func() (*interfaces.ResourceRequest, []*interfaces.Property, error) {
		req := &interfaces.ResourceRequest{ObjectSync: change, ExpectedUpdateTime: change.Version}
		additions, err := rs.prepareObjectSync(context.Background(), current, req)
		return req, additions, err
	}
	req, added, err := prepare()
	require.NoError(t, err)
	require.Len(t, added, 1)
	require.Equal(t, "status", added[0].OriginalName)
	require.Len(t, req.SchemaDefinition, 3)
	require.Equal(t, label, req.SchemaDefinition[0].DisplayName)
	require.Empty(t, current.SchemaDefinition[0].DisplayName)
	require.Equal(t, "note", req.SchemaDefinition[1].Name)
	change.Version++
	_, _, err = prepare()
	require.Error(t, err)
	change.Version--
	change.Fields[1].Add = false
	_, _, err = prepare()
	require.Error(t, err)
	change.Fields[1].Add = true
	delete(current.SourceMetadata, ownerObject)
	_, _, err = prepare()
	require.Error(t, err)
}

func TestPreserveObjectTableLabels(t *testing.T) {
	current := &interfaces.Resource{Description: "Orders", SchemaDefinition: []*interfaces.Property{
		{Name: "id", OriginalName: "id", DisplayName: "Order number", Description: "Visible ID"},
	}}
	discovered := &interfaces.Resource{SchemaDefinition: []*interfaces.Property{
		{Name: "id", OriginalName: "id", OriginalDescription: "source comment"},
		{Name: "note", OriginalName: "note", DisplayName: "Note"},
	}}
	preserveObjectTableLabels(current, discovered)
	require.Equal(t, "Orders", discovered.Description)
	require.Equal(t, "Order number", discovered.SchemaDefinition[0].DisplayName)
	require.Equal(t, "Visible ID", discovered.SchemaDefinition[0].Description)
	require.Equal(t, "source comment", discovered.SchemaDefinition[0].OriginalDescription)
	require.Equal(t, "Note", discovered.SchemaDefinition[1].DisplayName)
}
