// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package local_index

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/openbkn-ai/bkn-foundry/vega/vega-backend/server/interfaces"
)

func TestGenerateDocumentID(t *testing.T) {
	keys := []interfaces.KeyValue{{Key: "customer_id", Value: "customer-1"}, {Key: "id", Value: 42}}

	docID, err := GenerateDocumentID(keys)
	require.NoError(t, err)
	assert.Len(t, docID, 64)

	sameDocID, err := GenerateDocumentID(keys)
	require.NoError(t, err)
	assert.Equal(t, docID, sameDocID)

	reorderedDocID, err := GenerateDocumentID([]interfaces.KeyValue{{Key: "id", Value: 42}, {Key: "customer_id", Value: "customer-1"}})
	require.NoError(t, err)
	assert.NotEqual(t, docID, reorderedDocID)

	documentKeys, err := ExtractKeyValues([]string{"customer_id", "id"}, map[string]any{"customer_id": "customer-2", "id": 99})
	require.NoError(t, err)
	docID, err = GenerateDocumentID(documentKeys)
	require.NoError(t, err)
	assert.Len(t, docID, 64)

	first, err := GenerateDocumentID([]interfaces.KeyValue{{Key: "customer_id", Value: "a-b"}, {Key: "id", Value: "c"}})
	require.NoError(t, err)
	second, err := GenerateDocumentID([]interfaces.KeyValue{{Key: "customer_id", Value: "a"}, {Key: "id", Value: "b-c"}})
	require.NoError(t, err)
	assert.NotEqual(t, first, second)

	_, err = ExtractKeyValues([]string{"customer_id", "id"}, map[string]any{"customer_id": "customer-2"})
	require.ErrorContains(t, err, `document ID: key field "id" is missing`)
}
