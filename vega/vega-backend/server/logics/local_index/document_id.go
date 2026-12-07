// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package local_index

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"

	"github.com/bytedance/sonic"

	"github.com/openbkn-ai/bkn-foundry/vega/vega-backend/server/interfaces"
)

// GenerateDocumentID builds the managed local-index document ID from ordered
// key values. Build tasks and row writes must share this algorithm so an
// updated source row replaces the same document.
func GenerateDocumentID(keys []interfaces.KeyValue) (string, error) {
	if len(keys) == 0 {
		return "", fmt.Errorf("document ID: no key fields")
	}

	for _, key := range keys {
		if key.Value == nil {
			return "", fmt.Errorf("document ID: key field %q is null", key.Key)
		}
		if stringValue, ok := key.Value.(string); ok && stringValue == "" {
			return "", fmt.Errorf("document ID: key field %q is empty", key.Key)
		}
	}

	serialized, err := sonic.Marshal(keys)
	if err != nil {
		return "", fmt.Errorf("marshal key values: %w", err)
	}
	sum := sha256.Sum256(serialized)
	return hex.EncodeToString(sum[:]), nil
}

// ExtractKeyValues reads the ordered key fields from a document.
func ExtractKeyValues(fields []string, document map[string]any) ([]interfaces.KeyValue, error) {
	if document == nil {
		return nil, fmt.Errorf("document ID: document is required")
	}

	values := make([]interfaces.KeyValue, 0, len(fields))
	for _, field := range fields {
		value, exists := document[field]
		if !exists {
			return nil, fmt.Errorf("document ID: key field %q is missing", field)
		}
		values = append(values, interfaces.KeyValue{Key: field, Value: value})
	}
	return values, nil
}
