// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package interfaces

import (
	"net/http"
	"testing"
)

func TestNewVegaStatusError(t *testing.T) {
	t.Run("keeps the structured error code and caller-safe cause", func(t *testing.T) {
		body := []byte(`{"error_code":"VegaBackend.Resource.SourceWriteForbidden",` +
			`"description":"The data source account cannot write to this resource",` +
			`"error_details":"write privilege denied (source error 1142)"}`)

		err := NewVegaStatusError("UpdateTableRow", http.StatusForbidden, body)

		if err.Operation != "UpdateTableRow" || err.HTTPStatus != http.StatusForbidden {
			t.Fatalf("operation/status = %q/%d", err.Operation, err.HTTPStatus)
		}
		if err.ErrorCode != "VegaBackend.Resource.SourceWriteForbidden" {
			t.Fatalf("error code = %q", err.ErrorCode)
		}
		if err.Cause != "write privilege denied (source error 1142)" {
			t.Fatalf("cause = %q", err.Cause)
		}
		if got := err.Error(); got != "UpdateTableRow returned HTTP 403" {
			t.Fatalf("message = %q", got)
		}
	})

	t.Run("leaves the fields empty for a body without them", func(t *testing.T) {
		for _, body := range [][]byte{nil, []byte("gateway unavailable"), []byte(`{}`)} {
			err := NewVegaStatusError("GetResourceByID", http.StatusBadGateway, body)
			if err.ErrorCode != "" || err.Cause != "" {
				t.Fatalf("body %q produced code %q and cause %q", body, err.ErrorCode, err.Cause)
			}
		}
	})
}
