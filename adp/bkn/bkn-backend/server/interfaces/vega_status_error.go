// Copyright openbkn.ai
//
// Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

package interfaces

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
)

// VegaStatusError reports the non-success status of a Vega call. Its message is
// the status line the access layer has always returned, so callers that log or
// wrap it see the same text as before.
type VegaStatusError struct {
	Operation  string
	HTTPStatus int
	// ErrorCode is Vega's stable error_code from the response body, when present.
	ErrorCode string
	// Cause is Vega's caller-safe error_details from the response body, when
	// present. Vega classifies source failures before writing it, so it never
	// carries credentials, hosts, statements, or raw driver text.
	Cause string
}

// NewVegaStatusError builds a status error and keeps Vega's structured error
// code and caller-safe detail. The body is parsed leniently: a non-JSON body or
// one without those fields leaves them empty.
func NewVegaStatusError(operation string, status int, body []byte) *VegaStatusError {
	err := &VegaStatusError{Operation: operation, HTTPStatus: status}
	var payload map[string]any
	if len(body) == 0 || json.Unmarshal(body, &payload) != nil {
		return err
	}
	if code, ok := payload["error_code"].(string); ok {
		err.ErrorCode = code
	}
	if detail, ok := payload["error_details"].(string); ok {
		err.Cause = detail
	}
	return err
}

func (e *VegaStatusError) Error() string {
	if e == nil {
		return "vega request failed"
	}
	return fmt.Sprintf("%s returned HTTP %d", e.Operation, e.HTTPStatus)
}

// IsVegaForbidden reports whether Vega refused the account the call was made as.
func IsVegaForbidden(err error) bool {
	var statusErr *VegaStatusError
	return errors.As(err, &statusErr) && statusErr.HTTPStatus == http.StatusForbidden
}
