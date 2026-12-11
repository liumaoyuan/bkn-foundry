// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package interfaces

import (
	"errors"
	"fmt"
)

// SourceForbiddenError reports that a source account lacks the privilege an
// operation needs, or cannot connect with its configured credentials. Connectors
// return this error so callers can choose the appropriate 403 response.
type SourceForbiddenError struct {
	// Detail is a caller-safe reason. It names the operation and the source error
	// number, never the account, host, statement or other driver text.
	Detail string
	// Cause keeps the driver failure for logs and diagnostics only.
	Cause error
}

// NewSourceForbiddenError preserves the driver failure for diagnostics while
// exposing only the caller-safe detail.
func NewSourceForbiddenError(detail string, cause error) *SourceForbiddenError {
	return &SourceForbiddenError{Detail: detail, Cause: cause}
}

func (e *SourceForbiddenError) Error() string {
	if e.Detail == "" {
		return "source forbidden"
	}
	return "source forbidden: " + e.Detail
}
func (e *SourceForbiddenError) Unwrap() error { return e.Cause }

// RowWriteErrorReason identifies a caller-safe row write failure category.
// Callers map the reason to an HTTP status instead of parsing the message.
type RowWriteErrorReason string

const (
	// RowWriteInvalidResource reports a resource without a usable source table or schema.
	RowWriteInvalidResource RowWriteErrorReason = "invalid_resource"
	// RowWritePrimaryKeyUnavailable reports that the resource exposes no primary key metadata.
	RowWritePrimaryKeyUnavailable RowWriteErrorReason = "primary_key_unavailable"
	// RowWriteUnknownField reports a field absent from the resource schema.
	RowWriteUnknownField RowWriteErrorReason = "unknown_field"
	// RowWriteImmutableField reports a primary key field supplied in a patch.
	RowWriteImmutableField RowWriteErrorReason = "immutable_field"
	// RowWriteIdentityIncomplete reports an identity missing a primary key field.
	RowWriteIdentityIncomplete RowWriteErrorReason = "identity_incomplete"
	// RowWriteIdentityNonKey reports a non-primary-key field supplied in an identity.
	RowWriteIdentityNonKey RowWriteErrorReason = "identity_non_key"
	// RowWriteEmptyPatch reports an update without any field to change.
	RowWriteEmptyPatch RowWriteErrorReason = "empty_patch"
	// RowWriteEmptyValues reports an insert without any value to write.
	RowWriteEmptyValues RowWriteErrorReason = "empty_values"
	// RowWriteInvalidValue reports a value that cannot be converted for the field type.
	RowWriteInvalidValue RowWriteErrorReason = "invalid_value"
	// RowWriteRequiredColumnMissing reports a NOT NULL column without default value.
	RowWriteRequiredColumnMissing RowWriteErrorReason = "required_column_missing"
)

// RowWriteError reports a row write rejected before or by the source.
// Field and Reason carry machine-readable metadata; Cause keeps the driver failure.
type RowWriteError struct {
	Reason RowWriteErrorReason
	Field  string
	Cause  error
}

// NewRowWriteError preserves the reason and source failure for diagnostics.
func NewRowWriteError(reason RowWriteErrorReason, field string, cause error) *RowWriteError {
	return &RowWriteError{Reason: reason, Field: field, Cause: cause}
}

func (e *RowWriteError) Error() string {
	msg := "row write rejected: " + string(e.Reason)
	if e.Field != "" {
		msg += fmt.Sprintf(" (field %q)", e.Field)
	}
	if e.Cause != nil {
		msg += fmt.Sprintf(": %v", e.Cause)
	}
	return msg
}

func (e *RowWriteError) Unwrap() error { return e.Cause }

// SourceMemoryLimitError 表示源数据库达到内存限制，原始错误仅通过错误链保留。
type SourceMemoryLimitError struct{ Cause error }

// NewSourceMemoryLimitError 将连接器识别到的源端内存限制转换为公共错误类型。
func NewSourceMemoryLimitError(cause error) *SourceMemoryLimitError {
	return &SourceMemoryLimitError{Cause: cause}
}

func (e *SourceMemoryLimitError) Error() string { return "source memory limit exceeded" }
func (e *SourceMemoryLimitError) Unwrap() error { return e.Cause }

// SourceQueryInvalidParameterReason identifies a client-safe source query failure category.
type SourceQueryInvalidParameterReason string

const SourceQueryInvalidParameterUnknownColumn SourceQueryInvalidParameterReason = "unknown_column"

// SourceQueryInvalidParameterError reports a source query rejected for invalid input.
// Connectors preserve the driver failure for diagnostics; callers decide the HTTP response.
type SourceQueryInvalidParameterError struct {
	Reason SourceQueryInvalidParameterReason
	Cause  error
}

// NewSourceQueryInvalidParameterError preserves the failure and its reason.
func NewSourceQueryInvalidParameterError(reason SourceQueryInvalidParameterReason, cause error) *SourceQueryInvalidParameterError {
	return &SourceQueryInvalidParameterError{Reason: reason, Cause: cause}
}

func (e *SourceQueryInvalidParameterError) Error() string {
	if e.Cause == nil {
		return "source query invalid parameter"
	}
	return fmt.Sprintf("source query invalid parameter: %v", e.Cause)
}
func (e *SourceQueryInvalidParameterError) Unwrap() error { return e.Cause }

// CatalogDDLErrorReason identifies a caller-safe DDL rejection category.
// Callers map the reason to an HTTP status instead of parsing the message.
type CatalogDDLErrorReason string

const (
	// CatalogDDLInvalidNamespace reports a malformed or empty namespace.
	CatalogDDLInvalidNamespace CatalogDDLErrorReason = "invalid_namespace"
	// CatalogDDLInvalidTable reports a malformed or empty table name.
	CatalogDDLInvalidTable CatalogDDLErrorReason = "invalid_table"
	// CatalogDDLInvalidColumn reports a malformed column definition.
	CatalogDDLInvalidColumn CatalogDDLErrorReason = "invalid_column"
	// CatalogDDLUnsupportedType reports a type outside the DDL whitelist.
	CatalogDDLUnsupportedType CatalogDDLErrorReason = "unsupported_type"
	// CatalogDDLConfirmMismatch reports a destructive request whose
	// confirm_name does not exactly match the target object.
	CatalogDDLConfirmMismatch CatalogDDLErrorReason = "confirm_mismatch"
	// CatalogDDLTargetNotAllowed reports a system namespace or a namespace
	// outside the connector's configured discovery scope.
	CatalogDDLTargetNotAllowed CatalogDDLErrorReason = "target_not_allowed"
	// CatalogDDLUnsupportedConnector reports a connector without DDL capability.
	CatalogDDLUnsupportedConnector CatalogDDLErrorReason = "unsupported_connector"
)

// CatalogDDLError reports a structured DDL request rejected before or by the
// source. Field, Object and Detail carry machine-readable context; Cause keeps
// the driver failure for diagnostics only.
type CatalogDDLError struct {
	Reason CatalogDDLErrorReason
	Object string
	Field  string
	Detail string
	Cause  error
}

// NewCatalogDDLError preserves the reason and source failure for diagnostics.
func NewCatalogDDLError(reason CatalogDDLErrorReason, object, field, detail string, cause error) *CatalogDDLError {
	return &CatalogDDLError{Reason: reason, Object: object, Field: field, Detail: detail, Cause: cause}
}

func (e *CatalogDDLError) Error() string {
	msg := "catalog DDL rejected: " + string(e.Reason)
	if e.Object != "" {
		msg += fmt.Sprintf(" (object %q)", e.Object)
	}
	if e.Field != "" {
		msg += fmt.Sprintf(" (field %q)", e.Field)
	}
	if e.Detail != "" {
		msg += ": " + e.Detail
	}
	if e.Cause != nil {
		msg += ": " + e.Cause.Error()
	}
	return msg
}

func (e *CatalogDDLError) Unwrap() error { return e.Cause }

// UnsupportedOperationError reports an unsupported operator with a caller-safe explanation.
type UnsupportedOperationError struct {
	Operation string
	Cause     error
}

// NewUnsupportedOperationError preserves the caller's explanation and original error chain.
// Cause must be safe for callers because Error includes its message.
func NewUnsupportedOperationError(operation string, cause error) *UnsupportedOperationError {
	return &UnsupportedOperationError{Operation: operation, Cause: cause}
}

func (e *UnsupportedOperationError) Error() string {
	msg := fmt.Sprintf("operation %s is not supported", e.Operation)
	if e.Cause != nil {
		msg += fmt.Sprintf(": %v", e.Cause)
	}
	return msg
}

func (e *UnsupportedOperationError) Unwrap() error { return e.Cause }

// ConditionBuildError identifies a caller-supplied condition that the query channel cannot represent.
type ConditionBuildError struct {
	Reason string
	Cause  error
}

// NewConditionBuildError formats a caller-safe condition failure.
func NewConditionBuildError(format string, args ...any) *ConditionBuildError {
	return &ConditionBuildError{Reason: fmt.Sprintf(format, args...)}
}

func (e *ConditionBuildError) Error() string { return e.Reason }
func (e *ConditionBuildError) Unwrap() error { return e.Cause }

// KeywordLimitError 表示精确查询值超过字段的 keyword 索引长度上限。
// 字段与上限独立保存，调用方无需解析错误文案。
type KeywordLimitError struct {
	Field string
	Limit int
	*ConditionBuildError
}

func NewKeywordLimitError(field string, limit int) *KeywordLimitError {
	return &KeywordLimitError{
		Field: field, Limit: limit,
		ConditionBuildError: NewConditionBuildError("value for field %s exceeds keyword ignore_above %d and cannot be compared exactly", field, limit),
	}
}

func (e *KeywordLimitError) Error() string { return e.ConditionBuildError.Error() }

func (e *KeywordLimitError) Unwrap() error { return e.ConditionBuildError }

// StoredConditionBuildError identifies a saved view condition that can no
// longer be compiled against the current source schema or index configuration.
type StoredConditionBuildError struct{ Cause error }

// NewStoredConditionBuildError preserves the failed saved condition's cause.
func NewStoredConditionBuildError(cause error) *StoredConditionBuildError {
	return &StoredConditionBuildError{Cause: cause}
}

func (e *StoredConditionBuildError) Error() string {
	if e.Cause == nil {
		return "stored view condition cannot be built"
	}
	return fmt.Sprintf("stored view condition cannot be built: %v", e.Cause)
}
func (e *StoredConditionBuildError) Unwrap() error { return e.Cause }

// OutputFieldErrorReason identifies a projection rejected before execution.
type OutputFieldErrorReason string

const (
	OutputFieldUnknown       OutputFieldErrorReason = "unknown_output_field"
	OutputFieldUnsupported   OutputFieldErrorReason = "unsupported_output_field"
	OutputFieldNoneQueryable OutputFieldErrorReason = "no_queryable_fields"
)

// OutputFieldError contains only public field names, never source SQL or driver errors.
type OutputFieldError struct {
	Reason OutputFieldErrorReason
	Field  string
}

// NewOutputFieldError identifies a field or channel capability rejected before execution.
func NewOutputFieldError(reason OutputFieldErrorReason, field string) *OutputFieldError {
	return &OutputFieldError{Reason: reason, Field: field}
}

func (e *OutputFieldError) Error() string {
	switch e.Reason {
	case OutputFieldUnknown:
		return fmt.Sprintf("unknown output field %q", e.Field)
	case OutputFieldUnsupported:
		return fmt.Sprintf("output field %q is not supported by this query channel", e.Field)
	default:
		return "resource schema has no queryable fields"
	}
}

// RequestSideQueryError returns the client-safe reason for an invalid query shape.
func RequestSideQueryError(err error) (string, bool) {
	var stored *StoredConditionBuildError
	if errors.As(err, &stored) {
		return "", false
	}
	var output *OutputFieldError
	if errors.As(err, &output) {
		return output.Error(), true
	}
	var invalidParameter *SourceQueryInvalidParameterError
	if errors.As(err, &invalidParameter) {
		if invalidParameter.Reason == SourceQueryInvalidParameterUnknownColumn {
			return "query references an unknown column", true
		}
		return "invalid source query parameter", true
	}
	var unsupported *UnsupportedOperationError
	if errors.As(err, &unsupported) {
		return unsupported.Error(), true
	}
	var build *ConditionBuildError
	if errors.As(err, &build) {
		return build.Error(), true
	}
	return "", false
}

// IndexCapabilitiesUnavailableError reports a failure to obtain index capabilities.
type IndexCapabilitiesUnavailableError struct{ Cause error }

// NewIndexCapabilitiesUnavailableError preserves the capability probe failure.
func NewIndexCapabilitiesUnavailableError(cause error) *IndexCapabilitiesUnavailableError {
	return &IndexCapabilitiesUnavailableError{Cause: cause}
}

func (e *IndexCapabilitiesUnavailableError) Error() string {
	return fmt.Sprintf("index capabilities unavailable: %v", e.Cause)
}
func (e *IndexCapabilitiesUnavailableError) Unwrap() error { return e.Cause }

// RawAggregationValidationError reports an aggregation that cannot be represented as resource data rows.
type RawAggregationValidationError struct {
	Path   string
	Reason string
	Cause  error
}

// NewRawAggregationValidationError identifies an invalid aggregation at a query path.
func NewRawAggregationValidationError(path, reason string) *RawAggregationValidationError {
	return &RawAggregationValidationError{Path: path, Reason: reason}
}

func (e *RawAggregationValidationError) Error() string {
	return fmt.Sprintf("invalid OpenSearch aggregation at %s: %s", e.Path, e.Reason)
}
func (e *RawAggregationValidationError) Unwrap() error { return e.Cause }

// ServerTimeZoneError 表示服务器时区配置错误，不属于调用方输入错误。
type ServerTimeZoneError struct{}

// NewServerTimeZoneError 创建不泄漏配置细节的服务时区错误。
func NewServerTimeZoneError() *ServerTimeZoneError { return &ServerTimeZoneError{} }
func (*ServerTimeZoneError) Error() string         { return "invalid server time zone configuration" }
