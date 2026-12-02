// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package errors

// Rule error codes.
const (
	// 400
	BknBackend_Rule_Duplicated_IDInFile     = "BknBackend.Rule.Duplicated.IDInFile"
	BknBackend_Rule_Duplicated_Name         = "BknBackend.Rule.Duplicated.Name"
	BknBackend_Rule_InvalidParameter        = "BknBackend.Rule.InvalidParameter"
	BknBackend_Rule_RuleIDExisted           = "BknBackend.Rule.RuleIDExisted"
	BknBackend_Rule_RuleNameExisted         = "BknBackend.Rule.RuleNameExisted"
	BknBackend_Rule_RuleNotEnabled          = "BknBackend.Rule.RuleNotEnabled"
	BknBackend_Rule_ObjectTypeNotFound      = "BknBackend.Rule.ObjectTypeNotFound"
	BknBackend_Rule_ObjectTypeIndexNotFound = "BknBackend.Rule.ObjectTypeIndexNotFound"
	BknBackend_Rule_ConditionInvalid        = "BknBackend.Rule.ConditionInvalid"
	BknBackend_Rule_InvalidAlertStatus      = "BknBackend.Rule.InvalidAlertStatus"
	BknBackend_Rule_NullParameter_Name      = "BknBackend.Rule.NullParameter.Name"
	BknBackend_Rule_LengthExceeded_Name     = "BknBackend.Rule.LengthExceeded.Name"

	// 404
	BknBackend_Rule_RuleNotFound  = "BknBackend.Rule.RuleNotFound"
	BknBackend_Rule_AlertNotFound = "BknBackend.Rule.AlertNotFound"

	// 500
	BknBackend_Rule_InternalError                         = "BknBackend.Rule.InternalError"
	BknBackend_Rule_InternalError_CheckRuleIfExistFailed  = "BknBackend.Rule.InternalError.CheckRuleIfExistFailed"
	BknBackend_Rule_InternalError_GetRulesByIDsFailed     = "BknBackend.Rule.InternalError.GetRulesByIDsFailed"
	BknBackend_Rule_InternalError_EvaluateFailed          = "BknBackend.Rule.InternalError.EvaluateFailed"
	BknBackend_Rule_InternalError_ExecuteFailed           = "BknBackend.Rule.InternalError.ExecuteFailed"
	BknBackend_Rule_InternalError_GetRuleExecutionsFailed = "BknBackend.Rule.InternalError.GetRuleExecutionsFailed"
	BknBackend_Rule_InternalError_GetRuleAlertsFailed     = "BknBackend.Rule.InternalError.GetRuleAlertsFailed"
	BknBackend_Rule_InternalError_UpdateRuleAlertFailed   = "BknBackend.Rule.InternalError.UpdateRuleAlertFailed"
)

var (
	RuleErrCodeList = []string{
		BknBackend_Rule_Duplicated_IDInFile,
		BknBackend_Rule_Duplicated_Name,
		BknBackend_Rule_InvalidParameter,
		BknBackend_Rule_RuleIDExisted,
		BknBackend_Rule_RuleNameExisted,
		BknBackend_Rule_RuleNotEnabled,
		BknBackend_Rule_ObjectTypeNotFound,
		BknBackend_Rule_ObjectTypeIndexNotFound,
		BknBackend_Rule_ConditionInvalid,
		BknBackend_Rule_InvalidAlertStatus,
		BknBackend_Rule_NullParameter_Name,
		BknBackend_Rule_LengthExceeded_Name,
		BknBackend_Rule_RuleNotFound,
		BknBackend_Rule_AlertNotFound,
		BknBackend_Rule_InternalError,
		BknBackend_Rule_InternalError_CheckRuleIfExistFailed,
		BknBackend_Rule_InternalError_GetRulesByIDsFailed,
		BknBackend_Rule_InternalError_EvaluateFailed,
		BknBackend_Rule_InternalError_ExecuteFailed,
		BknBackend_Rule_InternalError_GetRuleExecutionsFailed,
		BknBackend_Rule_InternalError_GetRuleAlertsFailed,
		BknBackend_Rule_InternalError_UpdateRuleAlertFailed,
	}
)
