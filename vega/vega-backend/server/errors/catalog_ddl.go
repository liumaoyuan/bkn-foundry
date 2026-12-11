// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

// Package errors Catalog DDL module error code
package errors

// Catalog DDL error code
const (
	// 400 Bad Request
	VegaBackend_CatalogDDL_InvalidParameter             = "VegaBackend.CatalogDDL.InvalidParameter"
	VegaBackend_CatalogDDL_InvalidParameter_Namespace   = "VegaBackend.CatalogDDL.InvalidParameter.Namespace"
	VegaBackend_CatalogDDL_InvalidParameter_Table       = "VegaBackend.CatalogDDL.InvalidParameter.Table"
	VegaBackend_CatalogDDL_InvalidParameter_Column      = "VegaBackend.CatalogDDL.InvalidParameter.Column"
	VegaBackend_CatalogDDL_InvalidParameter_Type        = "VegaBackend.CatalogDDL.InvalidParameter.Type"
	VegaBackend_CatalogDDL_InvalidParameter_ConfirmName = "VegaBackend.CatalogDDL.InvalidParameter.ConfirmName"
	VegaBackend_CatalogDDL_InvalidParameter_Target      = "VegaBackend.CatalogDDL.InvalidParameter.Target"
	VegaBackend_CatalogDDL_UnsupportedConnector         = "VegaBackend.CatalogDDL.UnsupportedConnector"

	// 403 Forbidden
	VegaBackend_CatalogDDL_SourceForbidden = "VegaBackend.CatalogDDL.SourceForbidden"

	// 500 Internal Server Error
	VegaBackend_CatalogDDL_InternalError = "VegaBackend.CatalogDDL.InternalError"
)

var CatalogDDLErrCodeList = []string{
	// 400 Bad Request
	VegaBackend_CatalogDDL_InvalidParameter,
	VegaBackend_CatalogDDL_InvalidParameter_Namespace,
	VegaBackend_CatalogDDL_InvalidParameter_Table,
	VegaBackend_CatalogDDL_InvalidParameter_Column,
	VegaBackend_CatalogDDL_InvalidParameter_Type,
	VegaBackend_CatalogDDL_InvalidParameter_ConfirmName,
	VegaBackend_CatalogDDL_InvalidParameter_Target,
	VegaBackend_CatalogDDL_UnsupportedConnector,

	// 403 Forbidden
	VegaBackend_CatalogDDL_SourceForbidden,

	// 500 Internal Server Error
	VegaBackend_CatalogDDL_InternalError,
}
