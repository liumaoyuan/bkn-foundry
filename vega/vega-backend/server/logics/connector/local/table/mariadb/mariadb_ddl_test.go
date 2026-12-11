// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package mariadb

import (
	"context"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/openbkn-ai/bkn-foundry/vega/vega-backend/server/interfaces"
)

func newDDLTestConnector(t *testing.T, databases []string) (*MariaDBConnector, sqlmock.Sqlmock) {
	t.Helper()
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	return &MariaDBConnector{db: db, connected: true, config: &mariadbConfig{Databases: databases}}, mock
}

func requireDDLReason(t *testing.T, err error, reason interfaces.CatalogDDLErrorReason) {
	t.Helper()
	var ddlErr *interfaces.CatalogDDLError
	require.ErrorAs(t, err, &ddlErr)
	assert.Equal(t, reason, ddlErr.Reason)
}

func stringPtr(value string) *string { return &value }

func TestMariaDBConnectorCreateTable(t *testing.T) {
	ctx := context.Background()

	t.Run("renders controlled DDL with escaped literals", func(t *testing.T) {
		connector, mock := newDDLTestConnector(t, nil)
		mock.ExpectExec("CREATE TABLE IF NOT EXISTS `shop`.`orders` ( " +
			"`id` BIGINT NOT NULL AUTO_INCREMENT, " +
			"`amount` DECIMAL(12,2), " +
			"`title` VARCHAR(255) DEFAULT 'it''s', " +
			"PRIMARY KEY (`id`) ) DEFAULT CHARSET=utf8mb4 COMMENT='订单'").
			WillReturnResult(sqlmock.NewResult(0, 0))

		err := connector.CreateTable(ctx, &interfaces.DDLTableDefinition{
			Namespace: "shop",
			Name:      "orders",
			Comment:   "订单",
			Columns: []*interfaces.DDLColumnDefinition{
				{Name: "id", Type: interfaces.DataType_LargeInteger, PrimaryKey: true, AutoIncrement: true},
				{Name: "amount", Type: interfaces.DataType_Decimal, Precision: 12, Scale: 2, Nullable: true},
				{Name: "title", Type: interfaces.DataType_String, Length: 255, Nullable: true,
					DefaultValue: stringPtr("it's")},
			},
		}, true)
		require.NoError(t, err)
	})

	t.Run("auto_increment column leads the primary key", func(t *testing.T) {
		connector, mock := newDDLTestConnector(t, nil)
		mock.ExpectExec("CREATE TABLE `shop`.`items` ( " +
			"`code` VARCHAR(10) NOT NULL, " +
			"`id` BIGINT NOT NULL AUTO_INCREMENT, " +
			"PRIMARY KEY (`id`, `code`) ) DEFAULT CHARSET=utf8mb4").
			WillReturnResult(sqlmock.NewResult(0, 0))

		err := connector.CreateTable(ctx, &interfaces.DDLTableDefinition{
			Namespace: "shop",
			Name:      "items",
			Columns: []*interfaces.DDLColumnDefinition{
				{Name: "code", Type: interfaces.DataType_String, Length: 10, PrimaryKey: true},
				{Name: "id", Type: interfaces.DataType_LargeInteger, PrimaryKey: true, AutoIncrement: true},
			},
		}, false)
		require.NoError(t, err)
	})

	t.Run("normalizes temporal defaults for the column type", func(t *testing.T) {
		connector, mock := newDDLTestConnector(t, nil)
		mock.ExpectExec("CREATE TABLE `shop`.`events` ( " +
			"`created_at` TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP, " +
			"`day` DATE NOT NULL DEFAULT CURRENT_DATE ) DEFAULT CHARSET=utf8mb4").
			WillReturnResult(sqlmock.NewResult(0, 0))

		err := connector.CreateTable(ctx, &interfaces.DDLTableDefinition{
			Namespace: "shop",
			Name:      "events",
			Columns: []*interfaces.DDLColumnDefinition{
				{Name: "created_at", Type: interfaces.DataType_Timestamp,
					DefaultValue: stringPtr("now()")},
				{Name: "day", Type: interfaces.DataType_Date,
					DefaultValue: stringPtr("CURRENT_DATE()")},
			},
		}, false)
		require.NoError(t, err)
	})

	t.Run("rejects temporal default on a non-temporal column", func(t *testing.T) {
		connector, _ := newDDLTestConnector(t, nil)

		err := connector.CreateTable(ctx, &interfaces.DDLTableDefinition{
			Namespace: "shop",
			Name:      "events",
			Columns: []*interfaces.DDLColumnDefinition{
				{Name: "title", Type: interfaces.DataType_String, Length: 10, Nullable: true,
					DefaultValue: stringPtr("CURRENT_TIMESTAMP")},
			},
		}, false)
		requireDDLReason(t, err, interfaces.CatalogDDLInvalidColumn)
	})

	t.Run("rejects text defaults that MariaDB cannot apply", func(t *testing.T) {
		connector, _ := newDDLTestConnector(t, nil)

		err := connector.CreateTable(ctx, &interfaces.DDLTableDefinition{
			Namespace: "shop",
			Name:      "notes",
			Columns: []*interfaces.DDLColumnDefinition{
				{Name: "body", Type: interfaces.DataType_Text, Nullable: true,
					DefaultValue: stringPtr("hello")},
			},
		}, false)
		requireDDLReason(t, err, interfaces.CatalogDDLInvalidColumn)
	})

	t.Run("maps privilege errors to typed refusal", func(t *testing.T) {
		connector, mock := newDDLTestConnector(t, nil)
		mock.ExpectExec("CREATE TABLE `shop`.`orders` ( `id` INT NOT NULL ) DEFAULT CHARSET=utf8mb4").
			WillReturnError(&mysql.MySQLError{Number: 1142, Message: "CREATE denied for 'app'@'10.0.0.1'"})

		err := connector.CreateTable(ctx, &interfaces.DDLTableDefinition{
			Namespace: "shop",
			Name:      "orders",
			Columns: []*interfaces.DDLColumnDefinition{
				{Name: "id", Type: interfaces.DataType_Integer},
			},
		}, false)
		var forbidden *interfaces.SourceForbiddenError
		require.ErrorAs(t, err, &forbidden)
		assert.Contains(t, forbidden.Detail, "1142")
		assert.NotContains(t, forbidden.Detail, "10.0.0.1")
	})
}

func TestMariaDBConnectorNamespaceDDL(t *testing.T) {
	ctx := context.Background()

	t.Run("creates and drops an unscoped database", func(t *testing.T) {
		connector, mock := newDDLTestConnector(t, nil)
		mock.ExpectExec("CREATE DATABASE IF NOT EXISTS `shop` DEFAULT CHARACTER SET utf8mb4").
			WillReturnResult(sqlmock.NewResult(0, 0))
		mock.ExpectExec("DROP DATABASE `shop`").WillReturnResult(sqlmock.NewResult(0, 0))

		require.NoError(t, connector.CreateNamespace(ctx, "shop", true))
		require.NoError(t, connector.DropNamespace(ctx, "shop"))
	})

	t.Run("rejects system databases", func(t *testing.T) {
		connector, _ := newDDLTestConnector(t, nil)

		err := connector.DropNamespace(ctx, "mysql")
		requireDDLReason(t, err, interfaces.CatalogDDLTargetNotAllowed)
	})

	t.Run("rejects namespace DDL when a database scope is configured", func(t *testing.T) {
		connector, _ := newDDLTestConnector(t, []string{"shop"})

		err := connector.CreateNamespace(ctx, "shop", false)
		requireDDLReason(t, err, interfaces.CatalogDDLTargetNotAllowed)
	})

	t.Run("rejects tables outside the configured scope", func(t *testing.T) {
		connector, _ := newDDLTestConnector(t, []string{"shop"})

		err := connector.DropTable(ctx, "warehouse", "orders")
		requireDDLReason(t, err, interfaces.CatalogDDLTargetNotAllowed)
	})
}

func TestMariaDBConnectorAddColumn(t *testing.T) {
	connector, mock := newDDLTestConnector(t, nil)
	mock.ExpectExec("ALTER TABLE `shop`.`orders` ADD COLUMN `note` VARCHAR(64) NOT NULL DEFAULT 'n/a' COMMENT '备注'").
		WillReturnResult(sqlmock.NewResult(0, 0))

	err := connector.AddColumn(context.Background(), "shop", "orders",
		&interfaces.DDLColumnDefinition{
			Name: "note", Type: interfaces.DataType_String, Length: 64,
			DefaultValue: stringPtr("n/a"), Comment: "备注",
		})
	require.NoError(t, err)
}

func TestMariaDBConnectorDDLRequiresConnection(t *testing.T) {
	connector := &MariaDBConnector{config: &mariadbConfig{}, connectorType: interfaces.ConnectorTypeMySQL}
	err := connector.DropTable(context.Background(), "shop", "orders")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "not connected")
}
