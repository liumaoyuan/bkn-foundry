// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package mariadb

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/openbkn-ai/bkn-foundry/vega/vega-backend/server/interfaces"
)

func newRowWriteTestConnector(t *testing.T) (*MariaDBConnector, sqlmock.Sqlmock) {
	t.Helper()
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	return &MariaDBConnector{db: db, connected: true}, mock
}

func rowWriteTestResource() *interfaces.Resource {
	return &interfaces.Resource{
		ID:               "res1",
		Category:         interfaces.ResourceCategoryTable,
		SourceIdentifier: "`sales`.`orders`",
		SchemaDefinition: []*interfaces.Property{
			{Name: "id", OriginalName: "id", Type: interfaces.DataType_Integer},
			{Name: "kind", OriginalName: "kind", Type: interfaces.DataType_String},
			{Name: "amount", OriginalName: "amount", Type: interfaces.DataType_Decimal},
		},
		SourceMetadata: map[string]any{
			"primary_keys": []any{"id"},
		},
	}
}

func requireRowWriteReason(t *testing.T, err error, reason interfaces.RowWriteErrorReason) {
	t.Helper()
	require.Error(t, err)
	var rowErr *interfaces.RowWriteError
	require.True(t, errors.As(err, &rowErr), "expected RowWriteError, got %T", err)
	assert.Equal(t, reason, rowErr.Reason)
}

func TestMariaDBConnectorUpdateRow(t *testing.T) {
	ctx := context.Background()

	t.Run("updates one row from the complete primary key", func(t *testing.T) {
		connector, mock := newRowWriteTestConnector(t)
		mock.ExpectExec("UPDATE `sales`.`orders` SET `kind` = ? WHERE `id` = ?").
			WithArgs("test", int64(7)).
			WillReturnResult(sqlmock.NewResult(0, 1))

		affected, err := connector.UpdateRow(ctx, rowWriteTestResource(),
			map[string]any{"id": json.Number("7")}, map[string]any{"kind": "test"})

		require.NoError(t, err)
		assert.Equal(t, int64(1), affected)
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("preserves decimal precision as text", func(t *testing.T) {
		connector, mock := newRowWriteTestConnector(t)
		mock.ExpectExec("UPDATE `sales`.`orders` SET `amount` = ? WHERE `id` = ?").
			WithArgs("12.340", int64(7)).
			WillReturnResult(sqlmock.NewResult(0, 1))

		_, err := connector.UpdateRow(ctx, rowWriteTestResource(),
			map[string]any{"id": 7}, map[string]any{"amount": json.Number("12.340")})

		require.NoError(t, err)
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("returns zero affected rows without treating it as success", func(t *testing.T) {
		connector, mock := newRowWriteTestConnector(t)
		mock.ExpectExec("UPDATE `sales`.`orders` SET `kind` = ? WHERE `id` = ?").
			WithArgs("test", int64(7)).
			WillReturnResult(sqlmock.NewResult(0, 0))

		affected, err := connector.UpdateRow(ctx, rowWriteTestResource(),
			map[string]any{"id": 7}, map[string]any{"kind": "test"})

		require.NoError(t, err)
		assert.Zero(t, affected)
	})

	t.Run("rejects a primary key patch without SQL", func(t *testing.T) {
		connector, mock := newRowWriteTestConnector(t)

		_, err := connector.UpdateRow(ctx, rowWriteTestResource(),
			map[string]any{"id": 7}, map[string]any{"id": 8})

		requireRowWriteReason(t, err, interfaces.RowWriteImmutableField)
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("rejects an undeclared field without SQL", func(t *testing.T) {
		connector, mock := newRowWriteTestConnector(t)

		_, err := connector.UpdateRow(ctx, rowWriteTestResource(),
			map[string]any{"id": 7}, map[string]any{"missing": "x"})

		requireRowWriteReason(t, err, interfaces.RowWriteUnknownField)
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("rejects an incomplete identity without SQL", func(t *testing.T) {
		connector, mock := newRowWriteTestConnector(t)

		_, err := connector.UpdateRow(ctx, rowWriteTestResource(),
			map[string]any{}, map[string]any{"kind": "test"})

		requireRowWriteReason(t, err, interfaces.RowWriteIdentityIncomplete)
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("rejects a null primary key value without SQL", func(t *testing.T) {
		connector, mock := newRowWriteTestConnector(t)

		_, err := connector.UpdateRow(ctx, rowWriteTestResource(),
			map[string]any{"id": nil}, map[string]any{"kind": "test"})

		requireRowWriteReason(t, err, interfaces.RowWriteIdentityIncomplete)
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("rejects a non-key identity field without SQL", func(t *testing.T) {
		connector, mock := newRowWriteTestConnector(t)

		_, err := connector.UpdateRow(ctx, rowWriteTestResource(),
			map[string]any{"id": 7, "kind": "ship"}, map[string]any{"kind": "test"})

		requireRowWriteReason(t, err, interfaces.RowWriteIdentityNonKey)
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("rejects an empty patch without SQL", func(t *testing.T) {
		connector, mock := newRowWriteTestConnector(t)

		_, err := connector.UpdateRow(ctx, rowWriteTestResource(),
			map[string]any{"id": 7}, map[string]any{})

		requireRowWriteReason(t, err, interfaces.RowWriteEmptyPatch)
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("classifies a privilege refusal without exposing driver text", func(t *testing.T) {
		connector, mock := newRowWriteTestConnector(t)
		cause := &mysql.MySQLError{Number: 1142, Message: "UPDATE command denied to user 'app'@'10.0.0.1' for table 'orders'"}
		mock.ExpectExec("UPDATE `sales`.`orders` SET `kind` = ? WHERE `id` = ?").
			WithArgs("test", int64(7)).
			WillReturnError(cause)

		_, err := connector.UpdateRow(ctx, rowWriteTestResource(),
			map[string]any{"id": 7}, map[string]any{"kind": "test"})

		var forbidden *interfaces.SourceForbiddenError
		require.ErrorAs(t, err, &forbidden)
		assert.Equal(t, "write privilege denied (source error 1142)", forbidden.Detail)
		assert.ErrorIs(t, err, cause)
		assert.NotContains(t, err.Error(), "10.0.0.1")
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("accepts build key configuration before source metadata", func(t *testing.T) {
		connector, mock := newRowWriteTestConnector(t)
		resource := rowWriteTestResource()
		resource.SourceMetadata = nil
		resource.IndexConfig = &interfaces.ResourceIndexConfig{PrimaryKeyFields: []string{"id"}}
		mock.ExpectExec("UPDATE `sales`.`orders` SET `kind` = ? WHERE `id` = ?").
			WithArgs("test", int64(7)).
			WillReturnResult(sqlmock.NewResult(0, 1))

		_, err := connector.UpdateRow(ctx, resource,
			map[string]any{"id": 7}, map[string]any{"kind": "test"})

		require.NoError(t, err)
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("accepts string primary key metadata", func(t *testing.T) {
		connector, mock := newRowWriteTestConnector(t)
		resource := rowWriteTestResource()
		resource.SourceMetadata = map[string]any{"primary_keys": []string{"id"}}
		mock.ExpectExec("UPDATE `sales`.`orders` SET `kind` = ? WHERE `id` = ?").
			WithArgs("test", int64(7)).
			WillReturnResult(sqlmock.NewResult(0, 1))

		_, err := connector.UpdateRow(ctx, resource,
			map[string]any{"id": 7}, map[string]any{"kind": "test"})

		require.NoError(t, err)
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("rejects writes without primary key metadata and emits no SQL", func(t *testing.T) {
		connector, mock := newRowWriteTestConnector(t)
		resource := rowWriteTestResource()
		resource.SourceMetadata = nil

		_, err := connector.UpdateRow(ctx, resource,
			map[string]any{"id": 7}, map[string]any{"kind": "test"})

		requireRowWriteReason(t, err, interfaces.RowWritePrimaryKeyUnavailable)
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("rejects writes without a source identifier", func(t *testing.T) {
		connector, mock := newRowWriteTestConnector(t)
		resource := rowWriteTestResource()
		resource.SourceIdentifier = ""

		_, err := connector.UpdateRow(ctx, resource,
			map[string]any{"id": 7}, map[string]any{"kind": "test"})

		requireRowWriteReason(t, err, interfaces.RowWriteInvalidResource)
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("rejects a value that does not match the field type", func(t *testing.T) {
		connector, mock := newRowWriteTestConnector(t)

		_, err := connector.UpdateRow(ctx, rowWriteTestResource(),
			map[string]any{"id": 7}, map[string]any{"kind": 42})

		requireRowWriteReason(t, err, interfaces.RowWriteInvalidValue)
		require.NoError(t, mock.ExpectationsWereMet())
	})
}

func TestMariaDBConnectorInsertRow(t *testing.T) {
	ctx := context.Background()

	t.Run("inserts explicit values in sorted column order", func(t *testing.T) {
		connector, mock := newRowWriteTestConnector(t)
		mock.ExpectExec("INSERT INTO `sales`.`orders` (`id`,`kind`) VALUES (?,?)").
			WithArgs(int64(7), "ship").
			WillReturnResult(sqlmock.NewResult(7, 1))

		identity, err := connector.InsertRow(ctx, rowWriteTestResource(),
			map[string]any{"id": json.Number("7"), "kind": "ship"})

		require.NoError(t, err)
		assert.Equal(t, map[string]any{"id": int64(7)}, identity)
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("returns the driver generated primary key", func(t *testing.T) {
		connector, mock := newRowWriteTestConnector(t)
		mock.ExpectExec("INSERT INTO `sales`.`orders` (`kind`) VALUES (?)").
			WithArgs("ship").
			WillReturnResult(sqlmock.NewResult(42, 1))

		identity, err := connector.InsertRow(ctx, rowWriteTestResource(),
			map[string]any{"kind": "ship"})

		require.NoError(t, err)
		assert.Equal(t, map[string]any{"id": int64(42)}, identity)
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("returns the provided primary key when the driver does not", func(t *testing.T) {
		connector, mock := newRowWriteTestConnector(t)
		mock.ExpectExec("INSERT INTO `sales`.`orders` (`id`,`kind`) VALUES (?,?)").
			WithArgs(int64(7), "ship").
			WillReturnResult(sqlmock.NewResult(0, 1))

		identity, err := connector.InsertRow(ctx, rowWriteTestResource(),
			map[string]any{"id": 7, "kind": "ship"})

		require.NoError(t, err)
		assert.Equal(t, map[string]any{"id": int64(7)}, identity)
	})

	t.Run("rejects empty values without SQL", func(t *testing.T) {
		connector, mock := newRowWriteTestConnector(t)

		_, err := connector.InsertRow(ctx, rowWriteTestResource(), map[string]any{})

		requireRowWriteReason(t, err, interfaces.RowWriteEmptyValues)
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("rejects an undeclared field without SQL", func(t *testing.T) {
		connector, mock := newRowWriteTestConnector(t)

		_, err := connector.InsertRow(ctx, rowWriteTestResource(),
			map[string]any{"missing": "x"})

		requireRowWriteReason(t, err, interfaces.RowWriteUnknownField)
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("rejects writes without primary key metadata and emits no SQL", func(t *testing.T) {
		connector, mock := newRowWriteTestConnector(t)
		resource := rowWriteTestResource()
		resource.SourceMetadata = nil

		_, err := connector.InsertRow(ctx, resource, map[string]any{"kind": "ship"})

		requireRowWriteReason(t, err, interfaces.RowWritePrimaryKeyUnavailable)
		require.NoError(t, mock.ExpectationsWereMet())
	})
}

func TestMariaDBConnectorDeleteRow(t *testing.T) {
	ctx := context.Background()

	t.Run("deletes one row from the complete primary key", func(t *testing.T) {
		connector, mock := newRowWriteTestConnector(t)
		mock.ExpectExec("DELETE FROM `sales`.`orders` WHERE `id` = ?").
			WithArgs(int64(7)).
			WillReturnResult(sqlmock.NewResult(0, 1))

		affected, err := connector.DeleteRow(ctx, rowWriteTestResource(),
			map[string]any{"id": 7})

		require.NoError(t, err)
		assert.Equal(t, int64(1), affected)
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("rejects an incomplete identity without SQL", func(t *testing.T) {
		connector, mock := newRowWriteTestConnector(t)

		_, err := connector.DeleteRow(ctx, rowWriteTestResource(), map[string]any{})

		requireRowWriteReason(t, err, interfaces.RowWriteIdentityIncomplete)
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("rejects a non-key identity field without SQL", func(t *testing.T) {
		connector, mock := newRowWriteTestConnector(t)

		_, err := connector.DeleteRow(ctx, rowWriteTestResource(),
			map[string]any{"id": 7, "kind": "ship"})

		requireRowWriteReason(t, err, interfaces.RowWriteIdentityNonKey)
		require.NoError(t, mock.ExpectationsWereMet())
	})
}

func TestNormalizeRowValue(t *testing.T) {
	t.Run("converts json numbers by declared type", func(t *testing.T) {
		value, err := normalizeRowValue(&interfaces.Property{Name: "id", Type: interfaces.DataType_Integer}, json.Number("7"))
		require.NoError(t, err)
		assert.Equal(t, int64(7), value)

		value, err = normalizeRowValue(&interfaces.Property{Name: "ratio", Type: interfaces.DataType_Float}, json.Number("1.5"))
		require.NoError(t, err)
		assert.Equal(t, 1.5, value)

		value, err = normalizeRowValue(&interfaces.Property{Name: "enabled", Type: interfaces.DataType_Boolean}, json.Number("1"))
		require.NoError(t, err)
		assert.Equal(t, true, value)
	})

	t.Run("rejects fractional integers", func(t *testing.T) {
		_, err := normalizeRowValue(&interfaces.Property{Name: "id", Type: interfaces.DataType_Integer}, json.Number("7.5"))
		requireRowWriteReason(t, err, interfaces.RowWriteInvalidValue)
	})

	t.Run("rejects negative unsigned integers", func(t *testing.T) {
		_, err := normalizeRowValue(&interfaces.Property{Name: "id", Type: interfaces.DataType_UnsignedInteger}, json.Number("-1"))
		requireRowWriteReason(t, err, interfaces.RowWriteInvalidValue)
	})

	t.Run("encodes structured JSON values as text", func(t *testing.T) {
		value, err := normalizeRowValue(&interfaces.Property{Name: "meta", Type: interfaces.DataType_Json},
			map[string]any{"kind": "ship"})
		require.NoError(t, err)
		assert.JSONEq(t, `{"kind":"ship"}`, value.(string))
	})

	t.Run("rejects unsupported field types", func(t *testing.T) {
		_, err := normalizeRowValue(&interfaces.Property{Name: "embedding", Type: interfaces.DataType_Vector}, []float64{1, 2})
		requireRowWriteReason(t, err, interfaces.RowWriteInvalidValue)
	})
}
