// Copyright openbkn.ai
//
// Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

package postgresql

import (
	"context"
	"errors"
	"regexp"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"

	"github.com/openbkn-ai/bkn-foundry/vega/vega-backend/server/interfaces"
)

func TestRollbackWhenColumnCommentFails(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	mock.ExpectBegin()
	mock.ExpectExec(regexp.QuoteMeta(`CREATE TABLE "demo"."orders" ("name" VARCHAR(255))`)).WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec(regexp.QuoteMeta(`COMMENT ON TABLE "demo"."orders" IS 'User''s table'`)).WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec(regexp.QuoteMeta(`COMMENT ON COLUMN "demo"."orders"."name" IS '姓名'`)).WillReturnError(errors.New("comment failed"))
	mock.ExpectRollback()
	c := &PostgresqlConnector{db: db}
	err = c.CreateObjectTable(context.Background(), "demo", "orders", []*interfaces.Property{
		{Name: "name", DisplayName: "姓名", Type: interfaces.DataType_String},
	}, nil, "User's table")
	require.Error(t, err)
	require.NoError(t, mock.ExpectationsWereMet())
}
