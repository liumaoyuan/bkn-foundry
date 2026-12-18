// Copyright openbkn.ai
//
// Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

package postgresql

import (
	"context"
	"regexp"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"

	"github.com/openbkn-ai/bkn-foundry/vega/vega-backend/server/interfaces"
)

func TestAddObjectColumns(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	connector := &PostgresqlConnector{db: db}
	add := func() error {
		return connector.AddObjectColumns(context.Background(), "app", "orders", []*interfaces.Property{{Name: "note", Type: interfaces.DataType_String}})
	}
	inspect := func(rows *sqlmock.Rows) {
		mock.ExpectQuery("SELECT a.attname").WithArgs("app", "orders").WillReturnRows(rows)
	}
	columns := []string{"name", "type", "constrained"}
	inspect(sqlmock.NewRows(columns).AddRow("id", "bigint", true))
	mock.ExpectExec(regexp.QuoteMeta("ALTER TABLE \"app\".\"orders\" ADD COLUMN \"note\" VARCHAR(255) NULL")).WillReturnResult(sqlmock.NewResult(0, 0))
	require.NoError(t, add())

	// A retry must not add the column again or accept an incompatible column.
	inspect(sqlmock.NewRows(columns).AddRow("note", "character varying(255)", false))
	require.NoError(t, add())
	inspect(sqlmock.NewRows(columns).AddRow("note", "integer", false))
	require.ErrorContains(t, add(), "incompatible existing column")
	require.NoError(t, mock.ExpectationsWereMet())
}
