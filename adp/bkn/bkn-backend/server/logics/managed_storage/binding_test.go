// Copyright openbkn.ai
//
// Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

package managed_storage

import (
	"context"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"

	i "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/logics"
)

func storageMock(t *testing.T) sqlmock.Sqlmock {
	t.Helper()
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	old := logics.DB
	logics.DB = db
	t.Cleanup(func() {
		logics.DB = old
		_ = db.Close()
	})
	return mock
}

func TestClaimRejectsDuplicateAndRecreatedNetworkBeforeDDL(t *testing.T) {
	mock := storageMock(t)
	for _, created := range []int64{1, 2} {
		mock.ExpectBegin()
		mock.ExpectQuery("SELECT f_create_time FROM t_knowledge_network .* FOR UPDATE").
			WithArgs("kn", "main").WillReturnRows(sqlmock.NewRows([]string{"created"}).AddRow(created))
		if created == 1 {
			mock.ExpectQuery("SELECT COUNT.*FROM t_bkn_storage_item").
				WithArgs("generation", "object", "order").WillReturnRows(sqlmock.NewRows([]string{"n"}).AddRow(1))
		}
		mock.ExpectRollback()
		err := claimTable(context.Background(), "kn", "main", Target{Created: 1, Generation: "generation"},
			table{kind: "object", model: "order"}, nil)
		require.Error(t, err)
	}
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestRefreshCoalescesActiveIndexAndSkipsHealthyUntrackedTable(t *testing.T) {
	mock := storageMock(t)
	ctx := context.WithValue(context.Background(), i.ACCOUNT_INFO_KEY, i.AccountInfo{ID: "caller", Type: "user"})
	for _, active := range []bool{true, false} {
		mock.ExpectExec("UPDATE t_bkn_storage_item").
			WithArgs("caller", "user", "r", "kn", "main", "object", "order", active).
			WillReturnResult(sqlmock.NewResult(0, 0))
		rows := sqlmock.NewRows([]string{"f_state"})
		if active {
			rows.AddRow("building")
		}
		mock.ExpectQuery("SELECT f_state FROM t_bkn_storage_item").
			WithArgs("r", "kn", "main", "object", "order").WillReturnRows(rows)
		queued, err := RefreshIndex(ctx, "kn", "main", "object", "order", "r", active)
		require.NoError(t, err)
		require.Equal(t, active, queued)
	}
	require.NoError(t, mock.ExpectationsWereMet())
}
