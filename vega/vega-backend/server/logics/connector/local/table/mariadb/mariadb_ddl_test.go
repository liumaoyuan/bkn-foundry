// Copyright openbkn.ai
//
// Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

package mariadb

import (
	"context"
	"regexp"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/openbkn-ai/bkn-foundry/vega/vega-backend/server/interfaces"
)

func TestManagedCommentsAreQuoted(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	c := &MariaDBConnector{db: db}
	statement := "CREATE TABLE `demo`.`orders` (`name` VARCHAR(255) COMMENT '姓名，O''Brien') COMMENT '履约｜对象类：客户'"
	mock.ExpectExec(regexp.QuoteMeta(statement)).WillReturnResult(sqlmock.NewResult(0, 0))
	err = c.CreateObjectTable(context.Background(), "demo", "orders", []*interfaces.Property{
		{Name: "name", DisplayName: "姓名", Description: "O'Brien", Type: interfaces.DataType_String},
	}, nil, "履约｜对象类：客户")
	if err != nil {
		t.Fatal(err)
	}
	if err = mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

func TestOnlyManagedClockUpdatesAutomatically(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	c := &MariaDBConnector{db: db}
	statement := "CREATE TABLE `demo`.`events` (`id` BIGINT, `event_time` DATETIME(6), `change_time` DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6), PRIMARY KEY (`id`))"
	mock.ExpectExec(regexp.QuoteMeta(statement)).WillReturnResult(sqlmock.NewResult(0, 0))
	err = c.CreateTable(context.Background(), "demo", "events", []*interfaces.Property{
		{Name: "id", Type: interfaces.DataType_Integer},
		{Name: "event_time", Type: interfaces.DataType_Datetime},
		{Name: "change_time", Type: interfaces.DataType_Datetime, ManagedClock: true},
	}, []string{"id"})
	if err != nil {
		t.Fatal(err)
	}
	if err = mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}
