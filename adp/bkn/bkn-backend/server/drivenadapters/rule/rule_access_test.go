// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package rule

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/openbkn-ai/bkn-foundry/comm-go/rest"
	. "github.com/smartystreets/goconvey/convey"

	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/common"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
)

var ruleTestCtx = rest.WithLanguage(context.Background(), rest.DefaultLanguage)

func MockNewRuleAccess(appSetting *common.AppSetting) (*ruleAccess, sqlmock.Sqlmock) {
	db, smock, _ := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	ra := &ruleAccess{
		appSetting: appSetting,
		db:         db,
	}
	return ra, smock
}

func addRuleRow(rows *sqlmock.Rows, id, name string) *sqlmock.Rows {
	return rows.AddRow(
		id, name, "test comment", `"tag1"`, "icon1", "color1",
		"kn1", "main", "ot1", "",
		"orders over 1000", `{"field":"amount","operation":">","value":1000}`,
		"alert", nil, nil, "", nil, "订单金额异常", "订单 {{amount}} 超过阈值", "high", "enabled", 1,
		"admin", "admin", int64(1735786555379),
		"admin", "admin", int64(1735786555379),
	)
}

func Test_RuleAccess_CheckRuleExistByID(t *testing.T) {
	Convey("test CheckRuleExistByID\n", t, func() {
		ra, smock := MockNewRuleAccess(&common.AppSetting{})
		sqlStr := fmt.Sprintf("SELECT f_name FROM %s WHERE f_kn_id = ? AND f_branch = ? AND f_id = ?", RULE_DEFINITION_TABLE_NAME)

		Convey("found\n", func() {
			smock.ExpectQuery(sqlStr).WithArgs("kn1", "main", "rule1").
				WillReturnRows(sqlmock.NewRows([]string{"f_name"}).AddRow("规则1"))
			name, exist, err := ra.CheckRuleExistByID(ruleTestCtx, "kn1", "main", "rule1")
			So(err, ShouldBeNil)
			So(exist, ShouldBeTrue)
			So(name, ShouldEqual, "规则1")
			So(smock.ExpectationsWereMet(), ShouldBeNil)
		})

		Convey("not found\n", func() {
			smock.ExpectQuery(sqlStr).WithArgs("kn1", "main", "rule1").
				WillReturnRows(sqlmock.NewRows(nil))
			_, exist, err := ra.CheckRuleExistByID(ruleTestCtx, "kn1", "main", "rule1")
			So(err, ShouldBeNil)
			So(exist, ShouldBeFalse)
		})

		Convey("db error\n", func() {
			smock.ExpectQuery(sqlStr).WithArgs("kn1", "main", "rule1").
				WillReturnError(errors.New("db error"))
			_, _, err := ra.CheckRuleExistByID(ruleTestCtx, "kn1", "main", "rule1")
			So(err, ShouldNotBeNil)
		})
	})
}

func Test_RuleAccess_CheckRuleExistByName(t *testing.T) {
	Convey("test CheckRuleExistByName\n", t, func() {
		ra, smock := MockNewRuleAccess(&common.AppSetting{})
		sqlStr := fmt.Sprintf("SELECT f_id FROM %s WHERE f_kn_id = ? AND f_branch = ? AND f_name = ?", RULE_DEFINITION_TABLE_NAME)

		smock.ExpectQuery(sqlStr).WithArgs("kn1", "main", "规则1").
			WillReturnRows(sqlmock.NewRows([]string{"f_id"}).AddRow("rule1"))
		id, exist, err := ra.CheckRuleExistByName(ruleTestCtx, "kn1", "main", "规则1")
		So(err, ShouldBeNil)
		So(exist, ShouldBeTrue)
		So(id, ShouldEqual, "rule1")
	})
}

func Test_RuleAccess_GetRulesByIDs(t *testing.T) {
	Convey("test GetRulesByIDs\n", t, func() {
		ra, smock := MockNewRuleAccess(&common.AppSetting{})

		Convey("empty ids\n", func() {
			rules, err := ra.GetRulesByIDs(ruleTestCtx, "kn1", "main", nil)
			So(err, ShouldBeNil)
			So(rules, ShouldBeEmpty)
		})

		Convey("decodes condition and tags\n", func() {
			sqlStr := "SELECT " + joinColumnsForTest(ruleDefinitionColumns) +
				fmt.Sprintf(" FROM %s WHERE f_kn_id = ? AND f_branch = ? AND f_id IN (?)", RULE_DEFINITION_TABLE_NAME)
			rows := addRuleRow(sqlmock.NewRows(ruleDefinitionColumns), "rule1", "规则1")
			smock.ExpectQuery(sqlStr).WithArgs("kn1", "main", "rule1").WillReturnRows(rows)

			rules, err := ra.GetRulesByIDs(ruleTestCtx, "kn1", "main", []string{"rule1"})
			So(err, ShouldBeNil)
			So(rules, ShouldHaveLength, 1)
			So(rules[0].RuleID, ShouldEqual, "rule1")
			So(rules[0].Tags, ShouldResemble, []string{"tag1"})
			So(rules[0].Condition, ShouldNotBeNil)
			So(rules[0].Condition.Field, ShouldEqual, "amount")
			So(rules[0].Condition.Operation, ShouldEqual, ">")
			So(rules[0].MessageTemplate, ShouldEqual, "订单 {{amount}} 超过阈值")
			So(smock.ExpectationsWereMet(), ShouldBeNil)
		})
	})
}

func Test_RuleAccess_FindRuleAlertKeys(t *testing.T) {
	Convey("test FindRuleAlertKeys\n", t, func() {
		ra, smock := MockNewRuleAccess(&common.AppSetting{})
		sqlStr := "SELECT f_instance_id FROM " + RULE_ALERT_TABLE_NAME +
			" WHERE f_kn_id = ? AND f_branch = ? AND f_rule_id = ? AND f_rule_version = ?" +
			" AND f_alert_time = ? AND f_instance_id IN (?,?)"
		smock.ExpectQuery(sqlStr).WithArgs("kn1", "main", "rule1", 1, int64(1000), "i1", "i2").
			WillReturnRows(sqlmock.NewRows([]string{"f_instance_id"}).AddRow("i1"))

		keys, err := ra.FindRuleAlertKeys(ruleTestCtx, "kn1", "main", "rule1", 1, 1000, []string{"i1", "i2"})
		So(err, ShouldBeNil)
		_, ok := keys["i1"]
		So(ok, ShouldBeTrue)
		_, ok = keys["i2"]
		So(ok, ShouldBeFalse)
		So(smock.ExpectationsWereMet(), ShouldBeNil)
	})
}

func Test_RuleAccess_GetRuleAlertByID(t *testing.T) {
	Convey("test GetRuleAlertByID\n", t, func() {
		ra, smock := MockNewRuleAccess(&common.AppSetting{})
		columns := ruleAlertColumns
		sqlStr := "SELECT " + joinColumnsForTest(columns) +
			fmt.Sprintf(" FROM %s WHERE f_kn_id = ? AND f_branch = ? AND f_id = ?", RULE_ALERT_TABLE_NAME)
		rows := sqlmock.NewRows(columns).AddRow(
			"alert1", "kn1", "main", "rule1", 1, "exec1", "ot1", "i1", "订单A",
			"", "high", "订单金额异常", "订单 1200 超过阈值", int64(1000), "new", nil, nil,
			"admin", "admin", int64(1000), "admin", "admin", int64(1000),
		)
		smock.ExpectQuery(sqlStr).WithArgs("kn1", "main", "alert1").WillReturnRows(rows)

		alert, err := ra.GetRuleAlertByID(ruleTestCtx, "kn1", "main", "alert1")
		So(err, ShouldBeNil)
		So(alert, ShouldNotBeNil)
		So(alert.AlertID, ShouldEqual, "alert1")
		So(alert.Status, ShouldEqual, interfaces.RULE_ALERT_STATUS_NEW)
		So(alert.Longitude, ShouldBeNil)
		So(smock.ExpectationsWereMet(), ShouldBeNil)
	})
}

func joinColumnsForTest(columns []string) string {
	result := ""
	for index, column := range columns {
		if index > 0 {
			result += ", "
		}
		result += column
	}
	return result
}
