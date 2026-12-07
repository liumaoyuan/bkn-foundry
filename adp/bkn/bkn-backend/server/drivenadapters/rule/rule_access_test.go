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
		"kn1", "main", "rt1", "action",
		`[{"object_type_id":"ot1","condition":{"field":"amount","operation":">","value":1000},`+
			`"action":{"kind":"text","template":"订单 {{amount}} 超过阈值"}}]`,
		"high", "enabled", 1,
		"admin", "user", int64(1735786555379),
		"admin", "user", int64(1735786555379),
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

		Convey("decodes branches and tags\n", func() {
			sqlStr := "SELECT " + joinColumnsForTest(ruleDefinitionColumns) +
				fmt.Sprintf(" FROM %s WHERE f_kn_id = ? AND f_branch = ? AND f_id IN (?)", RULE_DEFINITION_TABLE_NAME)
			rows := addRuleRow(sqlmock.NewRows(ruleDefinitionColumns), "rule1", "规则1")
			smock.ExpectQuery(sqlStr).WithArgs("kn1", "main", "rule1").WillReturnRows(rows)

			rules, err := ra.GetRulesByIDs(ruleTestCtx, "kn1", "main", []string{"rule1"})
			So(err, ShouldBeNil)
			So(rules, ShouldHaveLength, 1)
			So(rules[0].RuleID, ShouldEqual, "rule1")
			So(rules[0].Tags, ShouldResemble, []string{"tag1"})
			So(rules[0].Branches, ShouldHaveLength, 1)
			So(rules[0].Branches[0].ObjectTypeID, ShouldEqual, "ot1")
			So(rules[0].Branches[0].Condition, ShouldNotBeNil)
			So(rules[0].Branches[0].Condition.Field, ShouldEqual, "amount")
			So(rules[0].Branches[0].Condition.Operation, ShouldEqual, ">")
			So(rules[0].Branches[0].Action, ShouldNotBeNil)
			So(rules[0].Branches[0].Action.Kind, ShouldEqual, "text")
			So(rules[0].Branches[0].Action.Template, ShouldEqual, "订单 {{amount}} 超过阈值")
			So(smock.ExpectationsWereMet(), ShouldBeNil)
		})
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
