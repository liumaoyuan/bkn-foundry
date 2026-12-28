// Copyright openbkn.ai
// Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

package driveradapters

import (
	"context"
	"database/sql"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/openbkn-ai/bkn-foundry/comm-go/hydra"
	"github.com/stretchr/testify/require"

	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
)

type initialRunNetwork struct{ interfaces.KNService }

func (initialRunNetwork) CheckKNExistByID(context.Context, string, string) (string, bool, error) {
	return "kn", true, nil
}

type initialRunRules struct{ interfaces.RuleService }

func (initialRunRules) CreateRules(_ context.Context, _ *sql.Tx, rules []*interfaces.RuleDefinition, _ string) ([]string, error) {
	if rules[0].InitialRun != nil {
		rules[0].InitialRun.Queued = 7
	}
	return []string{"r1"}, nil
}

func TestCreateRulesTriggerExistingOptIn(t *testing.T) {
	const entries = `"entries":[{"name":"Orders","status":"enabled","branches":[{
		"object_type_id":"line","condition":{"object_type_id":"line","field":"qty","operation":">","value":5},
		"action":{"kind":"execute_operation","action_type_id":"builtin:create_instance:alert",
		"parameters":[{"name":"alert_id","value":{"kind":"auto_id"}}]}}]}]}`
	for _, tc := range []struct{ prefix, want string }{
		{`{`, `[{"id":"r1"}]`},
		{`{"trigger_existing":false,`, `[{"id":"r1"}]`},
		{`{"trigger_existing":true,`, `[{"id":"r1","existing_queued":7}]`},
	} {
		rec := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(rec)
		c.Params = gin.Params{{Key: "kn_id", Value: "kn"}}
		c.Request = httptest.NewRequest(http.MethodPost, "/rules", strings.NewReader(tc.prefix+entries))
		c.Request.Header.Set("Content-Type", "application/json")
		handler := &restHandler{kns: initialRunNetwork{}, rules: initialRunRules{}}
		handler.CreateRules(c, hydra.Visitor{ID: "creator"})
		require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
		require.JSONEq(t, tc.want, rec.Body.String())
	}
}
