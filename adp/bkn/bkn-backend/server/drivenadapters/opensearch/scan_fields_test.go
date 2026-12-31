// Copyright openbkn.ai
// Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

package opensearch

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/common"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
)

func TestScanFieldsUsesLatestScrollAndRejectsPartialResults(t *testing.T) {
	for _, partial := range []bool{false, true} {
		calls := 0
		access, _ := MockNewOpenSearchAccess(&common.AppSetting{}, &mockTransport{
			roundTripFunc: func(req *http.Request) (*http.Response, error) {
				calls++
				body, err := io.ReadAll(req.Body)
				require.NoError(t, err)
				var response string
				switch calls {
				case 1:
					require.Contains(t, string(body), `"_source":["pk"]`)
					response = `{"_scroll_id":"first","hits":{"hits":[{"_source":{"pk":9007199254740993}}]}}`
				case 2:
					require.Contains(t, string(body), `"scroll_id":"first"`)
					response = `{"_scroll_id":"last","hits":{"hits":[]}}`
					if partial {
						response = `{"_scroll_id":"last","_shards":{"failed":1},"hits":{"hits":[]}}`
					}
				case 3:
					require.Equal(t, http.MethodDelete, req.Method)
					require.JSONEq(t, `{"scroll_id":["last"]}`, string(body))
					response = `{}`
				default:
					t.Fatal("unexpected scroll request")
				}
				return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(response))}, nil
			},
		})
		var rows []interfaces.Hit
		err := access.ScanFields(context.Background(), "orders", []string{"pk"}, func(page []interfaces.Hit) error {
			rows = append(rows, page...)
			return nil
		})
		require.Equal(t, partial, err != nil)
		require.Equal(t, 3, calls)
		require.Len(t, rows, 1)
		require.Equal(t, json.Number("9007199254740993"), rows[0].Source["pk"])
	}
}
