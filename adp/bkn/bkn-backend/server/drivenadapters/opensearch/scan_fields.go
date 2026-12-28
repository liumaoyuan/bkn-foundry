// Copyright openbkn.ai
// Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

package opensearch

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/opensearch-project/opensearch-go/v2/opensearchapi"

	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
)

// ScanFields takes one scroll snapshot so concurrent writes cannot shift pages.
// Only the requested source fields are loaded, regardless of document size.
func (o *openSearchAccess) ScanFields(ctx context.Context, indexName string, fields []string, visit func([]interfaces.Hit) error) error {
	const lifetime = time.Minute
	body, err := json.Marshal(map[string]any{"size": 500, "sort": "_doc", "_source": fields})
	if err != nil {
		return err
	}
	var scrollID string
	defer func() {
		if scrollID == "" {
			return
		}
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		data, _ := json.Marshal(map[string][]string{"scroll_id": {scrollID}})
		clear := opensearchapi.ClearScrollRequest{Body: bytes.NewReader(data)}
		if res, err := clear.Do(cleanup, o.client); err == nil {
			_ = res.Body.Close()
		}
	}()

	first := opensearchapi.SearchRequest{Index: []string{indexName}, Body: bytes.NewReader(body), Scroll: lifetime}
	res, err := first.Do(ctx, o.client)
	for err == nil {
		var page struct {
			ID       string `json:"_scroll_id"`
			TimedOut bool   `json:"timed_out"`
			Shards   struct {
				Failed int `json:"failed"`
			} `json:"_shards"`
			Hits struct {
				Hits []interfaces.Hit `json:"hits"`
			} `json:"hits"`
		}
		if res.IsError() {
			_ = res.Body.Close()
			return fmt.Errorf("index scan failed: %s", res.Status())
		}
		decoder := json.NewDecoder(res.Body)
		decoder.UseNumber()
		err = decoder.Decode(&page)
		_ = res.Body.Close()
		if err != nil {
			return err
		}
		if page.ID != "" {
			scrollID = page.ID
		}
		if page.TimedOut || page.Shards.Failed > 0 || page.Hits.Hits == nil {
			return fmt.Errorf("incomplete index scan")
		}
		if len(page.Hits.Hits) == 0 {
			return nil
		}
		if page.ID == "" {
			return fmt.Errorf("index scan returned no scroll ID")
		}
		if err = visit(page.Hits.Hits); err != nil {
			return err
		}
		data, _ := json.Marshal(map[string]string{"scroll_id": scrollID, "scroll": "1m"})
		next := opensearchapi.ScrollRequest{Body: bytes.NewReader(data)}
		res, err = next.Do(ctx, o.client)
	}
	return err
}
