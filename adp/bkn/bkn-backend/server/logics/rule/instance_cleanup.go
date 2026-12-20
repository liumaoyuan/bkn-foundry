// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package rule

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
)

// Only the data-ingestion owner mutates mounts. A non-2xx response is retried by the
// outbox worker. The event never carries the caller's bearer token or the service secret.
func cleanupDeletedInstance(ctx context.Context, e *interfaces.RuleTriggerEvent) error {
	base := strings.TrimRight(os.Getenv("DATA_INGESTION_INTERNAL_URL"), "/")
	token := os.Getenv("DATA_INGESTION_INTERNAL_TOKEN")
	if base == "" || token == "" {
		return errors.New("instance cleanup service is not configured")
	}
	if e.Account.ID == "" || e.Account.Type == "" || len(e.InstanceIdentity) == 0 || e.CreateTime <= 0 {
		return errors.New("missing deletion event identity")
	}
	data, err := json.Marshal(map[string]any{
		"target_kn_id": e.KNID, "target_object_type_id": e.ObjectTypeID, "target_instance_key": e.InstanceIdentity, "deleted_at_ms": e.CreateTime,
	})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+"/api/instance-mounts/instances/cleanup", bytes.NewReader(data))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Data-Ingestion-Internal-Token", token)
	req.Header.Set("X-Data-Ingestion-Actor-Subject", e.Account.ID)
	req.Header.Set("X-Data-Ingestion-Actor-Type", e.Account.Type)
	client := http.Client{Timeout: 30 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("instance cleanup failed: HTTP %d", resp.StatusCode)
	}
	return nil
}
