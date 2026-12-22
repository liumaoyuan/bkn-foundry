// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package object_type

import (
	"context"
	"encoding/json"
	berrors "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/errors"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
	mocks "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces/mock"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/logics"
	"github.com/openbkn-ai/bkn-foundry/comm-go/rest"
	"go.uber.org/mock/gomock"
	"testing"
)

func TestInstanceBatchUpsert(t *testing.T) {
	ctx := context.Background()
	ctrl := gomock.NewController(t)
	svc := mocks.NewMockObjectTypeService(ctrl)
	missing := rest.NewHTTPError(ctx, 404, berrors.BknBackend_ObjectType_InstanceNotFound)
	conflict := rest.NewHTTPError(ctx, 409, berrors.BknBackend_ObjectType_InstanceConflict)
	update := func(err error) *gomock.Call {
		return svc.EXPECT().UpdateObjectInstanceProperties(ctx, "kn", "main", "ot", gomock.Any()).Return(&interfaces.ObjectInstancePropertyUpdateResult{}, err)
	}
	gomock.InOrder(update(nil), update(missing),
		svc.EXPECT().CreateObjectInstance(ctx, "kn", "main", "ot", &interfaces.ObjectInstanceCreateRequest{Branch: "main", Properties: map[string]any{"code": "a", "serial": 1, "name": "pump"}}).Return(&interfaces.ObjectInstanceCreateResult{}, nil),
		update(conflict), update(missing))
	item := interfaces.InstanceBatchItem{PrimaryKeyValues: map[string]any{"code": "a", "serial": 1}, Properties: map[string]any{"name": "pump"}}
	withExpected := item
	withExpected.ExpectedCurrentValues = map[string]any{"name": "old"}
	batch := WriteInstanceBatch(ctx, svc, "kn", "main", "ot", "upsert", []interfaces.InstanceBatchItem{item, item, item, withExpected})
	if batch.Succeeded != 2 || batch.Failed != 2 || len(item.Properties) != 1 {
		t.Fatalf("%+v", batch)
	}
	for i, status := range []int{200, 201, 409, 404} {
		if batch.Results[i].Index != i || batch.Results[i].Status != status {
			t.Fatalf("%+v", batch.Results)
		}
	}
}

type recordingOutbox struct {
	interfaces.RuleTriggerAccess
	events []*interfaces.RuleTriggerEvent
}

func (q *recordingOutbox) Enqueue(_ context.Context, e *interfaces.RuleTriggerEvent) error {
	q.events = append(q.events, e)
	return nil
}

func TestInstanceDeleteEvent(t *testing.T) {
	ctx := context.WithValue(context.Background(), interfaces.ACCOUNT_INFO_KEY, interfaces.AccountInfo{ID: "u"})
	ctrl := gomock.NewController(t)
	ota := mocks.NewMockObjectTypeAccess(ctrl)
	vbs := mocks.NewMockVegaBackendService(ctrl)
	ps := mocks.NewMockPermissionService(ctrl)
	queue := &recordingOutbox{}
	svc := &objectTypeService{ota: ota, ps: ps, vbs: vbs, events: queue}
	ota.EXPECT().CheckObjectTypeExistByID(gomock.Any(), "kn", "main", "ot1").Return("ship", true, nil)
	ps.EXPECT().CheckPermission(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil)
	ota.EXPECT().GetObjectTypeByID(gomock.Any(), nil, "kn", "main", "ot1").Return(instanceTableObjectType(), nil)
	expectTableCapability(vbs)
	vbs.EXPECT().QueryResourceData(gomock.Any(), "table1", gomock.Any()).Return(&interfaces.DatasetQueryResponse{Entries: []map[string]any{{"ID": 7, "kind": "boat"}}}, nil)
	vbs.EXPECT().DeleteTableRow(gomock.Any(), "table1", gomock.Any()).Return(&interfaces.TableRowWriteResult{AffectedRows: 1}, nil)
	_, err := svc.DeleteObjectInstance(ctx, "kn", "main", "ot1", &interfaces.ObjectInstanceDeleteRequest{PrimaryKeyValues: map[string]any{"ship_id": "7"}})
	if err != nil || len(queue.events) != 1 {
		t.Fatalf("delete: %v events: %d", err, len(queue.events))
	}
	e := queue.events[0]
	if e.Event != "delete" || e.Account.ID != "u" || e.Before["kind"] != "boat" || e.InstanceIdentity["ship_id"] != int64(7) {
		t.Fatalf("%+v", e)
	}
	if e.ChainID != e.ID || e.Depth != 1 || e.ParentRunID != "" {
		t.Fatalf("unexpected root: %+v", e)
	}
	parent := &interfaces.RuleRunLog{ID: "run-a", RuleChain: e.RuleChain}
	childCtx := logics.WithRuleRun(ctx, parent)
	svc.publishInstance(childCtx, interfaces.RuleTriggerEvent{
		KNID: "kn", Branch: "main", ObjectTypeID: "ot1", Event: "update", InstanceIdentity: e.InstanceIdentity,
	})
	svc.publishInstance(childCtx, *e)
	if len(queue.events) != 3 {
		t.Fatalf("missing cascaded writes: %d", len(queue.events))
	}
	for _, child := range queue.events[1:] {
		if child.ChainID != e.ID || child.ParentRunID != parent.ID || child.Depth != 2 || child.CleanupOnly {
			t.Fatalf("unexpected child: %+v", child)
		}
	}
}

func TestInstanceInvalidMapping(t *testing.T) {
	for _, kind := range []string{"duplicate", "mismatch", "missing"} {
		t.Run(kind, func(t *testing.T) {
			vbs := mocks.NewMockVegaBackendService(gomock.NewController(t))
			expectTableCapability(vbs)
			ot := instanceTableObjectType()
			switch kind {
			case "duplicate":
				ot.DataProperties[1].MappedField.Name = "ID"
			case "mismatch":
				ot.PrimaryKeys = []string{"kind"}
			case "missing":
				ot.PrimaryKeys = []string{"missing"}
			}
			if _, err := (&objectTypeService{vbs: vbs}).buildInstanceCapability(context.Background(), ot); err == nil {
				t.Fatal("accepted invalid identity")
			}
		})
	}
}

func TestInstanceWriteTarget(t *testing.T) {
	capability := InstanceCapability{
		ResourceCategory:     resourceCategoryDataset,
		IdentityFields:       []string{"id"},
		IdentitySourceFields: []string{"ID"},
		FieldTypes:           map[string]string{"id": "integer"},
	}
	identity := map[string]any{"ID": int64(9007199254740993)}
	row := map[string]any{"ID": json.Number("9007199254740993.0")}
	if !capability.validWriteTarget(row, identity, "doc") {
		t.Fatal("rejected the exact integer key")
	}
	if capability.validWriteTarget(row, identity, "doc,other") {
		t.Fatal("accepted multiple document IDs")
	}
	for _, key := range []string{"9007199254740992", "9007199254740993.1", "9223372036854775808"} {
		row["ID"] = json.Number(key)
		if capability.validWriteTarget(row, identity, "doc") {
			t.Fatalf("accepted mismatched key %s", key)
		}
	}
	if instanceValuesEqual("decimal", "9007199254740993", "9007199254740992") {
		t.Fatal("rounded different decimal keys to the same value")
	}
}
