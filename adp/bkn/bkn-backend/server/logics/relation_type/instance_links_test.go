// Copyright openbkn.ai
//
// Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

package relation_type

import (
	"context"
	"testing"

	. "github.com/smartystreets/goconvey/convey"
	"go.uber.org/mock/gomock"

	i "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
	mock "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces/mock"
)

func TestInstanceLinks(t *testing.T) {
	Convey("Bridge links are authorized and keyed by the stored mapping", t, func() {
		ctx := context.Background()
		ctrl := gomock.NewController(t)
		ps := mock.NewMockPermissionService(ctrl)
		rta := mock.NewMockRelationTypeAccess(ctrl)
		ots := mock.NewMockObjectTypeService(ctrl)
		vbs := mock.NewMockVegaBackendService(ctrl)
		svc := relationTypeService{ps: ps, rta: rta, ots: ots, vbs: vbs}
		pair := i.RelationLink{Source: map[string]any{"id": "A"}, Target: map[string]any{"id": "B"}}
		req := i.RelationLinkRequest{RelationLink: pair}
		mapping := &i.InDirectMapping{
			BackingDataSource: &i.ResourceInfo{ID: "pairs", Type: i.DATA_SOURCE_TYPE_RESOURCE},
			SourceMappingRules: []i.Mapping{{SourceProp: i.SimpleProperty{Name: "id"}, TargetProp: i.SimpleProperty{Name: "left_id"}}},
			TargetMappingRules: []i.Mapping{{SourceProp: i.SimpleProperty{Name: "right_id"}, TargetProp: i.SimpleProperty{Name: "id"}}},
		}
		rt := &i.RelationType{RelationTypeWithKeyField: i.RelationTypeWithKeyField{
			Type: i.RELATION_TYPE_INDIRECT, SourceObjectTypeID: "left", TargetObjectTypeID: "right", MappingRules: mapping,
		}}
		ps.EXPECT().CheckPermission(ctx, gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		ps.EXPECT().RequireFullPropertyAccess(ctx, gomock.Any(), []string{"id"}).Return(nil).AnyTimes()
		rta.EXPECT().GetRelationTypeByID(ctx, "kn", "main", "items").Return(rt, nil)
		decisions := []i.RowFilterDecisionEntry{
			{ObjectTypeRef: "kn/left", Predicate: i.RowFilterPredicate{Kind: "true"}},
			{ObjectTypeRef: "kn/right", Predicate: i.RowFilterPredicate{Kind: "true"}},
		}
		ps.EXPECT().ResolveRowFilters(ctx, []string{"kn/left", "kn/right"}).Return(decisions, nil)
		row := map[string]any{"left_id": "A", "right_id": "B"}
		Convey("Only mapped keys are returned", func() {
			vbs.EXPECT().QueryResourceData(ctx, "pairs", gomock.Any()).Return(&i.DatasetQueryResponse{
				Entries: []map[string]any{{"left_id": "A", "right_id": "B", "internal": "private"}},
			}, nil)
			got, err := svc.InstanceLinks(ctx, "kn", "main", "items", "query", i.RelationLinkRequest{})
			So(err, ShouldBeNil)
			So(got, ShouldResemble, []i.RelationLink{pair})
		})
		Convey("Restricted endpoints are refused before reading the bridge", func() {
			decisions[0].Predicate.Kind = "false"
			_, err := svc.InstanceLinks(ctx, "kn", "main", "items", "query", i.RelationLinkRequest{})
			So(err, ShouldNotBeNil)
		})
		Convey("Write operations only affect the bridge", func() {
			for side, key := range map[string]string{"left": "A", "right": "B"} {
				ot := &i.ObjectType{ObjectTypeWithKeyField: i.ObjectTypeWithKeyField{
					OTID: side, DataSource: &i.ResourceInfo{ID: side, Type: i.DATA_SOURCE_TYPE_RESOURCE},
					DataProperties: []*i.DataProperty{{Name: "id", Type: "string"}},
				}}
				ots.EXPECT().GetObjectTypeByID(ctx, nil, "kn", "main", side).Return(ot, nil)
				vbs.EXPECT().QueryResourceData(ctx, side, gomock.Any()).Return(&i.DatasetQueryResponse{
					Entries: []map[string]any{{"id": key}},
				}, nil)
			}
			resource := &i.VegaResource{Category: "table", SourceMetadata: map[string]any{
				"primary_keys": []string{"left_id", "right_id"},
			}}
			vbs.EXPECT().GetResourceByID(ctx, "pairs").Return(resource, nil)
			Convey("Insert one pair", func() {
				vbs.EXPECT().CreateTableRow(ctx, "pairs", &i.TableRowCreateRequest{Values: row}).Return(&i.TableRowWriteResult{AffectedRows: 1}, nil)
				_, err := svc.InstanceLinks(ctx, "kn", "main", "items", "link", req)
				So(err, ShouldBeNil)
			})
			Convey("Delete by both keys", func() {
				vbs.EXPECT().DeleteTableRow(ctx, "pairs", &i.TableRowDeleteRequest{Identity: row}).Return(&i.TableRowWriteResult{AffectedRows: 1}, nil)
				_, err := svc.InstanceLinks(ctx, "kn", "main", "items", "unlink", req)
				So(err, ShouldBeNil)
			})
			Convey("Reject a partial primary key", func() {
				resource.SourceMetadata["primary_keys"] = []string{"left_id"}
				_, err := svc.InstanceLinks(ctx, "kn", "main", "items", "unlink", req)
				So(err, ShouldNotBeNil)
			})
		})
	})
}
