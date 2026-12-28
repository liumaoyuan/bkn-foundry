// Copyright openbkn.ai
//
// Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

package managed_storage

import (
	"context"
	"regexp"
	"slices"
	"strings"

	i "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
)

// The many side holds the reference. Explicit mappings never enter this path.
func PlanDirectReference(ctx context.Context, rel *i.RelationType, source, target *i.ObjectType) (*i.ObjectType, []*i.DataProperty, error) {
	owner, ref := source, target
	switch rel.ReferenceSide {
	case "target":
		owner, ref = target, source
	case "", "source":
	default:
		return nil, nil, Problem(ctx, "invalid_mapping")
	}
	if owner == nil || ref == nil || len(ref.PrimaryKeys) == 0 {
		return nil, nil, Problem(ctx, "invalid_mapping")
	}
	mappings, additions, err := directReferenceFields(ctx, owner, ref)
	if err != nil {
		return nil, nil, err
	}
	if rel.ReferenceSide == "target" {
		for n := range mappings {
			mappings[n].SourceProp, mappings[n].TargetProp = mappings[n].TargetProp, mappings[n].SourceProp
		}
	}
	rel.MappingRules = mappings
	rel.ReferenceSide = ""
	return owner, additions, nil
}

var referenceName = regexp.MustCompile(i.RegexPattern_Property_Name)

func directReferenceFields(ctx context.Context, owner, ref *i.ObjectType) ([]i.Mapping, []*i.DataProperty, error) {
	var mappings []i.Mapping
	var additions []*i.DataProperty
	used := map[string]bool{}
	for _, key := range ref.PrimaryKeys {
		prop := field(ref, key)
		if prop == nil {
			return nil, nil, Problem(ctx, "invalid_mapping")
		}
		name := key
		if key == "id" || strings.TrimRight(key, "_") == "bkn_instance_id" {
			name = ref.OTID + "_id"
		}
		var local *i.DataProperty
		for _, candidate := range []string{name, ModelID(ctx, "ref", ref.OTID+"\x00"+key)} {
			if used[strings.ToLower(candidate)] || !referenceName.MatchString(candidate) {
				continue
			}
			conflict := false
			for _, p := range owner.DataProperties {
				if p != nil && strings.EqualFold(p.Name, candidate) {
					conflict = p.Name != candidate || p.Type != prop.Type || slices.Contains(owner.PrimaryKeys, p.Name)
					if !conflict {
						local = p
					}
					break
				}
			}
			if conflict {
				continue
			}
			if local == nil {
				label := []rune(ref.OTName + " " + prop.DisplayName)
				display := string(label[:min(len(label), i.OBJECT_NAME_MAX_LENGTH)])
				local = &i.DataProperty{Name: candidate, DisplayName: display, Type: prop.Type, Comment: "关联" + ref.OTName,
					MappedField: &i.Field{Name: candidate, DisplayName: display, Type: prop.Type}}
				additions = append(additions, local)
			}
			break
		}
		if local == nil {
			return nil, nil, Problem(ctx, "invalid_mapping")
		}
		used[strings.ToLower(local.Name)] = true
		mappings = append(mappings, i.Mapping{
			SourceProp: i.SimpleProperty{Name: local.Name, DisplayName: local.DisplayName},
			TargetProp: i.SimpleProperty{Name: key, DisplayName: prop.DisplayName},
		})
	}
	return mappings, additions, nil
}
