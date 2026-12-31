// Copyright openbkn.ai
//
// Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

package interfaces

import (
	"context"
	"strings"
)

// ObjectTableCreator keeps BKN annotations out of generic table creation.
type ObjectTableCreator interface {
	CreateObjectTable(ctx context.Context, schema, table string, properties []*Property, primaryKeys []string, comment string) error
}

type StorageProbe struct {
	ObjectOwner
	Repair bool `json:"repair"`
}

type StorageReport struct {
	State       string   `json:"state"`
	CatalogName string   `json:"catalog_name"`
	Schema      string   `json:"schema"`
	Table       string   `json:"table"`
	Columns     int      `json:"columns"`
	Missing     []string `json:"missing_fields,omitempty"`
	Conflicts   []string `json:"conflicts,omitempty"`
	Repaired    bool     `json:"repaired,omitempty"`
}

type StorageInspector interface {
	InspectObjectStorage(ctx context.Context, id string, probe StorageProbe) (*StorageReport, error)
}

func TableCommentText(value string, limit int) string {
	text := []rune(strings.Join(strings.Fields(strings.ReplaceAll(value, "\x00", " ")), " "))
	if len(text) > limit {
		text = text[:limit]
	}
	return string(text)
}

func ObjectColumnComment(field *Property) string {
	if field.ManagedClock {
		return "系统自动维护的数据更新时间"
	}
	if strings.TrimRight(field.Name, "_") == "bkn_instance_id" {
		return "系统自动生成的实例唯一标识"
	}
	label, detail := strings.TrimSpace(field.DisplayName), strings.TrimSpace(field.Description)
	if label == "" || label == field.Name || label == detail {
		label = detail
	} else if detail != "" {
		label += "，" + detail
	}
	if label == "" {
		label = field.Name
	}
	return TableCommentText(label, 1024)
}
