// Copyright openbkn.ai
//
// Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

package resource

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPhysicalTableNames(t *testing.T) {
	const id = "01a2aae7-0637-7eba-b4c1-ccadaa457d8a"
	assert.Equal(t, []string{"res_01a2aae706377ebab4c1ccadaa457d8a"}, physicalTableNames(id, ""))
	for _, tc := range []struct{ owner, first string }{
		{"Order-Line", "o_order_line_ccadaa457d8a"},
		{"relation:Product_Warehouse", "r_product_warehouse_ccadaa457d8a"},
		{"仓库", "o_object_ccadaa457d8a"},
		{"relation:rt_0123456789abcdef0123456789abcdef", "r_relation_ccadaa457d8a"},
		{strings.Repeat("z", 80), "o_" + strings.Repeat("z", 48) + "_ccadaa457d8a"},
	} {
		t.Run(tc.owner, func(t *testing.T) {
			names := physicalTableNames(id, tc.owner)
			require.NotEmpty(t, names)
			assert.Equal(t, tc.first, names[0])
			assert.True(t, strings.HasSuffix(names[len(names)-1], "_01a2aae706377ebab4c1ccadaa457d8a"))
			for _, name := range names {
				assert.LessOrEqual(t, len(name), 63)
				assert.Regexp(t, "^[or]_[a-z0-9_]+$", name)
			}
		})
	}
}
