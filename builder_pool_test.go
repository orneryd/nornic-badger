/*
 * SPDX-FileCopyrightText: © 2017-2026 Istari Digital, Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

package badger

import (
	"testing"

	"github.com/dgraph-io/ristretto/v2/z"
	"github.com/stretchr/testify/require"
)

func TestIdleBuilderRetention(t *testing.T) {
	var refs [8]uint64
	runBadgerTest(t, nil, func(t *testing.T, db *DB) {
		pool := buildTableOptions(db).AllocPool
		// A flush can overlap multiple compactions. An idle budget must
		// neither block new builders nor evict a still-active builder.
		var active [len(refs)]*z.Allocator
		for i := range active {
			active[i] = pool.Get(4096, "Builder")
			refs[i] = active[i].Ref
			active[i].Allocate(1)[0] = byte(i)
		}
		for i, a := range active {
			require.Same(t, a, z.AllocatorFrom(refs[i]))
			require.Equal(t, 1, a.Size())
			pool.Return(a)
		}
		var idle int
		for _, ref := range refs {
			if z.AllocatorFrom(ref) != nil {
				idle++
			}
		}
		require.LessOrEqual(t, idle, 1)
	})
	for _, ref := range refs {
		require.Nil(t, z.AllocatorFrom(ref))
	}
}
