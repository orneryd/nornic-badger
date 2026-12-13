/*
 * SPDX-FileCopyrightText: © 2017-2026 Istari Digital, Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

package badger

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/dgraph-io/badger/v4/options"
	"github.com/dgraph-io/badger/v4/table"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCompactionOutputFailureKeepsInputs(t *testing.T) {
	for _, tc := range []struct {
		name   string
		count  int
		offset uint64
	}{
		{"only output", 6, 0},
		{"middle output", 384, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			opt := DefaultOptions(dir).WithLogger(nil).WithNumCompactors(0).WithCompactL0OnClose(false).
				WithNumLevelZeroTables(2).WithBaseTableSize(16 << 10).WithCompression(options.None)
			open := func() *DB { db, err := Open(opt); require.NoError(t, err); return db }
			key := func(i int) []byte { return []byte(fmt.Sprintf("key-%04d", i)) }
			value := func(i int) []byte { return bytes.Repeat(key(i), 128) }
			// Interleave keys so all three L0 inputs are selected together.
			const inputs = 3
			for n := 0; n < inputs; n++ {
				db := open()
				err := db.Update(func(tx *Txn) error {
					for i := n; i < tc.count; i += inputs {
						if err := tx.Set(key(i), value(i)); err != nil {
							return err
						}
					}
					return nil
				})
				require.NoError(t, db.Close())
				require.NoError(t, err)
			}
			db := open()
			defer func() { require.NoError(t, db.Close()) }()
			check := func() {
				t.Helper()
				var missing int
				require.NoError(t, db.View(func(tx *Txn) error {
					for i := 0; i < tc.count; i++ {
						item, err := tx.Get(key(i))
						if err == ErrKeyNotFound {
							missing++
							continue
						}
						if err != nil {
							return err
						}
						got, err := item.ValueCopy(nil)
						if err != nil {
							return err
						}
						if !bytes.Equal(value(i), got) {
							return fmt.Errorf("changed value for %q", key(i))
						}
					}
					return nil
				}))
				assert.Zerof(t, missing, "missing %d of %d keys", missing, tc.count)
			}
			check()
			files := func() []string {
				names, err := filepath.Glob(filepath.Join(dir, "*.sst"))
				require.NoError(t, err)
				return names
			}
			before := files()
			require.Len(t, before, inputs)
			// A directory at this path refuses file creation even when running as root.
			first := db.lc.nextFileID.Load()
			blocked := table.NewFilename(first+tc.offset, dir)
			require.NoError(t, os.Mkdir(blocked, 0700))
			err := db.Flatten(1)
			require.NoError(t, os.Remove(blocked))
			assert.ErrorContains(t, err, blocked)
			if tc.offset != 0 {
				require.Greater(t, db.lc.nextFileID.Load(), first+tc.offset+1)
			}
			assert.Equal(t, before, files())
			check()
			require.NoError(t, db.Close())
			db = open()
			assert.Equal(t, before, files())
			check()
			require.NoError(t, db.Flatten(1))
			require.NotEqual(t, before, files())
			check()
		})
	}
}
