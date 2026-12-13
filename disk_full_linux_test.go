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
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

// TestLimitedDisk uses only a dedicated, empty, 12 MiB container tmpfs.
// Run the compiled Linux test with --tmpfs /small:size=12m
// -e BADGER_TEST_PRIVATE_TMPFS=1 and -test.run '^TestLimitedDisk$'.
func TestLimitedDisk(t *testing.T) {
	if os.Getenv("BADGER_TEST_PRIVATE_TMPFS") != "1" {
		t.Skip("requires an isolated tmpfs")
	}
	var fs unix.Statfs_t
	require.NoError(t, unix.Statfs("/small", &fs))
	require.EqualValues(t, unix.TMPFS_MAGIC, fs.Type)
	require.EqualValues(t, 12<<20, fs.Blocks*uint64(fs.Bsize))
	for _, tc := range []string{"sst", "mem", "vlog"} {
		t.Run(tc, func(t *testing.T) {
			files, err := os.ReadDir("/small")
			require.NoError(t, err)
			require.Empty(t, files)
			dir, err := os.MkdirTemp("/small", "data")
			require.NoError(t, err)
			defer os.RemoveAll(dir)
			opt := DefaultOptions(dir).WithLogger(nil).WithNumCompactors(0).WithCompactL0OnClose(false).
				WithValueThreshold(65536).WithMemTableSize(4 << 20).WithValueLogFileSize(16 << 20).
				WithCompression(options.None).WithSyncWrites(true)
			if tc == "vlog" {
				opt = opt.WithValueThreshold(100)
			}
			db, err := Open(opt)
			require.NoError(t, err)
			value := bytes.Repeat([]byte("a"), 32768)
			write := func(batch int) error {
				return db.Update(func(tx *Txn) error {
					for j := 0; j < 5; j++ {
						if err := tx.Set([]byte(fmt.Sprintf("%d/%d", batch, j)), value); err != nil {
							return err
						}
					}
					return nil
				})
			}
			require.NoError(t, write(0))
			f, err := os.CreateTemp("/small", "fill")
			require.NoError(t, err)
			defer os.Remove(f.Name())
			for n := 0; n < 512; n++ {
				if _, err = f.Write(value); err != nil {
					break
				}
			}
			require.ErrorIs(t, err, unix.ENOSPC)
			require.NoError(t, f.Close())
			accepted := 1
			if tc == "sst" {
				err := db.handleMemTableFlush(db.mt, nil)
				require.ErrorContains(t, err, ".sst")
				matches, err := filepath.Glob(filepath.Join(dir, "*.sst"))
				require.NoError(t, err)
				require.Empty(t, matches)
			} else {
				for ; accepted < 24; accepted++ {
					if err = write(accepted); err != nil {
						break
					}
				}
				require.ErrorIs(t, err, unix.ENOSPC)
				require.ErrorContains(t, err, "."+tc)
				require.ErrorIs(t, write(accepted), unix.ENOSPC)
			}
			check := func(db *DB) {
				require.NoError(t, db.View(func(tx *Txn) error {
					for batch := 0; batch <= accepted; batch++ {
						for j := 0; j < 5; j++ {
							it, err := tx.Get([]byte(fmt.Sprintf("%d/%d", batch, j)))
							if batch == accepted {
								require.ErrorIs(t, err, ErrKeyNotFound)
								continue
							}
							if err != nil {
								return err
							}
							got, err := it.ValueCopy(nil)
							require.NoError(t, err)
							require.Equal(t, value, got)
						}
					}
					return nil
				}))
			}
			check(db)
			require.ErrorContains(t, db.Close(), ".sst")
			require.NoError(t, os.Remove(f.Name()))
			db, err = Open(opt)
			require.NoError(t, err)
			check(db)
			require.NoError(t, db.Close())
		})
	}
}
