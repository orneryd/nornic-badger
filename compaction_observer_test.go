/*
 * SPDX-FileCopyrightText: © 2017-2026 Istari Digital, Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

package badger

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4/options"
	"github.com/dgraph-io/badger/v4/table"
	"github.com/stretchr/testify/require"
)

func TestCompactionObserverReportsCompletedSSTCompaction(t *testing.T) {
	type event struct {
		level    int
		duration time.Duration
		err      error
	}
	var mu sync.Mutex
	var events []event
	dir := t.TempDir()
	opts := DefaultOptions(dir).WithLogger(nil).WithNumCompactors(0).
		WithCompactL0OnClose(false).WithNumLevelZeroTables(2).
		WithBaseTableSize(16 << 10).WithCompression(options.None).
		WithCompactionObserver(func(level int, duration time.Duration, err error) {
			mu.Lock()
			events = append(events, event{level: level, duration: duration, err: err})
			mu.Unlock()
		})
	writeThreeL0Tables(t, opts)
	db, err := Open(opts)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	require.NoError(t, db.Flatten(1))
	mu.Lock()
	defer mu.Unlock()
	require.NotEmpty(t, events)
	for _, got := range events {
		require.Equal(t, 0, got.level)
		require.Positive(t, got.duration)
		require.NoError(t, got.err)
	}
}

func TestCompactionObserverReportsFailedSSTCompaction(t *testing.T) {
	var observed error
	dir := t.TempDir()
	opts := DefaultOptions(dir).WithLogger(nil).WithNumCompactors(0).
		WithCompactL0OnClose(false).WithNumLevelZeroTables(2).
		WithBaseTableSize(16 << 10).WithCompression(options.None).
		WithCompactionObserver(func(_ int, _ time.Duration, err error) { observed = err })
	writeThreeL0Tables(t, opts)
	db, err := Open(opts)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	blocked := table.NewFilename(db.lc.nextFileID.Load(), dir)
	require.NoError(t, os.Mkdir(blocked, 0700))
	t.Cleanup(func() { _ = os.Remove(blocked) })
	err = db.Flatten(1)
	require.Error(t, err)
	require.ErrorContains(t, observed, blocked)
}

func writeThreeL0Tables(t *testing.T, opts Options) {
	t.Helper()
	for tableID := 0; tableID < 3; tableID++ {
		db, err := Open(opts)
		require.NoError(t, err)
		err = db.Update(func(tx *Txn) error {
			return tx.Set([]byte(fmt.Sprintf("k-%d", tableID)), []byte("value"))
		})
		require.NoError(t, err)
		require.NoError(t, db.Close())
	}
	files, err := filepath.Glob(filepath.Join(opts.Dir, "*.sst"))
	require.NoError(t, err)
	require.Len(t, files, 3)
}
