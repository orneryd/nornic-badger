package badger

import (
	"bytes"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestStrictSyncReopensInlineAndValueLogEntries(t *testing.T) {
	const threshold = 256
	opts := DefaultOptions(t.TempDir()).
		WithLogger(nil).WithSyncWrites(true).WithValueThreshold(threshold).
		WithValueLogFileSize(1 << 20).WithValueLogMaxEntries(2)
	db, err := Open(opts)
	require.NoError(t, err)

	values := make(map[string][]byte)
	for i := range 12 {
		size := 64
		if i%2 == 0 {
			size = 4096
		}
		// Include seek keys longer than the point lookup's stack buffer.
		key, value := fmt.Sprintf("key-%02d-%0*d", i, 1+16*i, i), bytes.Repeat([]byte{byte(i)}, size)
		values[key] = value
		require.NoError(t, db.Update(func(txn *Txn) error { return txn.Set([]byte(key), value) }))
	}
	require.EqualValues(t, threshold, db.valueThreshold())
	db.vlog.filesLock.RLock()
	fid := db.vlog.maxFid
	db.vlog.filesLock.RUnlock()
	require.Greater(t, fid, uint32(1), "fixture must rotate the value log")
	require.NoError(t, db.Close())

	db, err = Open(opts)
	require.NoError(t, err)
	defer func() { require.NoError(t, db.Close()) }()
	require.NoError(t, db.View(func(txn *Txn) error {
		for key, expected := range values {
			item, err := txn.Get([]byte(key))
			require.NoError(t, err)
			value, err := item.ValueCopy(nil)
			require.NoError(t, err)
			require.Equal(t, expected, value)
		}
		return nil
	}))
}

func TestConfiguredDynamicThresholdStillSamplesWrites(t *testing.T) {
	const threshold = 256
	opts := DefaultOptions(t.TempDir()).
		WithLogger(nil).WithValueThreshold(threshold).WithVLogPercentile(0.99)
	db, err := Open(opts)
	require.NoError(t, err)
	defer func() { require.NoError(t, db.Close()) }()
	require.NoError(t, db.Update(func(txn *Txn) error {
		for i := range 128 {
			if err := txn.Set([]byte(fmt.Sprintf("key-%03d", i)), bytes.Repeat([]byte{byte(i)}, 4096)); err != nil {
				return err
			}
		}
		return nil
	}))
	require.Eventually(t, func() bool { return db.valueThreshold() > threshold }, time.Second, time.Millisecond)
}
