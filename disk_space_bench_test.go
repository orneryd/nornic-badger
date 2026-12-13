/*
 * SPDX-FileCopyrightText: © 2017-2026 Istari Digital, Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

package badger

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

func BenchmarkSpaceAdmission(b *testing.B) {
	for _, tc := range []struct {
		name      string
		threshold int64
	}{{"mem", 65536}, {"vlog", 100}} {
		b.Run(tc.name, func(b *testing.B) {
			opt := DefaultOptions(b.TempDir()).WithLogger(nil).WithCompactL0OnClose(false).WithMemTableSize(16 << 20).WithValueLogFileSize(64 << 20).WithValueThreshold(tc.threshold).WithSyncWrites(true)
			db, err := Open(opt)
			require.NoError(b, err)
			defer func() { require.NoError(b, db.Close()) }()
			value := bytes.Repeat([]byte("X"), 2048)
			keys := make([][]byte, 64)
			for i := range keys {
				keys[i] = []byte(fmt.Sprint("test", i))
			}
			write := func(tx *Txn) error {
				for _, k := range keys {
					if err := tx.Set(k, value); err != nil {
						return err
					}
				}
				return nil
			}
			b.ReportAllocs()
			b.SetBytes(int64(len(value) * len(keys)))
			b.ResetTimer()
			for n := 0; n < b.N; n++ {
				if err := db.Update(write); err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
			require.NoError(b, db.View(func(tx *Txn) error {
				for _, k := range keys {
					it, err := tx.Get(k)
					if err != nil {
						return err
					}
					v, err := it.ValueCopy(nil)
					if err != nil {
						return err
					}
					if !bytes.Equal(v, value) {
						return fmt.Errorf("bad value at %q", k)
					}
				}
				return nil
			}))
		})
	}
}
