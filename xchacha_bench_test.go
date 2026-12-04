/*
 * SPDX-FileCopyrightText: © 2017-2026 Istari Digital, Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

package badger

import (
	"bytes"
	"encoding/binary"
	"sort"
	"testing"
	"time"

	"golang.org/x/crypto/chacha20poly1305"
)

// BenchmarkEncryptedValueLog compares same-sized public writes and reads.
// The 4 KiB values exceed the value threshold and exercise encrypted vlog
// entries on each read; individual subbenchmarks run serially.
func BenchmarkEncryptedValueLog(b *testing.B) {
	for _, algorithm := range []struct {
		name string
		id   EncryptionAlgorithm
	}{
		{name: "AES", id: EncryptionAES},
		{name: "XChaCha20Poly1305", id: EncryptionXChaCha20Poly1305},
	} {
		b.Run(algorithm.name+"/put", func(b *testing.B) {
			db, err := Open(xchachaTestOptions(b.TempDir(),
				bytes.Repeat([]byte{0x62}, chacha20poly1305.KeySize), algorithm.id))
			if err != nil {
				b.Fatal(err)
			}
			defer db.Close()
			value := bytes.Repeat([]byte("v"), 4096)
			b.SetBytes(int64(len(value)))
			latencies := make([]int64, 0, b.N)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				var key [8]byte
				binary.BigEndian.PutUint64(key[:], uint64(i))
				start := time.Now()
				if err := db.Update(func(txn *Txn) error { return txn.Set(key[:], value) }); err != nil {
					b.Fatal(err)
				}
				latencies = append(latencies, time.Since(start).Nanoseconds())
			}
			b.StopTimer()
			reportCipherP99(b, latencies)
		})
		b.Run(algorithm.name+"/get", func(b *testing.B) {
			db, err := Open(xchachaTestOptions(b.TempDir(),
				bytes.Repeat([]byte{0x62}, chacha20poly1305.KeySize), algorithm.id))
			if err != nil {
				b.Fatal(err)
			}
			defer db.Close()
			value := bytes.Repeat([]byte("v"), 4096)
			for i := 0; i < 512; i++ {
				var key [8]byte
				binary.BigEndian.PutUint64(key[:], uint64(i))
				if err := db.Update(func(txn *Txn) error { return txn.Set(key[:], value) }); err != nil {
					b.Fatal(err)
				}
			}
			b.SetBytes(int64(len(value)))
			latencies := make([]int64, 0, b.N)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				var key [8]byte
				binary.BigEndian.PutUint64(key[:], uint64(i%512))
				start := time.Now()
				if err := db.View(func(txn *Txn) error {
					item, err := txn.Get(key[:])
					if err != nil {
						return err
					}
					_, err = item.ValueCopy(nil)
					return err
				}); err != nil {
					b.Fatal(err)
				}
				latencies = append(latencies, time.Since(start).Nanoseconds())
			}
			b.StopTimer()
			reportCipherP99(b, latencies)
		})
	}
}

func reportCipherP99(b *testing.B, latencies []int64) {
	b.Helper()
	if len(latencies) == 0 {
		return
	}
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	index := (len(latencies)*99 + 99) / 100
	if index > len(latencies) {
		index = len(latencies)
	}
	b.ReportMetric(float64(latencies[index-1]), "p99-ns")
}

// BenchmarkEncryptedReopen reads one existing value after each physical open.
func BenchmarkEncryptedReopen(b *testing.B) {
	for _, algorithm := range []struct {
		name string
		id   EncryptionAlgorithm
	}{
		{name: "AES", id: EncryptionAES},
		{name: "XChaCha20Poly1305", id: EncryptionXChaCha20Poly1305},
	} {
		b.Run(algorithm.name, func(b *testing.B) {
			opts := xchachaTestOptions(b.TempDir(),
				bytes.Repeat([]byte{0x70}, chacha20poly1305.KeySize), algorithm.id)
			db, err := Open(opts)
			if err != nil {
				b.Fatal(err)
			}
			if err := db.Update(func(txn *Txn) error { return txn.Set([]byte("key"), []byte("value")) }); err != nil {
				b.Fatal(err)
			}
			if err := db.Close(); err != nil {
				b.Fatal(err)
			}
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				db, err := Open(opts)
				if err != nil {
					b.Fatal(err)
				}
				if err := db.View(func(txn *Txn) error {
					item, err := txn.Get([]byte("key"))
					if err != nil {
						return err
					}
					_, err = item.ValueCopy(nil)
					return err
				}); err != nil {
					b.Fatal(err)
				}
				if err := db.Close(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkEncryptedCompaction leaves three SST generations in L0 with
// automatic compactors disabled, then times their actual merge and
// re-encryption of inline values under each selected cipher.
func BenchmarkEncryptedCompaction(b *testing.B) {
	for _, algorithm := range []struct {
		name string
		id   EncryptionAlgorithm
	}{
		{name: "AES", id: EncryptionAES},
		{name: "XChaCha20Poly1305", id: EncryptionXChaCha20Poly1305},
	} {
		b.Run(algorithm.name, func(b *testing.B) {
			master := bytes.Repeat([]byte{0x71}, chacha20poly1305.KeySize)
			value := bytes.Repeat([]byte{0x72}, 256)
			b.SetBytes(2046 * int64(len(value)))
			for iteration := 0; iteration < b.N; iteration++ {
				b.StopTimer()
				opts := xchachaTestOptions(b.TempDir(), master, algorithm.id).
					WithValueThreshold(1 << 20).WithNumCompactors(0).
					WithNumLevelZeroTables(2)
				for generation := 0; generation < 3; generation++ {
					db, err := Open(opts)
					if err != nil {
						b.Fatal(err)
					}
					for item := 0; item < 682; item++ {
						var key [8]byte
						binary.BigEndian.PutUint64(key[:], uint64(generation*682+item))
						if err := db.Update(func(txn *Txn) error { return txn.Set(key[:], value) }); err != nil {
							b.Fatal(err)
						}
					}
					if err := db.Close(); err != nil {
						b.Fatal(err)
					}
				}
				db, err := Open(opts)
				if err != nil {
					b.Fatal(err)
				}
				if count := db.lc.levels[0].numTables(); count < 3 {
					b.Fatalf("expected three uncompacted L0 tables; got %d", count)
				}
				b.StartTimer()
				err = db.Flatten(1)
				b.StopTimer()
				if err != nil {
					b.Fatal(err)
				}
				if err := db.Close(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
