/*
 * SPDX-License-Identifier: Apache-2.0
 */

package table

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"sync"
	"testing"

	"github.com/dgraph-io/badger/v4/fb"
	"github.com/dgraph-io/badger/v4/options"
	"github.com/dgraph-io/badger/v4/pb"
	"github.com/dgraph-io/badger/v4/y"
	"github.com/dgraph-io/ristretto/v2"
	"github.com/dgraph-io/ristretto/v2/z"
	"github.com/klauspost/compress/snappy"
	"github.com/stretchr/testify/require"
)

func newIteratorBufferFixture(t testing.TB, prefix string, codec options.CompressionType, algo pb.EncryptionAlgo) (*Table, [][]byte, [][]byte) {
	t.Helper()
	opts := getTestTableOptions()
	opts.Compression = codec
	opts.ZSTDCompressionLevel = 1
	opts.TableSize = 1 << 20
	opts.ChkMode = options.OnTableAndBlockRead
	if algo >= 0 {
		opts.DataKey = &pb.DataKey{Data: bytes.Repeat([]byte{45}, 32), EncryptionAlgo: algo}
	}
	cache, err := ristretto.NewCache[uint64, *fb.TableIndex](&ristretto.Config[uint64, *fb.TableIndex]{NumCounters: 1000, MaxCost: 4 << 20, BufferItems: 64})
	require.NoError(t, err)
	t.Cleanup(cache.Close)
	opts.IndexCache = cache
	rnd := rand.New(rand.NewSource(920))
	var keys, rows [][]byte
	build := NewTableBuilder(opts)
	for i := 0; i < 192; i++ {
		sz := []int{12 << 10, 128, 80 << 10, 900}[i%4]
		if i == 37 {
			sz = 450 << 10
		}
		row := make([]byte, sz)
		_, err = rnd.Read(row[:sz/2])
		require.NoError(t, err)
		key := y.KeyWithTs([]byte(fmt.Sprintf("%s-%05d", prefix, i)), 1)
		rows = append(rows, row)
		keys = append(keys, key)
		build.Add(key, y.ValueStruct{Value: row}, 0)
	}
	data := build.Finish()
	build.Close()
	tbl, err := OpenInMemoryTable(data, 27, &opts)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, tbl.DecrRef()) })
	return tbl, keys, rows
}

func checkIteratorBufferScan(t *Table, keys, rows [][]byte, flags int) error {
	it := t.NewIterator(flags)
	defer it.Close()
	i := 0
	for it.Rewind(); it.Valid(); it.Next() {
		j := i
		if flags&REVERSED != 0 {
			j = len(keys) - 1 - i
		}
		if j < 0 || j >= len(keys) || !bytes.Equal(it.Key(), keys[j]) || !bytes.Equal(it.Value().Value, rows[j]) {
			return fmt.Errorf("row %d differed", i)
		}
		i++
	}
	if i != len(keys) || !errors.Is(it.err, io.EOF) {
		return fmt.Errorf("read %d rows: %v", i, it.err)
	}
	for _, i := range []int{10, 191, 0, 37, 150, 42} {
		it.Seek(keys[i])
		if !it.Valid() || !bytes.Equal(it.Key(), keys[i]) || !bytes.Equal(it.Value().Value, rows[i]) {
			return fmt.Errorf("seek row %d differed", i)
		}
	}
	return nil
}
func TestIndependentBlockBufferScans(t *testing.T) {
	for _, codec := range []options.CompressionType{options.None, options.Snappy, options.ZSTD, options.NornicColumnar} {
		for _, algo := range []pb.EncryptionAlgo{-1, pb.EncryptionAlgo_aes, pb.EncryptionAlgo_xchacha20_poly1305} {
			t.Run(fmt.Sprintf("%d-%d", codec, algo), func(t *testing.T) {
				tbl, keys, rows := newIteratorBufferFixture(t, "entry", codec, algo)
				var wg sync.WaitGroup
				result := make(chan error, 3)
				for _, flags := range []int{NOCACHE, NOCACHE | REVERSED, 0} {
					wg.Add(1)
					go func() { defer wg.Done(); result <- checkIteratorBufferScan(tbl, keys, rows, flags) }()
				}
				wg.Wait()
				close(result)
				for err := range result {
					require.NoError(t, err)
				}
			})
		}
	}
}
func BenchmarkSequentialBlockBufferScan(b *testing.B) {
	for _, codec := range []options.CompressionType{options.Snappy, options.ZSTD} {
		for _, algo := range []pb.EncryptionAlgo{pb.EncryptionAlgo_aes, pb.EncryptionAlgo_xchacha20_poly1305} {
			b.Run(fmt.Sprintf("%d-%d", codec, algo), func(b *testing.B) {
				tbl, keys, rows := newIteratorBufferFixture(b, "entry", codec, algo)
				b.ReportAllocs()
				for b.Loop() {
					if err := checkIteratorBufferScan(tbl, keys, rows, NOCACHE); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

func TestSequentialReaderTransfersOnlyPrivateBlocks(t *testing.T) {
	tbl, keys, rows := newIteratorBufferFixture(t, "entry", options.Snappy, pb.EncryptionAlgo_xchacha20_poly1305)
	it := tbl.NewIterator(NOCACHE)
	defer it.Close()
	it.Rewind()
	held := it.bi.block
	require.True(t, held.incrRef())
	defer held.decrRef()
	saved := bytes.Clone(held.data)
	first := it.ValueCopy()
	var previous *Block
	reused := 0
	for j := 0; it.Valid(); j++ {
		b := it.bi.block
		if previous != nil && previous != b && &previous.data[0] == &b.data[0] {
			reused++
		}
		if b != held {
			require.False(t, &b.data[0] == &held.data[0])
		}
		require.Equal(t, keys[j], it.Key())
		require.Equal(t, rows[j], it.Value().Value)
		previous = b
		it.Next()
	}
	require.Equal(t, rows[0], first.Value)
	require.Equal(t, saved, held.data)
	require.NoError(t, held.verifyCheckSum())
	require.Positive(t, reused, "sequential uniquely owned decoded blocks should recycle their allocation")
}

func TestBlockBufferTransferBounds(t *testing.T) {
	for _, n := range []int{128 << 10, (128 << 10) + 1} {
		b := &Block{data: z.Calloc(n, "TestBlockBufferTransferBounds"), freeMe: true}
		b.ref.Store(1)
		NumBlocks.Add(1)
		v := b.release(true)
		if n > 128<<10 {
			require.Nil(t, v)
		} else {
			require.Len(t, v, n)
			z.Free(v)
		}
	}
	tbl := &Table{opt: &Options{Compression: options.Snappy}}
	original := bytes.Repeat([]byte("a"), 16<<10)
	spare := z.Calloc(64<<10, "TestBlockBufferTransferBounds")
	copy(spare, bytes.Repeat([]byte{0xa5}, len(spare)))
	storage := &spare[0]
	b := &Block{data: snappy.Encode(nil, original)}
	require.NoError(t, tbl.decompressInto(b, &spare))
	defer z.Free(b.data)
	require.True(t, b.freeMe)
	require.Nil(t, spare)
	require.Same(t, storage, &b.data[0])
	require.Equal(t, original, b.data)
	require.True(t, bytes.Equal(b.data[len(b.data):cap(b.data)], make([]byte, cap(b.data)-len(b.data))))
}

func TestBlockBufferCacheEviction(t *testing.T) {
	tbl, keys, values := newIteratorBufferFixture(t, "entry", options.Snappy, pb.EncryptionAlgo_aes)
	cache, err := ristretto.NewCache[[]byte, *Block](&ristretto.Config[[]byte, *Block]{NumCounters: 10000, MaxCost: 16 << 20, BufferItems: 64, OnExit: BlockEvictHandler})
	require.NoError(t, err)
	tbl.opt.BlockCache = cache
	defer func() { tbl.opt.BlockCache = nil; cache.Close() }()
	// The iterator must run through both cache hits and privately decoded misses.
	held, err := tbl.block(1, true)
	require.NoError(t, err)
	defer held.decrRef()
	cache.Wait()
	cached, ok := cache.Get(tbl.blockCacheKey(1))
	require.True(t, ok)
	require.Same(t, held, cached)
	prior := bytes.Clone(held.data)
	for _, flags := range []int{NOCACHE, NOCACHE | REVERSED} {
		require.NoError(t, checkIteratorBufferScan(tbl, keys, values, flags))
	}
	cache.Del(tbl.blockCacheKey(1))
	cache.Wait()
	require.Equal(t, prior, held.data)
	require.NoError(t, held.verifyCheckSum())
}

func TestDecompressionErrorPreservesOwnedInput(t *testing.T) {
	for _, codec := range []options.CompressionType{options.Snappy, options.ZSTD} {
		t.Run(fmt.Sprint(codec), func(t *testing.T) {
			input := z.Calloc(16, "TestDecompressionError")
			copy(input, bytes.Repeat([]byte{0xff}, len(input)))
			defer z.Free(input)
			b := &Block{data: input, freeMe: true}
			before := z.NumAllocBytes()
			tbl := &Table{opt: &Options{Compression: codec, BlockSize: 4096}}
			require.Error(t, tbl.decompress(b))
			require.True(t, b.freeMe)
			require.Len(t, b.data, len(input))
			require.Same(t, &input[0], &b.data[0])
			require.Equal(t, before, z.NumAllocBytes())
		})
	}
}

func TestDecryptErrorReleasesOwnedDestination(t *testing.T) {
	tbl := &Table{opt: &Options{DataKey: &pb.DataKey{EncryptionAlgo: pb.EncryptionAlgo_aes, Data: []byte{1}}}}
	before := z.NumAllocBytes()
	_, err := tbl.decrypt(make([]byte, 64), true, encryptedDataBlock, 0)
	require.Error(t, err)
	require.Equal(t, before, z.NumAllocBytes())
}

func TestConcatIteratorReleasesInactiveBlockBuffers(t *testing.T) {
	var tables []*Table
	var keys, values [][]byte
	for _, prefix := range []string{"a", "b", "c"} {
		tbl, k, v := newIteratorBufferFixture(t, prefix, options.Snappy, pb.EncryptionAlgo_aes)
		tables = append(tables, tbl)
		keys = append(keys, k...)
		values = append(values, v...)
	}
	for _, flags := range []int{NOCACHE, NOCACHE | REVERSED} {
		it := NewConcatIterator(tables, flags)
		func() {
			defer it.Close()
			for i := 0; i < 2; i++ {
				it.Rewind()
				for row := 0; row < len(keys); row++ {
					n := row
					if flags&REVERSED != 0 {
						n = len(keys) - row - 1
					}
					require.True(t, it.Valid())
					require.Equal(t, keys[n], it.Key())
					require.Equal(t, values[n], it.Value().Value)
					for _, child := range it.iters {
						if child != nil && child != it.cur {
							require.Zero(t, cap(child.decryptScratch), "an inactive table still retains decrypted input")
							require.Nil(t, child.bi.block, "an inactive table still owns a decoded block")
							require.Nil(t, child.bi.val)
						}
					}
					it.Next()
				}
				require.False(t, it.Valid())
				for _, n := range []int{0, len(keys) - 1, 200, 10} {
					it.Seek(keys[n])
					require.True(t, it.Valid())
					require.Equal(t, values[n], it.Value().Value)
				}
			}
		}()
	}
}
