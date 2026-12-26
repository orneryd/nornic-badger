/*
 * SPDX-License-Identifier: Apache-2.0
 */

package table

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"math/rand"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/klauspost/compress/s2"
	"github.com/stretchr/testify/require"

	"github.com/dgraph-io/badger/v4/fb"
	"github.com/dgraph-io/badger/v4/options"
	"github.com/dgraph-io/badger/v4/pb"
	"github.com/dgraph-io/badger/v4/y"
	"github.com/dgraph-io/ristretto/v2"
	"github.com/dgraph-io/ristretto/v2/z"
)

type tableKind struct {
	codec  options.CompressionType
	cipher string
}

func (k tableKind) String() string { return fmt.Sprintf("codec=%d/cipher=%s", k.codec, k.cipher) }

func (k tableKind) options(t testing.TB) Options {
	opts := Options{BlockSize: 4 << 10, BloomFalsePositive: 0.01, TableSize: 4 << 20,
		Compression: k.codec, ZSTDCompressionLevel: 1}
	switch k.cipher {
	case "aes":
		opts.DataKey = &pb.DataKey{Data: bytes.Repeat([]byte{7}, 32)}
	case "xchacha":
		opts.DataKey = &pb.DataKey{Data: bytes.Repeat([]byte{7}, 32),
			EncryptionAlgo: pb.EncryptionAlgo_xchacha20_poly1305}
	}
	if opts.DataKey != nil {
		cache, err := ristretto.NewCache(&ristretto.Config[uint64, *fb.TableIndex]{
			NumCounters: 1000, MaxCost: 1 << 20, BufferItems: 64})
		require.NoError(t, err)
		t.Cleanup(cache.Close)
		opts.IndexCache = cache
	}
	return opts
}

func forEachTableKind(run func(tableKind)) {
	for _, codec := range []options.CompressionType{options.None, options.Snappy, options.ZSTD, options.NornicColumnar} {
		for _, cipher := range []string{"none", "aes", "xchacha"} {
			run(tableKind{codec, cipher})
		}
	}
}

func numberedKey(i int) []byte {
	return y.KeyWithTs(binary.BigEndian.AppendUint64([]byte("key/"), uint64(i)), 1)
}

// halfRandomValue returns size bytes, the first of them random and the others zero.
func halfRandomValue(rng *rand.Rand, size, random int) y.ValueStruct {
	value := make([]byte, size)
	rng.Read(value[:random])
	return y.ValueStruct{Value: value}
}

// liveMemory returns the memory in use, also what a build with jemalloc has outside of the heap.
func liveMemory() int {
	runtime.GC()
	runtime.GC() // Two cycles empty a sync.Pool.
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return int(m.HeapAlloc) + int(z.NumAllocBytes())
}

// For values of 1,000 bytes a finished table takes at most half more memory than its file has
// bytes. Keys, offsets and hashes of the entries are part of that.
func TestFinishedTableMemory(t *testing.T) {
	forEachTableKind(func(kind tableKind) {
		for _, random := range []int{300, 1000} {
			t.Run(fmt.Sprintf("%s/random=%d", kind, random), func(t *testing.T) {
				rng := rand.New(rand.NewSource(1))
				b := NewTableBuilder(kind.options(t))
				for i := range 6000 {
					b.Add(numberedKey(i), halfRandomValue(rng, 1000, random), 0)
				}
				bd := b.Done()
				size, limit := bd.Size, bd.Size*3/2
				// Compare with and without the table, as the compressors keep memory of their own.
				finished := liveMemory()
				runtime.KeepAlive(bd)
				b.Close()
				held := finished - liveMemory()
				require.LessOrEqual(t, held, limit, "for a file of %d bytes", size)
				require.Greater(t, held, size*3/4, "for a file of %d bytes", size)
			})
		}
	})
}

// The pages of a table are at most an eighth larger than its records, with one page to spare
// where small records share it. That holds for all sizes of blocks and values, also just
// below and above the sizes that buffers have.
func TestPagesFollowRecords(t *testing.T) {
	random := make([]byte, 1<<20)
	rand.New(rand.NewSource(1)).Read(random)
	check := func(t *testing.T, opts Options, size, entries int) {
		b := NewTableBuilder(opts)
		defer b.Close()
		for i := range entries {
			b.Add(numberedKey(i), y.ValueStruct{Value: random[:size]}, 0)
		}
		bd := b.Done()
		records, pages, spare := 0, 0, 0
		add := func(size int) {
			records += size
			if size <= maxSharedRecord {
				spare = recordPageSize
			}
		}
		for _, block := range bd.blockList {
			require.Len(t, block.data, block.end)
			require.Equal(t, block.end, cap(block.data))
			require.Nil(t, block.buffer)
			add(block.end)
		}
		if opts.DataKey != nil {
			add(len(bd.index)) // Encrypted, it is one more record.
		}
		seen := map[*byte]bool{}
		for _, page := range b.pages {
			require.False(t, seen[&(*page)[0]], "a page is there twice")
			seen[&(*page)[0]] = true
			pages += len(*page)
		}
		require.LessOrEqual(t, pages, records+records/bufferSteps+spare, "values of %d bytes in blocks of %d", size, opts.BlockSize)
	}
	forEachTableKind(func(kind tableKind) {
		opts := kind.options(t)
		blockSizes := []int{4 << 10, 256 << 10}
		sizes := []int{20, 300, 2200, 4060, 4325, 4326, 17 << 10, maxSharedRecord - 300, maxSharedRecord, 100 << 10}
		if kind.codec == options.None {
			blockSizes = []int{1 << 10, 4 << 10, 32<<10 - padding, 32 << 10, 64 << 10, 256 << 10, 1 << 20}
			for size := 1 << 10; size < 512<<10; size++ {
				_, size = bufferClass(size)
				// The room of a block, its record and the value alone fill the buffer or just do not.
				sizes = append(sizes, size-padding-40, size-padding-20, size-50, size-30, size, size+1)
			}
		}
		for _, blockSize := range blockSizes {
			opts.BlockSize = blockSize
			t.Run(fmt.Sprintf("%s/block=%d", kind, blockSize), func(t *testing.T) {
				check(t, opts, 1, 1)
				for _, size := range sizes {
					check(t, opts, size, max(3, 1<<20/size))
				}
			})
		}
	})
}

// Shared pages lose the most if the next record is always one byte too long for their end.
func TestSharedPagesInTheWorstCase(t *testing.T) {
	b := NewTableBuilder(tableKind{}.options(t))
	defer b.Close()
	records := 0
	for range 400 {
		used := 0
		for used+2*maxSharedRecord <= recordPageSize {
			used += len(b.recordSpace(maxSharedRecord))
		}
		used += len(b.recordSpace(recordPageSize - maxSharedRecord - used + 1))
		records += used
	}
	require.Len(t, b.pages, 400)
	require.LessOrEqual(t, 400*recordPageSize, records+records/bufferSteps+recordPageSize)
}

// takeFreeBuffers takes everything out of the pools and overwrites it.
func takeFreeBuffers(t *testing.T) (count, size int) {
	seen := map[*byte]bool{}
	for class := range freeBuffers {
		for buf, ok := freeBuffers[class].Get().(*[]byte); ok; buf, ok = freeBuffers[class].Get().(*[]byte) {
			require.False(t, seen[&(*buf)[0]], "a buffer is free twice")
			seen[&(*buf)[0]] = true
			for i := range *buf {
				(*buf)[i] = 0xEE
			}
			count, size = count+1, size+len(*buf)
		}
	}
	return count, size
}

// A record can keep the buffer in which it was made. Then nobody else may get this buffer
// before Close, which gives it back once.
func TestFreeBuffersHoldNoRecord(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1)) // A pool gives out what other processors have only in part.
	random := make([]byte, 300<<10)
	rand.New(rand.NewSource(1)).Read(random)
	forEachTableKind(func(kind tableKind) {
		for _, size := range []int{1, 300, 1000, 4 << 10, 5000, 9 << 10, 17 << 10, 33 << 10, 256 << 10, 300 << 10} {
			for _, half := range []bool{false, true} { // A value of which half are zeros can be compressed.
				t.Run(fmt.Sprintf("%s/value=%d/half=%t", kind, size, half), func(t *testing.T) {
					value := bytes.Clone(random[:size])
					if half {
						clear(value[size/2:])
					}
					takeFreeBuffers(t)
					b := NewTableBuilder(kind.options(t))
					for i := range max(3, 200<<10/size) {
						b.Add(numberedKey(i), y.ValueStruct{Value: value}, 0)
					}
					bd := b.Done()
					before := make([]byte, bd.Size)
					bd.Copy(before)
					takeFreeBuffers(t)
					after := make([]byte, bd.Size)
					bd.Copy(after)
					require.True(t, bytes.Equal(before, after), "a free buffer was part of the table")
					pages := len(b.pages)
					b.Close()
					b.Close()
					count, _ := takeFreeBuffers(t)
					require.LessOrEqual(t, count, pages, "only the pages were left to give back")
				})
			}
		}
	})
}

// Close gives back exactly the pages and the buffer of an unfinished block, each of them once,
// and none of them was free before. That holds for every way in which a builder can end.
func TestCloseGivesBackEachBufferOnce(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	defer debug.SetGCPercent(debug.SetGCPercent(-1))
	takeAll := func(t *testing.T) map[*[]byte]bool {
		free := map[*[]byte]bool{}
		for class := range freeBuffers {
			for buf, ok := freeBuffers[class].Get().(*[]byte); ok; buf, ok = freeBuffers[class].Get().(*[]byte) {
				require.False(t, free[buf], "a buffer is free twice")
				free[buf] = true
			}
		}
		return free
	}
	// With the race detector a pool drops some of what it is given, on purpose.
	var probe sync.Pool
	keepsAll := true
	for range 64 {
		probe.Put(new(int))
		keepsAll = keepsAll && probe.Get() != nil
	}
	forEachTableKind(func(kind tableKind) {
		for _, end := range []string{"empty", "abandoned", "done", "refused"} {
			t.Run(fmt.Sprintf("%s/%s", kind, end), func(t *testing.T) {
				rng := rand.New(rand.NewSource(13))
				b := NewTableBuilder(kind.options(t))
				if end != "empty" {
					for i, size := range []int{1, 20, 17 << 10, maxSharedRecord - 46, maxSharedRecord, 32 << 10, 4000, 30 << 10, 64 << 10, 256 << 10, 1, 1 << 20} {
						b.Add(numberedKey(i), halfRandomValue(rng, size, size), 0)
					}
				}
				switch end {
				case "done":
					b.Done()
				case "refused":
					_, err := CreateTable(filepath.Join(t.TempDir(), "missing", "000001.sst"), b)
					require.Error(t, err)
				}
				b.waitForRecords()
				held := slices.Clone(b.pages)
				if b.curBlock.buffer != nil {
					held = append(held, b.curBlock.buffer)
				}
				free := takeAll(t)
				for _, buf := range held {
					require.False(t, free[buf], "a buffer was free while the builder had it")
				}
				b.Close()
				b.Close()
				free = takeAll(t)
				if keepsAll {
					require.Len(t, free, len(held))
				}
				for buf := range free {
					require.True(t, slices.Contains(held, buf), "a buffer that Close did not have")
				}
			})
		}
	})
}

// Free buffers have no limit, but two garbage collections without a builder take them all.
func TestClosedBuildersKeepNothing(t *testing.T) {
	forEachTableKind(func(kind tableKind) {
		t.Run(kind.String(), func(t *testing.T) {
			opts := kind.options(t)
			rng := rand.New(rand.NewSource(1))
			build := func() *Builder {
				b := NewTableBuilder(opts)
				for i := range 1000 {
					b.Add(numberedKey(i), halfRandomValue(rng, 4000, 4000), 0)
				}
				b.Done()
				return b
			}
			build().Close() // What the compressors keep for themselves is there from now on.
			before := liveMemory()
			var builders []*Builder
			for range 8 {
				builders = append(builders, build())
			}
			held := liveMemory() - before
			require.Greater(t, held, 8*4000*1000)
			for _, b := range builders {
				b.Close()
			}
			require.Less(t, liveMemory()-before, held/20)
			runtime.KeepAlive(builders)
		})
	})
}

func TestBufferClass(t *testing.T) {
	previous, _ := bufferClass(1)
	previous--
	for size := 1; size <= min(math.MaxInt/2, 4<<30-1); {
		class, length := bufferClass(size) // The smallest size of its class.
		require.Equal(t, previous+1, class)
		require.Less(t, class, len(freeBuffers))
		require.GreaterOrEqual(t, length, size)
		require.LessOrEqual(t, length, max(size+size/bufferSteps, 2*bufferSteps))
		last, same := bufferClass(length)
		require.Equal(t, []int{class, length}, []int{last, same}, "a buffer goes back where it came from")
		previous, size = class, length+1
	}
}

// Builders side by side share the buffers of their raw blocks. Every table must still hold
// its own entries, and each record what the codec makes of that block alone.
func TestTablesFromSharedBuffers(t *testing.T) {
	sizes := []int{0, 20, 700, 3000, 5000, 40 << 10, 256 << 10}
	build := func(opts Options, seed int64) ([]byte, []y.ValueStruct) {
		rng := rand.New(rand.NewSource(seed))
		b := NewTableBuilder(opts)
		defer b.Close()
		var values []y.ValueStruct
		for i := range 400 {
			size := sizes[rng.Intn(len(sizes)-1)]
			if i%97 == 0 {
				size = sizes[len(sizes)-1]
			}
			values = append(values, halfRandomValue(rng, size, size*rng.Intn(4)/3))
			b.Add(numberedKey(i), values[i], 0)
		}
		return b.Finish(), values
	}
	plain := tableKind{codec: options.None, cipher: "none"}
	plainOpts := plain.options(t)
	check := func(kind tableKind, opts Options, seed int64) error {
		data, values := build(opts, seed)
		tbl, err := OpenInMemoryTable(data, 1, &opts)
		if err != nil {
			return err
		}
		if err := tbl.VerifyChecksum(); err != nil {
			return err
		}
		it := tbl.NewIterator(NOCACHE)
		defer it.Close()
		n := 0
		for it.Rewind(); it.Valid(); it.Next() {
			if !bytes.Equal(it.Key(), numberedKey(n)) || !bytes.Equal(it.Value().Value, values[n].Value) {
				return fmt.Errorf("entry %d differs", n)
			}
			n++
		}
		if n != len(values) {
			return fmt.Errorf("%d entries of %d", n, len(values))
		}
		if kind.cipher != "none" {
			return nil // A fresh nonce makes each record different.
		}
		plainData, _ := build(plainOpts, seed)
		raw, err := OpenInMemoryTable(plainData, 2, &plainOpts)
		if err != nil {
			return err
		}
		if raw.offsetsLength() != tbl.offsetsLength() {
			return fmt.Errorf("%d blocks, %d without compression", tbl.offsetsLength(), raw.offsetsLength())
		}
		for i := range raw.offsetsLength() {
			block, err := blockBytes(raw, i)
			if err != nil {
				return err
			}
			switch kind.codec {
			case options.Snappy:
				block = s2.EncodeSnappy(nil, block)
			case options.ZSTD:
				block, err = y.ZSTDCompress(nil, block, 1)
			case options.NornicColumnar:
				block, err = compressColumnarBlock(block, 1)
			}
			if err != nil {
				return err
			}
			if record, err := blockBytes(tbl, i); err != nil || !bytes.Equal(block, record) {
				return fmt.Errorf("record %d differs, error %v", i, err)
			}
		}
		return nil
	}
	var wg sync.WaitGroup
	forEachTableKind(func(kind tableKind) {
		for seed := range int64(3) {
			opts := kind.options(t) // With an index cache of its own, as all tables have one number.
			wg.Add(1)
			go func() {
				defer wg.Done()
				if err := check(kind, opts, seed); err != nil {
					t.Errorf("%s seed %d: %v", kind, seed, err)
				}
			}()
		}
	})
	wg.Wait()
}

func blockBytes(tbl *Table, i int) ([]byte, error) {
	index, err := tbl.readTableIndex()
	if err != nil {
		return nil, err
	}
	var offset fb.BlockOffset
	if !index.Offsets(&offset, i) {
		return nil, fmt.Errorf("no block %d", i)
	}
	return tbl.read(int(offset.Offset()), int(offset.Len()))
}

// builderGoroutines counts the goroutines that encode blocks, of all builders.
func builderGoroutines() int {
	stacks := make([]byte, 8<<20)
	stacks = stacks[:runtime.Stack(stacks, true)]
	return bytes.Count(stacks, []byte("table.(*Builder).handleBlock("))
}

// requireBuilderGoroutines waits a moment, as goroutines start and end after they were told to.
func requireBuilderGoroutines(t *testing.T, want int) {
	t.Helper()
	for range 1000 {
		if builderGoroutines() == want {
			return
		}
		time.Sleep(time.Millisecond)
	}
	require.Equal(t, want, builderGoroutines())
}

// Close may come before and in the middle of a build, after a failed write and after the table
// was written, where it finds the builder closed. It ends the builder.
func TestCloseBuilder(t *testing.T) {
	forEachTableKind(func(kind tableKind) {
		t.Run(kind.String(), func(t *testing.T) {
			opts := kind.options(t)
			fill := func() *Builder {
				rng := rand.New(rand.NewSource(1))
				b := NewTableBuilder(opts)
				for i := range 500 {
					b.Add(numberedKey(i), halfRandomValue(rng, 1000, 300), 0)
				}
				return b
			}
			abandoned := fill()
			abandoned.Close()
			requireBuilderGoroutines(t, 0)
			require.Nil(t, abandoned.curBlock.buffer)
			require.True(t, abandoned.Empty())
			require.False(t, abandoned.ReachedCapacity())
			abandoned.Close()

			NewTableBuilder(opts).Close()
			requireBuilderGoroutines(t, 0)

			// A block that comes too late must not get into a table without its codec and cipher.
			abandoned.Add(numberedKey(0), y.ValueStruct{Value: []byte("late")}, 0)
			if kind.codec != options.None || kind.cipher != "none" {
				require.Panics(t, abandoned.finishBlock)
			}

			dir, written := t.TempDir(), fill()
			tbl, err := CreateTable(filepath.Join(dir, "000001.sst"), written)
			require.NoError(t, err)
			defer func() { require.NoError(t, tbl.DecrRef()) }()
			require.Nil(t, written.blockList)
			written.Close()
			require.NoError(t, tbl.VerifyChecksum())

			refused := fill()
			_, err = CreateTable(filepath.Join(dir, "missing", "000002.sst"), refused)
			require.Error(t, err)
			refused.Close()
			require.Nil(t, refused.blockList)
		})
	})
}

// A builder that encodes has two goroutines for each processor that the process can use,
// whether GOMAXPROCS or the machine sets the limit.
func TestBuilderGoroutinesFollowProcessors(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(0))
	for _, limit := range []int{1, 4 * runtime.NumCPU()} {
		runtime.GOMAXPROCS(limit)
		forEachTableKind(func(kind tableKind) {
			b := NewTableBuilder(kind.options(t))
			want := 2 * min(limit, runtime.NumCPU())
			if b.storesRawBlocks() {
				want = 0
			}
			requireBuilderGoroutines(t, want)
			b.Close()
			requireBuilderGoroutines(t, 0)
		})
	}
}

// BenchmarkBuilderTable builds tables of 4 MiB input one after the other, like a compaction.
// Sixteen tables of different values take turns.
func BenchmarkBuilderTable(b *testing.B) {
	for _, codec := range []options.CompressionType{options.None, options.Snappy, options.ZSTD} {
		for _, shape := range []struct{ from, to, random int }{
			{64, 64, 30}, {1 << 10, 1 << 10, 30}, {1 << 10, 1 << 10, 100}, {16 << 10, 16 << 10, 25}, {16 << 10, 16 << 10, 100},
			{48 << 10, 48 << 10, 100}, {256 << 10, 256 << 10, 100}, {33 << 10, 300 << 10, 100},
		} {
			b.Run(fmt.Sprintf("codec=%d/value=%d-%d/random=%d%%", codec, shape.from, shape.to, shape.random), func(b *testing.B) {
				opts := tableKind{codec: codec}.options(b)
				rng := rand.New(rand.NewSource(7))
				tables := make([][]y.ValueStruct, 16)
				for i := range tables {
					for total := 0; total < 4<<20; {
						size := shape.from + rng.Intn(shape.to-shape.from+1)
						tables[i] = append(tables[i], halfRandomValue(rng, size, size*shape.random/100))
						total += size
					}
				}
				keys := make([][]byte, (4<<20)/shape.from+1)
				for i := range keys {
					keys[i] = numberedKey(i)
				}
				b.SetBytes(4 << 20)
				b.ReportAllocs()
				n := 0
				for b.Loop() {
					builder := NewTableBuilder(opts)
					for i, value := range tables[n%len(tables)] {
						builder.Add(keys[i], value, 0)
					}
					builder.Done()
					builder.Close()
					n++
				}
			})
		}
	}
}
