// SPDX-License-Identifier: Apache-2.0

package table

import (
	"fmt"
	"testing"

	"github.com/dgraph-io/badger/v4/fb"
	"github.com/dgraph-io/badger/v4/options"
	"github.com/dgraph-io/badger/v4/pb"
	"github.com/dgraph-io/ristretto/v2"
	"github.com/stretchr/testify/require"
)

func TestVerifyChecksumWithEvictedEncryptedIndex(t *testing.T) {
	for _, codec := range []options.CompressionType{options.Snappy, options.ZSTD} {
		for _, algo := range []pb.EncryptionAlgo{pb.EncryptionAlgo_aes, pb.EncryptionAlgo_xchacha20_poly1305} {
			t.Run(fmt.Sprintf("codec=%d/cipher=%d", codec, algo), func(t *testing.T) {
				tbl, keys, rows := newIteratorBufferFixture(t, "checksum", codec, algo)
				cache, err := ristretto.NewCache[uint64, *fb.TableIndex](&ristretto.Config[uint64, *fb.TableIndex]{
					NumCounters: 1000, MaxCost: 1, BufferItems: 64,
				})
				require.NoError(t, err)
				defer cache.Close()
				original := tbl.opt.IndexCache
				tbl.opt.IndexCache = cache
				defer func() { tbl.opt.IndexCache = original }()

				// A production index cache can reject this table's encrypted index.
				// Verification must still finish without re-reading it per block,
				// and normal readers must see the same bytes afterwards.
				require.NoError(t, tbl.VerifyChecksum())
				cache.Wait()
				_, admitted := cache.Get(tbl.indexKey())
				require.False(t, admitted, "the oversized index should not be cached")
				require.NoError(t, tbl.VerifyChecksum())
				require.NoError(t, checkIteratorBufferScan(tbl, keys, rows, NOCACHE))
			})
		}
	}
}

func BenchmarkVerifyChecksumBlocks(b *testing.B) {
	for _, codec := range []options.CompressionType{options.Snappy, options.ZSTD} {
		for _, algo := range []pb.EncryptionAlgo{pb.EncryptionAlgo_aes, pb.EncryptionAlgo_xchacha20_poly1305} {
			b.Run(fmt.Sprintf("codec=%d/cipher=%d", codec, algo), func(b *testing.B) {
				tbl, _, _ := newIteratorBufferFixture(b, "checksum", codec, algo)
				b.SetBytes(int64(len(tbl.Data)))
				b.ReportAllocs()
				for b.Loop() {
					if err := tbl.VerifyChecksum(); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}
