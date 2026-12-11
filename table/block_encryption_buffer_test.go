/*
 * SPDX-License-Identifier: Apache-2.0
 */

package table

import (
	"bytes"
	"crypto/aes"
	"fmt"
	"testing"

	"github.com/dgraph-io/badger/v4/experimental/columnar"
	"github.com/dgraph-io/badger/v4/options"
	"github.com/dgraph-io/badger/v4/pb"
	"github.com/dgraph-io/badger/v4/y"
	"github.com/dgraph-io/ristretto/v2/z"
	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/chacha20poly1305"
)

func TestBuilderReusesOwnedBlockForEncryption(t *testing.T) {
	for _, algorithm := range []pb.EncryptionAlgo{pb.EncryptionAlgo_aes, pb.EncryptionAlgo_xchacha20_poly1305} {
		for _, codec := range []options.CompressionType{options.None, options.Snappy, options.ZSTD, options.NornicColumnar} {
			t.Run(fmt.Sprintf("%s/%d", algorithm, codec), func(t *testing.T) {
				opts := getTestTableOptions()
				opts.Compression = codec
				opts.ZSTDCompressionLevel = 1
				opts.DataKey = &pb.DataKey{EncryptionAlgo: algorithm, Data: bytes.Repeat([]byte{0x36}, 32)}
				opts.ValueColumns = func(_ []byte, value y.ValueStruct) []columnar.Span {
					return []columnar.Span{{Start: 1, Length: len(value.Value) - 1, Column: 42}}
				}
				b := NewTableBuilder(opts)
				defer b.Close()
				value := y.ValueStruct{Value: bytes.Repeat([]byte("small value "), 24)}
				for i := 0; i < 6; i++ {
					b.Add(y.KeyWithTs([]byte(fmt.Sprintf("key%d", i)), 1), value, 0)
				}
				if codec == options.NornicColumnar {
					require.Len(t, b.curBlock.columns, 6)
				}
				raw := b.curBlock.data
				original := bytes.Clone(raw[:b.curBlock.end])
				built := b.Done()
				require.Len(t, built.blockList, 1)
				finished := built.blockList[0]
				// The arena owns raw until Close, so a fresh allocation cannot
				// have the same address. Both cipher layouts fit this block.
				require.Same(t, &raw[0], &finished.data[0])
				reader := &Table{opt: &opts}
				decoded, err := reader.decrypt(finished.data[:finished.end], false, encryptedDataBlock, 0)
				require.NoError(t, err)
				block := &Block{data: decoded}
				require.NoError(t, reader.decompress(block))
				if block.freeMe {
					defer z.Free(block.data)
				}
				require.GreaterOrEqual(t, len(block.data), len(original))
				require.Equal(t, original, block.data[:len(original)])
			})
		}
	}
}

func TestConsumedBlockLengthBoundsCipherOutput(t *testing.T) {
	for _, tc := range []struct {
		cipher   pb.EncryptionAlgo
		overhead int
	}{
		{pb.EncryptionAlgo_aes, aes.BlockSize},
		{pb.EncryptionAlgo_xchacha20_poly1305, chacha20poly1305.NonceSizeX + chacha20poly1305.Overhead},
	} {
		for _, delta := range []int{-1, 0, 1} {
			for _, inPlace := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/%+d/inPlace=%t", tc.cipher, delta, inPlace), func(t *testing.T) {
					opts := &Options{DataKey: &pb.DataKey{Data: bytes.Repeat([]byte{13}, 32), EncryptionAlgo: tc.cipher}}
					b := &Builder{opts: opts, alloc: z.NewAllocator(4096, "block reuse boundary")}
					defer b.alloc.Release()
					source := bytes.Repeat([]byte{9, 5, 16}, 513)
					want := bytes.Clone(source)
					need := len(source) + tc.overhead
					arena := bytes.Repeat([]byte{0x57}, need+delta+64)
					owned := arena[32 : 32+need+delta]
					if inPlace {
						source = owned[:len(source)]
						copy(source, want)
					}
					before := bytes.Clone(arena)
					encoded, err := b.encryptInto(source, owned, encryptedDataBlock, 19)
					require.NoError(t, err)
					require.Len(t, encoded, need)
					require.Equal(t, delta >= 0, &encoded[0] == &owned[0])
					if !inPlace || delta < 0 {
						require.Equal(t, want, source)
					}
					if delta < 0 {
						require.Equal(t, before, arena)
					}
					require.Equal(t, bytes.Repeat([]byte{0x57}, 32), arena[:32])
					require.Equal(t, before[32+need:], arena[32+need:])
					if delta >= 0 {
						require.Equal(t, len(encoded), cap(encoded))
					}
					decoded, err := (&Table{opt: opts}).decrypt(encoded, false, encryptedDataBlock, 19)
					require.NoError(t, err)
					require.Equal(t, want, decoded)
				})
			}
		}
	}
}
