/*
 * SPDX-License-Identifier: Apache-2.0
 */

package table

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/dgraph-io/badger/v4/experimental/columnar"
	"github.com/dgraph-io/badger/v4/options"
	"github.com/dgraph-io/badger/v4/pb"
	"github.com/dgraph-io/badger/v4/y"
	"github.com/dgraph-io/ristretto/v2/z"
	"github.com/stretchr/testify/require"
)

func TestEncryptedRecordHasExactLength(t *testing.T) {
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
				original := bytes.Clone(b.curBlock.data[:b.curBlock.end])
				built := b.Done()
				require.Len(t, built.blockList, 1)
				finished := built.blockList[0]
				require.Len(t, finished.data, finished.end)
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
