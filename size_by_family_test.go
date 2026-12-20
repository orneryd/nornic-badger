package badger

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestApproximateSizeByFirstByteIncludesMemtableAndMixedSST(t *testing.T) {
	for _, mode := range []struct {
		name string
		algo EncryptionAlgorithm
		key  []byte
	}{
		{name: "plain"},
		{name: "aes", algo: EncryptionAES, key: bytes.Repeat([]byte{3}, 32)},
		{name: "xchacha", algo: EncryptionXChaCha20Poly1305, key: bytes.Repeat([]byte{4}, 32)},
	} {
		t.Run(mode.name, func(t *testing.T) {
			opts := DefaultOptions(t.TempDir()).WithLogger(nil).WithValueThreshold(1024)
			if mode.key != nil {
				opts = opts.WithEncryptionKey(mode.key).WithEncryptionAlgorithm(mode.algo).
					WithIndexCacheSize(8 << 20).WithBlockCacheSize(8 << 20)
			}
			open := func() *DB {
				db, err := Open(opts)
				require.NoError(t, err)
				return db
			}
			db := open()
			for _, key := range [][]byte{{1, 'a'}, {0x10, 'b'}} {
				require.NoError(t, db.Update(func(txn *Txn) error {
					return txn.Set(key, bytes.Repeat([]byte("data"), 12))
				}))
			}
			pending, err := db.ApproximateSizeByFirstByte()
			require.NoError(t, err)
			require.Positive(t, pending[1])
			require.Positive(t, pending[0x10])
			require.NoError(t, db.Close())

			db = open()
			defer func() { require.NoError(t, db.Close()) }()
			persisted, err := db.ApproximateSizeByFirstByte()
			require.NoError(t, err)
			require.Positive(t, persisted[1], "the mixed SST must retain the first family")
			require.Positive(t, persisted[0x10], "the mixed SST must retain the second family")
			again, err := db.ApproximateSizeByFirstByte()
			require.NoError(t, err)
			require.Equal(t, persisted, again, "cached SST accounting is stable")
		})
	}
}
