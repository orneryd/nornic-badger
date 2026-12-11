/*
 * SPDX-FileCopyrightText: © 2017-2026 Istari Digital, Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

package table

import (
	"bytes"
	"testing"

	"github.com/dgraph-io/badger/v4/pb"
	"github.com/dgraph-io/ristretto/v2/z"
	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/chacha20poly1305"
)

func TestXChaChaTableCipherAuthenticatesBlocks(t *testing.T) {
	key := &pb.DataKey{
		Data:           bytes.Repeat([]byte{0x81}, chacha20poly1305.KeySize),
		EncryptionAlgo: pb.EncryptionAlgo_xchacha20_poly1305,
	}
	builder := &Builder{alloc: z.NewAllocator(1024, "xchacha-test"), opts: &Options{DataKey: key}}
	defer builder.alloc.Release()
	plain := []byte("table index and block data")
	encoded, err := builder.encrypt(plain, encryptedDataBlock, 0)
	require.NoError(t, err)
	require.Len(t, encoded, len(plain)+chacha20poly1305.Overhead+chacha20poly1305.NonceSizeX)

	table := &Table{opt: &Options{DataKey: key}}
	decoded, err := table.decrypt(encoded, false, encryptedDataBlock, 0)
	require.NoError(t, err)
	require.Equal(t, plain, decoded)

	badCiphertext := bytes.Clone(encoded)
	badCiphertext[0] ^= 1
	_, err = table.decrypt(badCiphertext, false, encryptedDataBlock, 0)
	require.Error(t, err)
	badNonce := bytes.Clone(encoded)
	badNonce[len(badNonce)-1] ^= 1
	_, err = table.decrypt(badNonce, false, encryptedDataBlock, 0)
	require.Error(t, err)
	_, err = table.decrypt(encoded[:chacha20poly1305.NonceSizeX], false, encryptedDataBlock, 0)
	require.Error(t, err)
	table.opt.DataKey = &pb.DataKey{
		EncryptionAlgo: key.EncryptionAlgo,
		Data:           bytes.Repeat([]byte{0x82}, chacha20poly1305.KeySize),
	}
	_, err = table.decrypt(encoded, false, encryptedDataBlock, 0)
	require.Error(t, err)
	table.opt.DataKey = key
	_, err = table.decrypt(encoded, false, encryptedTableIndex, tableIndexOrdinal)
	require.Error(t, err)
	// Ciphertext from block zero cannot replace block one, even under the
	// same data key and record kind.
	_, err = table.decrypt(encoded, false, encryptedDataBlock, 1)
	require.Error(t, err)
}

func TestXChaChaWholeTableReplayBoundary(t *testing.T) {
	key := &pb.DataKey{
		Data:           bytes.Repeat([]byte{0x83}, chacha20poly1305.KeySize),
		EncryptionAlgo: pb.EncryptionAlgo_xchacha20_poly1305,
	}
	builder := &Builder{alloc: z.NewAllocator(1024, "xchacha-replay-test"), opts: &Options{DataKey: key}}
	defer builder.alloc.Release()
	encoded, err := builder.encrypt([]byte("old valid block"), encryptedDataBlock, 0)
	require.NoError(t, err)
	// SST file identity is not bound to the tag, and the manifest is not
	// authenticated. A valid old block at the same ordinal remains valid.
	otherTable := &Table{opt: &Options{DataKey: key}}
	plain, err := otherTable.decrypt(encoded, false, encryptedDataBlock, 0)
	require.NoError(t, err)
	require.Equal(t, []byte("old valid block"), plain)
}
