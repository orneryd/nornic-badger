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
	encoded, err := builder.encrypt(plain, encryptedDataBlock)
	require.NoError(t, err)
	require.Len(t, encoded, len(plain)+chacha20poly1305.Overhead+chacha20poly1305.NonceSizeX)

	table := &Table{opt: &Options{DataKey: key}}
	decoded, err := table.decrypt(encoded, false, encryptedDataBlock)
	require.NoError(t, err)
	require.Equal(t, plain, decoded)

	badCiphertext := bytes.Clone(encoded)
	badCiphertext[0] ^= 1
	_, err = table.decrypt(badCiphertext, false, encryptedDataBlock)
	require.Error(t, err)
	badNonce := bytes.Clone(encoded)
	badNonce[len(badNonce)-1] ^= 1
	_, err = table.decrypt(badNonce, false, encryptedDataBlock)
	require.Error(t, err)
	_, err = table.decrypt(encoded[:chacha20poly1305.NonceSizeX], false, encryptedDataBlock)
	require.Error(t, err)
	wrongKey := *key
	wrongKey.Data = bytes.Repeat([]byte{0x82}, chacha20poly1305.KeySize)
	table.opt.DataKey = &wrongKey
	_, err = table.decrypt(encoded, false, encryptedDataBlock)
	require.Error(t, err)
	table.opt.DataKey = key
	_, err = table.decrypt(encoded, false, encryptedTableIndex)
	require.Error(t, err)
}
