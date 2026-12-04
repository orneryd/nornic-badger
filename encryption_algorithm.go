/*
 * SPDX-FileCopyrightText: © 2017-2026 Istari Digital, Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

package badger

import (
	"fmt"

	"github.com/dgraph-io/badger/v4/pb"
)

// EncryptionAlgorithm selects the cipher for newly written Badger data files.
// Existing files keep the algorithm stored with their data key.
type EncryptionAlgorithm uint8

const (
	// EncryptionAES uses Badger's historical AES-CTR data-file format.
	EncryptionAES EncryptionAlgorithm = iota
	// EncryptionXChaCha20Poly1305 uses authenticated encryption for new SST and log records.
	EncryptionXChaCha20Poly1305
)

func (algorithm EncryptionAlgorithm) dataKeyAlgorithm() (pb.EncryptionAlgo, error) {
	switch algorithm {
	case EncryptionAES:
		return pb.EncryptionAlgo_aes, nil
	case EncryptionXChaCha20Poly1305:
		return pb.EncryptionAlgo_xchacha20_poly1305, nil
	default:
		return 0, fmt.Errorf("unsupported Badger encryption algorithm %d", algorithm)
	}
}

func validDataKeyAlgorithm(algorithm pb.EncryptionAlgo) bool {
	return algorithm == pb.EncryptionAlgo_aes ||
		algorithm == pb.EncryptionAlgo_xchacha20_poly1305
}
