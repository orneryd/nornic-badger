/*
 * SPDX-FileCopyrightText: © 2017-2026 Istari Digital, Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

package table

import "encoding/binary"

type encryptedRecordKind byte

const (
	encryptedDataBlock encryptedRecordKind = iota
	encryptedTableIndex
)

const tableIndexOrdinal = ^uint32(0)

// The kind separates blocks from indexes; the ordinal prevents ciphertext
// blocks from being silently exchanged within an SST.
func encryptedRecordAAD(kind encryptedRecordKind, ordinal uint32) [5]byte {
	var aad [5]byte
	aad[0] = byte(kind)
	binary.BigEndian.PutUint32(aad[1:], ordinal)
	return aad
}
