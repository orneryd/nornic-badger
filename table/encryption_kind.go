/*
 * SPDX-FileCopyrightText: © 2017-2026 Istari Digital, Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

package table

type encryptedRecordKind byte

const (
	encryptedDataBlock encryptedRecordKind = iota
	encryptedTableIndex
)
