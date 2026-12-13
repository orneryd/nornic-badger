//go:build !linux

/*
 * SPDX-FileCopyrightText: © 2017-2026 Istari Digital, Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

package y

import "os"

// ReserveMappedSpace leaves non-Linux mappings on their existing path.
func ReserveMappedSpace(_ *os.File, _, _ int64) error { return nil }
