/*
 * SPDX-FileCopyrightText: © 2017-2026 Istari Digital, Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

package y

import (
	"os"

	"golang.org/x/sys/unix"
)

// ReserveMappedSpace backs a previously unused, zero-filled region of a
// writable mapping before touching it. Truncate sets only the logical size.
// A mapped store into a hole on a full filesystem delivers SIGBUS instead of
// returning ENOSPC. Never use this on bytes containing data.
func ReserveMappedSpace(f *os.File, start, end int64) error {
	if start >= end {
		return nil
	}
	for {
		err := unix.Fallocate(int(f.Fd()), unix.FALLOC_FL_KEEP_SIZE, start, end-start)
		switch err {
		case nil:
			return nil
		case unix.EINTR:
			continue
		case unix.ENOSYS, unix.EOPNOTSUPP:
			// Some filesystems do not implement fallocate. Materialize the new
			// range with checked file writes instead of faulting in sparse pages.
			for start < end {
				n, err := f.WriteAt(zeroPages[:min(end-start, int64(len(zeroPages)))], start)
				if err != nil {
					return err
				}
				start += int64(n)
			}
			return nil
		default:
			return &os.PathError{Op: "fallocate", Path: f.Name(), Err: err}
		}
	}
}

var zeroPages [64 << 10]byte
