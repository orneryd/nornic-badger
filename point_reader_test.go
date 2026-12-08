/*
 * SPDX-FileCopyrightText: © 2017-2025 Istari Digital, Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

package badger

import (
	"bytes"
	"errors"
	"fmt"
	"testing"
)

func TestPointReaderSnapshotAndConflict(t *testing.T) {
	db, err := Open(DefaultOptions("").WithInMemory(true).WithLogger(nil))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	key := []byte("target")
	value := []byte("original")
	set := func(v []byte) {
		t.Helper()
		if err := db.Update(func(txn *Txn) error { return txn.Set(key, v) }); err != nil {
			t.Fatal(err)
		}
	}
	set(value)
	tx := db.NewTransaction(true)
	defer tx.Discard()
	var reader PointReader
	check := func(txn *Txn, key, expected []byte) {
		t.Helper()
		item, err := reader.Get(txn, key)
		if err != nil {
			t.Fatal(err)
		}
		err = item.Value(func(got []byte) error {
			if !bytes.Equal(got, expected) {
				return fmt.Errorf("got %q, want %q", got, expected)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	check(tx, key, value)
	set([]byte("committed after snapshot"))
	check(tx, key, value)
	pending := []byte("pending")
	if err := tx.Set([]byte("other"), pending); err != nil {
		t.Fatal(err)
	}
	check(tx, []byte("other"), pending)
	check(tx, key, value)
	if err := tx.Commit(); !errors.Is(err, ErrConflict) {
		t.Fatalf("want conflict after target changed, got %v", err)
	}
	newTx := db.NewTransaction(false)
	check(newTx, key, []byte("committed after snapshot"))
	newTx.Discard()
	if _, err := reader.Get(newTx, key); !errors.Is(err, ErrDiscardedTxn) {
		t.Fatalf("discarded transaction: %v", err)
	}
}
