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

func TestPointReaderScratchFindsSnapshotAcrossLSM(t *testing.T) {
	opts := DefaultOptions(t.TempDir()).WithLogger(nil)
	db, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	write := func(key string, value []byte) {
		t.Helper()
		if err := db.Update(func(txn *Txn) error { return txn.Set([]byte(key), value) }); err != nil {
			t.Fatal(err)
		}
	}
	first := bytes.Repeat([]byte("first"), 128)
	other := bytes.Repeat([]byte("second"), 171)
	write("first", first)
	write("other", other)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	tx := db.NewTransaction(false)
	defer tx.Discard()
	write("first", []byte("newer than the snapshot"))
	var point PointReader
	for _, key := range []string{"first", "other", "first"} {
		regular, err := tx.Get([]byte(key))
		if err != nil {
			t.Fatal(err)
		}
		want, err := regular.ValueCopy(nil)
		if err != nil {
			t.Fatal(err)
		}
		reused, err := point.Get(tx, []byte(key))
		if err != nil {
			t.Fatal(err)
		}
		if err := reused.Value(func(got []byte) error {
			if !bytes.Equal(got, want) {
				return fmt.Errorf("point reader disagreed for %s", key)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	if len(point.sstScratch.winner)+len(point.sstScratch.candidate) == 0 {
		t.Fatal("point reads did not use the SST scratch")
	}
}
