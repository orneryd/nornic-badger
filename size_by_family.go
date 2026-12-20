package badger

import (
	"fmt"

	"github.com/dgraph-io/badger/v4/table"
)

// ApproximateSizeByFirstByte returns stored SST bytes and unflushed memtable
// bytes grouped by the first byte of each key. It includes mixed-key SSTs and
// older tables without requiring a storage migration. Table measurements are
// cached per immutable SST; only the bounded set of current memtables is
// rescanned on each call. It is an estimate, not a count of live logical data.
func (db *DB) ApproximateSizeByFirstByte() ([256]uint64, error) {
	var sizes [256]uint64
	var tables []*table.Table
	for _, level := range db.lc.levels {
		level.RLock()
		for _, t := range level.tables {
			t.IncrRef()
			tables = append(tables, t)
		}
		level.RUnlock()
	}
	defer func() {
		for _, t := range tables {
			_ = t.DecrRef()
		}
	}()
	for _, t := range tables {
		byFamily, err := t.ApproximateSizeByFirstByte()
		if err != nil {
			return sizes, fmt.Errorf("badger: estimate table families: %w", err)
		}
		for _, family := range byFamily {
			sizes[family.FirstByte] += family.Bytes
		}
	}

	db.lock.RLock()
	memtables := make([]*memTable, 0, len(db.imm)+1)
	if db.mt != nil {
		db.mt.IncrRef()
		memtables = append(memtables, db.mt)
	}
	for _, mt := range db.imm {
		mt.IncrRef()
		memtables = append(memtables, mt)
	}
	db.lock.RUnlock()
	for _, mt := range memtables {
		itr := mt.sl.NewIterator()
		for itr.SeekToFirst(); itr.Valid(); itr.Next() {
			key := itr.Key()
			if len(key) == 0 {
				continue
			}
			sizes[key[0]] += uint64(len(key) + len(itr.Value().Value))
		}
		_ = itr.Close()
		mt.DecrRef()
	}
	return sizes, nil
}
