package table

import (
	"fmt"

	"github.com/dgraph-io/badger/v4/fb"
)

// FirstByteSize is one key family's estimated share of an SST file.
type FirstByteSize struct {
	FirstByte byte
	Bytes     uint64
}

// ApproximateSizeByFirstByte apportions this immutable SST's physical file
// bytes among the first bytes of its keys. Most blocks need only their index
// entry; only blocks spanning two families are decoded. The result is cached
// for the lifetime of the table, including tables loaded from older stores.
// Callers must treat the returned slice as read-only.
func (t *Table) ApproximateSizeByFirstByte() ([]FirstByteSize, error) {
	if cached := t.familySizes.Load(); cached != nil {
		return *cached, nil
	}
	var sizes [256]uint64
	blocks := t.offsetsLength()
	if blocks == 0 {
		return nil, nil
	}
	index := t.fetchIndex()
	var current, next fb.BlockOffset
	var blockBytes uint64
	for i := 0; i < blocks; i++ {
		if !index.Offsets(&current, i) {
			return nil, fmt.Errorf("table %d: missing block offset %d", t.ID(), i)
		}
		start := current.KeyBytes()
		if len(start) == 0 {
			return nil, fmt.Errorf("table %d: empty block key %d", t.ID(), i)
		}
		endFamily := byte(0)
		if i+1 < blocks {
			if !index.Offsets(&next, i+1) || len(next.KeyBytes()) == 0 {
				return nil, fmt.Errorf("table %d: missing next block key %d", t.ID(), i+1)
			}
			endFamily = next.KeyBytes()[0]
		} else if biggest := t.Biggest(); len(biggest) != 0 {
			endFamily = biggest[0]
		}
		length := uint64(current.Len())
		blockBytes += length
		if start[0] == endFamily {
			sizes[start[0]] += length
			continue
		}
		// A family boundary inside one block is uncommon. Attribute the
		// compressed block in proportion to the resident key and value bytes.
		block, err := t.block(i, false)
		if err != nil {
			return nil, fmt.Errorf("table %d: read mixed block %d: %w", t.ID(), i, err)
		}
		itr := blockIterator{block: block, data: block.data[:block.entriesIndexStart], entryOffsets: block.entryOffsets}
		var weights [256]uint64
		var total uint64
		for itr.seekToFirst(); itr.Valid(); itr.next() {
			if len(itr.key) == 0 {
				continue
			}
			weight := uint64(len(itr.key) + len(itr.val))
			weights[itr.key[0]] += weight
			total += weight
		}
		itr.Close()
		if total == 0 {
			sizes[start[0]] += length
			continue
		}
		var assigned uint64
		for family, weight := range weights {
			if weight == 0 {
				continue
			}
			share := length * weight / total
			sizes[family] += share
			assigned += share
		}
		sizes[start[0]] += length - assigned
	}
	// Include the SST index, filter and footer without counting the
	// uncompressed representation as a second physical copy.
	fileBytes := uint64(t.Size())
	if blockBytes > 0 && fileBytes > blockBytes {
		extra := fileBytes - blockBytes
		var assigned uint64
		for family, n := range sizes {
			if n == 0 {
				continue
			}
			share := extra * n / blockBytes
			sizes[family] += share
			assigned += share
		}
		sizes[t.Smallest()[0]] += extra - assigned
	}
	// Most SSTs contain one family. Keep their retained accounting small
	// instead of retaining a 2 KiB dense array for every table.
	result := make([]FirstByteSize, 0, 2)
	for family, n := range sizes {
		if n != 0 {
			result = append(result, FirstByteSize{FirstByte: byte(family), Bytes: n})
		}
	}
	if t.familySizes.CompareAndSwap(nil, &result) {
		return result, nil
	}
	return *t.familySizes.Load(), nil
}
