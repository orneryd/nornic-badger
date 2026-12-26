/*
 * SPDX-FileCopyrightText: © 2017-2025 Istari Digital, Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

package table

import (
	"crypto/aes"
	"crypto/rand"
	"errors"
	"fmt"
	"math"
	"math/bits"
	"runtime"
	"sync"
	"sync/atomic"
	"unsafe"

	fbs "github.com/google/flatbuffers/go"
	"github.com/klauspost/compress/s2"
	"google.golang.org/protobuf/proto"

	"github.com/dgraph-io/badger/v4/experimental/columnar"
	"github.com/dgraph-io/badger/v4/fb"
	"github.com/dgraph-io/badger/v4/options"
	"github.com/dgraph-io/badger/v4/pb"
	"github.com/dgraph-io/badger/v4/y"
	"golang.org/x/crypto/chacha20poly1305"
)

const (
	KB = 1024
	MB = KB * 1024

	// Room for the footer of a block with a single entry: offset, number of entries, checksum
	// and its length. With more entries the footer is part of BlockSize.
	padding = 32
)

type header struct {
	overlap uint16 // Overlap with base key.
	diff    uint16 // Length of the diff.
}

const headerSize = uint16(unsafe.Sizeof(header{}))

// Encode encodes the header.
func (h header) Encode() []byte {
	var b [4]byte
	*(*header)(unsafe.Pointer(&b[0])) = h
	return b[:]
}

// Decode decodes the header.
func (h *header) Decode(buf []byte) {
	// Copy over data from buf into h. Using *h=unsafe.pointer(...) leads to
	// pointer alignment issues. See https://github.com/dgraph-io/badger/issues/1096
	// and comment https://github.com/dgraph-io/badger/pull/1097#pullrequestreview-307361714
	copy(((*[headerSize]byte)(unsafe.Pointer(h))[:]), buf[:headerSize])
}

// freeBuffers holds the memory that builders have given back, by the class of its size. Raw
// blocks and the output of compressors return as soon as they have been read for the last
// time, records when their table has been copied. All builders of the process share it, and
// it has no limit of its own: what is not taken again is gone after two garbage collections.
var freeBuffers [32 * bufferSteps]sync.Pool

// bufferSteps is how many sizes buffers have from one power of two to the next. A buffer, and
// with it a page, is larger than its content by one part in bufferSteps at most. The smallest
// has twice as many bytes.
const bufferSteps = 8

// bufferClass returns the class of the smallest buffer for size bytes, and its length.
func bufferClass(size int) (class, length int) {
	last := max(size, 2*bufferSteps) - 1
	shift := bits.Len(uint(last)) - bits.Len(bufferSteps)
	steps := last >> shift // At least bufferSteps, one less than what the buffer has.
	return bufferSteps*(shift-1) + steps, (steps + 1) << shift
}

// takeBuffer returns a buffer of at least size bytes with any content.
func takeBuffer(size int) *[]byte {
	class, length := bufferClass(size)
	if buf, ok := freeBuffers[class].Get().(*[]byte); ok {
		return buf
	}
	buf := make([]byte, length)
	return &buf
}

func returnBuffer(buf *[]byte) {
	class, _ := bufferClass(len(*buf))
	freeBuffers[class].Put(buf)
}

const (
	// recordPageSize is the size of the pages that small records share. If each page were
	// larger than the one before, up to half of a table's memory would lie unused.
	recordPageSize = 256 << 10
	// maxSharedRecord limits what the end of a shared page can lose to one part in bufferSteps
	// of the rest. Larger records never share a page.
	maxSharedRecord = recordPageSize / (bufferSteps + 1)
)

// bblock represents a block of the table. Its data is the raw block first and then the
// record, which is what the file will hold and lives until the table has been copied.
type bblock struct {
	columns      []columnar.Span
	data         []byte
	buffer       *[]byte  // Of the raw block. Nil if data is the record.
	baseKey      []byte   // Base key for the current block.
	entryOffsets []uint32 // Offsets of entries present in current block.
	end          int      // Points to the end offset of the block.
	ordinal      uint32   // Position in the finished SST.
}

// Builder is used in building a table.
type Builder struct {
	curBlock         *bblock
	compressedSize   atomic.Uint32
	uncompressedSize atomic.Uint32

	lenOffsets    uint32
	keyHashes     []uint32 // Used for building the bloomfilter.
	opts          *Options
	maxVersion    uint64
	onDiskSize    uint32
	staleDataSize int

	// Used to concurrently compress/encrypt blocks.
	wg        sync.WaitGroup
	blockChan chan *bblock // Nil if the file takes the raw blocks as they are.
	encoded   sync.Once    // The queue is closed and empty.
	blockList []*bblock

	// Memory of the records, given back by Close.
	pagesLock sync.Mutex
	pages     []*[]byte

	sharedLock sync.Mutex
	shared     []byte // The last page for small records.
	sharedUsed int
}

// keepPage makes a buffer a page of the table.
func (b *Builder) keepPage(page *[]byte) []byte {
	b.pagesLock.Lock()
	defer b.pagesLock.Unlock()
	b.pages = append(b.pages, page)
	return *page
}

// recordSpace returns room for a record of size bytes, which is its final length.
func (b *Builder) recordSpace(size int) []byte {
	if size > maxSharedRecord {
		return b.keepPage(takeBuffer(size))[:size:size]
	}
	b.sharedLock.Lock()
	defer b.sharedLock.Unlock()
	if len(b.shared)-b.sharedUsed < size {
		b.shared, b.sharedUsed = b.keepPage(takeBuffer(recordPageSize)), 0
	}
	b.sharedUsed += size
	return b.shared[b.sharedUsed-size : b.sharedUsed : b.sharedUsed]
}

// keepRecord makes data, which has its final length, a record of the table. If the buffer
// that data begins is no larger than a page may be, it becomes the page of the record.
// Otherwise data is copied, and the buffer stays with the caller.
func (b *Builder) keepRecord(data []byte, buffer *[]byte) (record []byte, taken bool) {
	size := len(data)
	if buffer != nil && len(*buffer) <= size+size/bufferSteps && &data[0] == &(*buffer)[0] {
		return b.keepPage(buffer)[:size:size], true
	}
	record = b.recordSpace(size)
	copy(record, data)
	return record, false
}

// setRecord replaces the raw block by its record. The buffer of the raw block is free again.
func (bb *bblock) setRecord(record []byte) {
	if bb.buffer != nil {
		returnBuffer(bb.buffer)
	}
	bb.buffer, bb.columns = nil, nil
	bb.data, bb.end = record, len(record)
}

// startBlock gives the current block all the room it will need, for a first entry of the
// given size. More entries follow only as long as the block stays within BlockSize.
func (b *Builder) startBlock(firstEntry int) {
	b.curBlock.buffer = takeBuffer(max(b.opts.BlockSize, firstEntry+padding))
	b.curBlock.data = *b.curBlock.buffer
}

func (b *Builder) allocate(need int) []byte {
	bb := b.curBlock
	bb.end += need
	return bb.data[bb.end-need : bb.end]
}

// append appends to curBlock.data
func (b *Builder) append(data []byte) {
	dst := b.allocate(len(data))
	y.AssertTrue(len(data) == copy(dst, data))
}

// NewTableBuilder makes a new TableBuilder.
func NewTableBuilder(opts Options) *Builder {
	b := &Builder{opts: &opts, curBlock: &bblock{}}
	b.opts.tableCapacity = uint64(float64(b.opts.TableSize) * 0.95)

	// If encryption or compression is not enabled, do not start compression/encryption goroutines.
	if b.storesRawBlocks() {
		return b
	}

	count := 2 * runtime.NumCPU()
	if b.opts.Compression == options.NornicColumnar {
		count = 2 * runtime.GOMAXPROCS(0)
	}
	b.blockChan = make(chan *bblock, count*2)

	b.wg.Add(count)
	for i := 0; i < count; i++ {
		go b.handleBlock()
	}
	return b
}

// storesRawBlocks tells whether the file takes the raw blocks as they are.
func (b *Builder) storesRawBlocks() bool {
	return b.opts.Compression == options.None && !b.shouldEncrypt()
}

// maxEncodedLen returns the room that Snappy and Zstd want for their output. The columnar
// codec has memory of its own.
func maxEncodedLen(ctype options.CompressionType, sz int) int {
	if ctype == options.Snappy {
		return s2.MaxEncodedLen(sz)
	}
	return y.ZSTDCompressBound(sz)
}

func (b *Builder) handleBlock() {
	defer b.wg.Done()
	for item := range b.blockChan {
		record, err := b.encodeBlock(item)
		if err != nil {
			y.Check(y.Wrap(err, "Error while encoding block in table builder."))
		}

		item.setRecord(record)
		b.compressedSize.Add(uint32(len(record)))
	}
}

// encodeBlock compresses and encrypts a raw block. The result shares no memory with it.
func (b *Builder) encodeBlock(item *bblock) ([]byte, error) {
	data := item.data[:item.end]
	var output *[]byte // Of the compressor, as long as it is not part of the table.
	defer func() {
		if output != nil {
			returnBuffer(output)
		}
	}()
	var err error
	switch codec := b.opts.Compression; codec {
	case options.None:
	case options.Snappy, options.ZSTD:
		// The compressors need room for the worst case, the record only for what comes out.
		output = takeBuffer(maxEncodedLen(codec, len(data)))
		if codec == options.Snappy {
			data = s2.EncodeSnappy(*output, data)
		} else {
			data, err = y.ZSTDCompress(*output, data, b.opts.ZSTDCompressionLevel)
		}
	case options.NornicColumnar:
		data, err = compressColumnarBlock(data, b.opts.ZSTDCompressionLevel, item.columns)
	default:
		err = errors.New("Unsupported compression type")
	}
	if err != nil {
		return nil, err
	}
	if b.shouldEncrypt() {
		return b.encrypt(data, encryptedDataBlock, item.ordinal)
	}
	record, taken := b.keepRecord(data, output)
	if taken {
		output = nil
	}
	return record, nil
}

// waitForRecords returns once every finished block has its record. None can follow.
func (b *Builder) waitForRecords() {
	b.encoded.Do(func() {
		if b.blockChan != nil {
			close(b.blockChan)
			b.wg.Wait()
		}
	})
}

// Close closes the TableBuilder and gives all its memory back. Finish and CreateTable do so
// once they have copied the table. The owner can always call it, also in the middle of a
// build and more than once. Nothing that Done returned may be in use any more.
func (b *Builder) Close() {
	b.waitForRecords() // The goroutines of an abandoned builder end here.
	if b.curBlock.buffer != nil {
		returnBuffer(b.curBlock.buffer) // Of a block that was never finished.
	}
	for _, page := range b.pages {
		returnBuffer(page)
	}
	b.curBlock, b.blockList, b.keyHashes = &bblock{}, nil, nil
	b.pages, b.shared, b.sharedUsed = nil, nil, 0
}

// copyOut copies the finished table to dst, which has exactly its size. That is the last use
// of the builder.
func (b *Builder) copyOut(bd buildData, dst []byte) {
	y.AssertTrue(bd.Copy(dst) == len(dst))
	b.Close()
}

// Empty returns whether it's empty.
func (b *Builder) Empty() bool { return len(b.keyHashes) == 0 }

// keyDiff returns a suffix of newKey that is different from b.baseKey.
func (b *Builder) keyDiff(newKey []byte) []byte {
	var i int
	for i = 0; i < len(newKey) && i < len(b.curBlock.baseKey); i++ {
		if newKey[i] != b.curBlock.baseKey[i] {
			break
		}
	}
	return newKey[i:]
}

func (b *Builder) addHelper(key []byte, v y.ValueStruct, vpLen uint32) {
	b.keyHashes = append(b.keyHashes, y.Hash(y.ParseKey(key)))

	if version := y.ParseTs(key); version > b.maxVersion {
		b.maxVersion = version
	}

	// diffKey stores the difference of key with baseKey.
	var diffKey []byte
	if len(b.curBlock.baseKey) == 0 {
		// Make a copy. Builder should not keep references. Otherwise, caller has to be very careful
		// and will have to make copies of keys every time they add to builder, which is even worse.
		b.curBlock.baseKey = append(b.curBlock.baseKey[:0], key...)
		diffKey = key
	} else {
		diffKey = b.keyDiff(key)
	}

	y.AssertTrue(len(key)-len(diffKey) <= math.MaxUint16)
	y.AssertTrue(len(diffKey) <= math.MaxUint16)

	h := header{
		overlap: uint16(len(key) - len(diffKey)),
		diff:    uint16(len(diffKey)),
	}

	// store current entry's offset
	b.curBlock.entryOffsets = append(b.curBlock.entryOffsets, uint32(b.curBlock.end))

	// Layout: header, diffKey, value.
	b.append(h.Encode())
	b.append(diffKey)

	valueStart := b.curBlock.end + int(v.EncodedSize()) - len(v.Value)
	if b.opts.Compression == options.NornicColumnar && b.opts.ValueColumns != nil {
		previous := 0
		for _, span := range b.opts.ValueColumns(key, v) {
			y.AssertTrue(span.Start >= previous && span.Length >= 0 && span.Start <= len(v.Value) && span.Length <= len(v.Value)-span.Start)
			previous = span.Start + span.Length
			span.Start += valueStart
			b.curBlock.columns = append(b.curBlock.columns, span)
		}
	}
	dst := b.allocate(int(v.EncodedSize()))
	v.Encode(dst)

	// Add the vpLen to the onDisk size. We'll add the size of the block to
	// onDisk size in Finish() function.
	b.onDiskSize += vpLen
}

/*
Structure of Block.
+-------------------+---------------------+--------------------+--------------+------------------+
| Entry1            | Entry2              | Entry3             | Entry4       | Entry5           |
+-------------------+---------------------+--------------------+--------------+------------------+
| Entry6            | ...                 | ...                | ...          | EntryN           |
+-------------------+---------------------+--------------------+--------------+------------------+
| Block Meta(contains list of offsets used| Block Meta Size    | Block        | Checksum Size    |
| to perform binary search in the block)  | (4 Bytes)          | Checksum     | (4 Bytes)        |
+-----------------------------------------+--------------------+--------------+------------------+
*/
// In case the data is encrypted, the "IV" is added to the end of the block.
func (b *Builder) finishBlock() {
	if len(b.curBlock.entryOffsets) == 0 {
		return
	}
	// Append the entryOffsets and its length.
	b.append(y.U32SliceToBytes(b.curBlock.entryOffsets))
	b.append(y.U32ToBytes(uint32(len(b.curBlock.entryOffsets))))

	checksum := b.calculateChecksum(b.curBlock.data[:b.curBlock.end])

	// Append the block checksum and its length.
	b.append(checksum)
	b.append(y.U32ToBytes(uint32(len(checksum))))

	b.curBlock.ordinal = uint32(len(b.blockList))
	b.blockList = append(b.blockList, b.curBlock)
	b.uncompressedSize.Add(uint32(b.curBlock.end))

	// Add length of baseKey (rounded to next multiple of 4 because of alignment).
	// Add another 40 Bytes, these additional 40 bytes consists of
	// 12 bytes of metadata of flatbuffer
	// 8 bytes for Key in flat buffer
	// 8 bytes for offset
	// 8 bytes for the len
	// 4 bytes for the size of slice while SliceAllocate
	b.lenOffsets += uint32(int(math.Ceil(float64(len(b.curBlock.baseKey))/4))*4) + 40

	// If compression/encryption is enabled, we need to send the block to the blockChan.
	if b.blockChan != nil {
		b.blockChan <- b.curBlock
		return
	}
	// The file takes the raw block as it is.
	record, taken := b.keepRecord(b.curBlock.data[:b.curBlock.end], b.curBlock.buffer)
	if taken {
		b.curBlock.buffer = nil
	}
	b.curBlock.setRecord(record)
}

func (b *Builder) shouldFinishBlock(key []byte, value y.ValueStruct) bool {
	// If there is no entry till now, we will return false.
	if len(b.curBlock.entryOffsets) <= 0 {
		return false
	}

	// Integer overflow check for statements below.
	y.AssertTrue((uint32(len(b.curBlock.entryOffsets))+1)*4+4+8+4 < math.MaxUint32)
	// We should include current entry also in size, that's why +1 to len(b.entryOffsets).
	entriesOffsetsSize := uint32((len(b.curBlock.entryOffsets)+1)*4 +
		4 + // size of list
		8 + // Sum64 in checksum proto
		4) // checksum length
	estimatedSize := uint32(b.curBlock.end) + uint32(6 /*header size for entry*/) +
		uint32(len(key)) + value.EncodedSize() + entriesOffsetsSize

	if b.shouldEncrypt() {
		// IV is added at the end of the block, while encrypting.
		// So, size of IV is added to estimatedSize.
		estimatedSize += aes.BlockSize
	}

	// Integer overflow check for table size.
	y.AssertTrue(uint64(b.curBlock.end)+uint64(estimatedSize) < math.MaxUint32)

	return estimatedSize > uint32(b.opts.BlockSize)
}

// AddStaleKey is same is Add function but it also increments the internal
// staleDataSize counter. This value will be used to prioritize this table for
// compaction.
func (b *Builder) AddStaleKey(key []byte, v y.ValueStruct, valueLen uint32) {
	// Rough estimate based on how much space it will occupy in the SST.
	b.staleDataSize += len(key) + len(v.Value) + 4 /* entry offset */ + 4 /* header size */
	b.addInternal(key, v, valueLen, true)
}

// Add adds a key-value pair to the block.
func (b *Builder) Add(key []byte, value y.ValueStruct, valueLen uint32) {
	b.addInternal(key, value, valueLen, false)
}

func (b *Builder) addInternal(key []byte, value y.ValueStruct, valueLen uint32, isStale bool) {
	if b.shouldFinishBlock(key, value) {
		if isStale {
			// This key will be added to tableIndex and it is stale.
			b.staleDataSize += len(key) + 4 /* len */ + 4 /* offset */
		}
		b.finishBlock()
		// The finished block contains its offsets, so the next one can use their space.
		offsets := b.curBlock.entryOffsets[:0]
		b.curBlock.entryOffsets = nil
		b.curBlock = &bblock{entryOffsets: offsets}
	}
	if b.curBlock.data == nil {
		// The first key has no shared prefix.
		b.startBlock(int(headerSize) + len(key) + int(value.EncodedSize()))
	}
	b.addHelper(key, value, valueLen)
}

// TODO: vvv this was the comment on ReachedCapacity.
// FinalSize returns the *rough* final size of the array, counting the header which is
// not yet written.
// TODO: Look into why there is a discrepancy. I suspect it is because of Write(empty, empty)
// at the end. The diff can vary.

// ReachedCapacity returns true if we... roughly (?) reached capacity?
func (b *Builder) ReachedCapacity() bool {
	// If encryption/compression is enabled then use the compressed size.
	sumBlockSizes := b.compressedSize.Load()
	if b.storesRawBlocks() {
		sumBlockSizes = b.uncompressedSize.Load()
	}
	blocksSize := sumBlockSizes + // actual length of current buffer
		uint32(len(b.curBlock.entryOffsets)*4) + // all entry offsets size
		4 + // count of all entry offsets
		8 + // checksum bytes
		4 // checksum length

	estimateSz := blocksSize +
		4 + // Index length
		b.lenOffsets

	return uint64(estimateSz) > b.opts.tableCapacity
}

// Finish finishes the table by appending the index.
/*
The table structure looks like
+---------+------------+-----------+---------------+
| Block 1 | Block 2    | Block 3   | Block 4       |
+---------+------------+-----------+---------------+
| Block 5 | Block 6    | Block ... | Block N       |
+---------+------------+-----------+---------------+
| Index   | Index Size | Checksum  | Checksum Size |
+---------+------------+-----------+---------------+
*/
// In case the data is encrypted, the "IV" is added to the end of the index.
func (b *Builder) Finish() []byte {
	bd := b.Done()
	buf := make([]byte, bd.Size)
	b.copyOut(bd, buf)
	return buf
}

// buildData is a finished table. Its blocks and index lie in the memory of the builder.
type buildData struct {
	blockList []*bblock
	index     []byte
	checksum  []byte
	Size      int
}

// Copy copies the table to dst. It must have returned before the builder is closed.
func (bd *buildData) Copy(dst []byte) int {
	var written int
	for _, bl := range bd.blockList {
		written += copy(dst[written:], bl.data[:bl.end])
	}
	written += copy(dst[written:], bd.index)
	written += copy(dst[written:], y.U32ToBytes(uint32(len(bd.index))))

	written += copy(dst[written:], bd.checksum)
	written += copy(dst[written:], y.U32ToBytes(uint32(len(bd.checksum))))
	return written
}

// Done finishes the table and can be called once. The result borrows the memory of the
// builder, so every copy must be finished before Close.
func (b *Builder) Done() buildData {
	b.finishBlock() // This will never start a new block.
	b.waitForRecords()

	if len(b.blockList) == 0 {
		return buildData{}
	}
	bd := buildData{blockList: b.blockList}

	var f y.Filter
	if b.opts.BloomFalsePositive > 0 {
		bits := y.BloomBitsPerKey(len(b.keyHashes), b.opts.BloomFalsePositive)
		f = y.NewFilter(b.keyHashes, bits)
	}
	index, dataSize := b.buildIndex(f)

	var err error
	if b.shouldEncrypt() {
		index, err = b.encrypt(index, encryptedTableIndex, tableIndexOrdinal)
		y.Check(err)
	}
	checksum := b.calculateChecksum(index)

	bd.index = index
	bd.checksum = checksum
	bd.Size = int(dataSize) + len(index) + len(checksum) + 4 + 4
	return bd
}

func (b *Builder) calculateChecksum(data []byte) []byte {
	// Build checksum for the index.
	checksum := pb.Checksum{
		// TODO: The checksum type should be configurable from the
		// options.
		// We chose to use CRC32 as the default option because
		// it performed better compared to xxHash64.
		// See the BenchmarkChecksum in table_test.go file
		// Size     =>   1024 B        2048 B
		// CRC32    => 63.7 ns/op     112 ns/op
		// xxHash64 => 87.5 ns/op     158 ns/op
		Sum:  y.CalculateChecksum(data, pb.Checksum_CRC32C),
		Algo: pb.Checksum_CRC32C,
	}

	// Write checksum to the file.
	chksum, err := proto.Marshal(&checksum)
	y.Check(err)
	// Write checksum size.
	return chksum
}

// DataKey returns datakey of the builder.
func (b *Builder) DataKey() *pb.DataKey {
	return b.opts.DataKey
}

func (b *Builder) Opts() *Options {
	return b.opts
}

// encrypt will encrypt the given data and appends IV to the end of the encrypted data.
// This should be only called only after checking shouldEncrypt method.
func (b *Builder) encrypt(data []byte, kind encryptedRecordKind, ordinal uint32) ([]byte, error) {
	if b.DataKey().EncryptionAlgo == pb.EncryptionAlgo_xchacha20_poly1305 {
		if len(b.DataKey().Data) != chacha20poly1305.KeySize {
			return nil, fmt.Errorf("XChaCha20-Poly1305 data key must be 32 bytes")
		}
		var nonce [chacha20poly1305.NonceSizeX]byte
		if _, err := rand.Read(nonce[:]); err != nil {
			return nil, y.Wrapf(err, "generating XChaCha20-Poly1305 table nonce")
		}
		aead, err := chacha20poly1305.NewX(b.DataKey().Data)
		if err != nil {
			return nil, err
		}
		dst := b.recordSpace(len(data) + aead.Overhead() + len(nonce))
		aad := encryptedRecordAAD(kind, ordinal)
		sealed := aead.Seal(dst[:0], nonce[:], data, aad[:])
		copy(dst[len(sealed):], nonce[:])
		return dst, nil
	}
	if b.DataKey().EncryptionAlgo != pb.EncryptionAlgo_aes {
		return nil, fmt.Errorf("unsupported table encryption algorithm %d", b.DataKey().EncryptionAlgo)
	}
	iv, err := y.GenerateIV()
	if err != nil {
		return data, y.Wrapf(err, "Error while generating IV in Builder.encrypt")
	}
	needSz := len(data) + len(iv)
	dst := b.recordSpace(needSz)

	if err = y.XORBlock(dst[:len(data)], data, b.DataKey().Data, iv); err != nil {
		return data, y.Wrapf(err, "Error while encrypting in Builder.encrypt")
	}

	y.AssertTrue(len(iv) == copy(dst[len(data):], iv))
	return dst, nil
}

// shouldEncrypt tells us whether to encrypt the data or not.
// We encrypt only if the data key exist. Otherwise, not.
func (b *Builder) shouldEncrypt() bool {
	return b.opts.DataKey != nil
}

func (b *Builder) buildIndex(bloom []byte) ([]byte, uint32) {
	// lenOffsets already accounts for aligned base keys and per-block metadata.
	// Allow room for root fields, then round up for FlatBuffers alignment.
	// Large indexes start at the historical reservation and grow as needed.
	const maxInitialIndexSize = 3 << 20
	estimate := uint64(b.lenOffsets) + uint64(len(bloom)) + 256
	initialSize := min((estimate+7)&^uint64(7), maxInitialIndexSize)
	builder := fbs.NewBuilder(int(initialSize))

	boList, dataSize := b.writeBlockOffsets(builder)
	// Write block offset vector the the idxBuilder.
	fb.TableIndexStartOffsetsVector(builder, len(boList))

	// Write individual block offsets in reverse order to work around how Flatbuffers expects it.
	for i := len(boList) - 1; i >= 0; i-- {
		builder.PrependUOffsetT(boList[i])
	}
	boEnd := builder.EndVector(len(boList))

	var bfoff fbs.UOffsetT
	// Write the bloom filter.
	if len(bloom) > 0 {
		bfoff = builder.CreateByteVector(bloom)
	}
	b.onDiskSize += dataSize
	fb.TableIndexStart(builder)
	fb.TableIndexAddOffsets(builder, boEnd)
	fb.TableIndexAddBloomFilter(builder, bfoff)
	fb.TableIndexAddMaxVersion(builder, b.maxVersion)
	fb.TableIndexAddUncompressedSize(builder, b.uncompressedSize.Load())
	fb.TableIndexAddKeyCount(builder, uint32(len(b.keyHashes)))
	fb.TableIndexAddOnDiskSize(builder, b.onDiskSize)
	fb.TableIndexAddStaleDataSize(builder, uint32(b.staleDataSize))
	builder.Finish(fb.TableIndexEnd(builder))

	buf := builder.FinishedBytes()
	index := fb.GetRootAsTableIndex(buf, 0)
	// Mutate the ondisk size to include the size of the index as well.
	y.AssertTrue(index.MutateOnDiskSize(index.OnDiskSize() + uint32(len(buf))))
	return buf, dataSize
}

// writeBlockOffsets writes all the blockOffets in b.offsets and returns the
// offsets for the newly written items.
func (b *Builder) writeBlockOffsets(builder *fbs.Builder) ([]fbs.UOffsetT, uint32) {
	var startOffset uint32
	var uoffs []fbs.UOffsetT
	for _, bl := range b.blockList {
		uoff := b.writeBlockOffset(builder, bl, startOffset)
		uoffs = append(uoffs, uoff)
		startOffset += uint32(bl.end)
	}
	return uoffs, startOffset
}

// writeBlockOffset writes the given key,offset,len triple to the indexBuilder.
// It returns the offset of the newly written blockoffset.
func (b *Builder) writeBlockOffset(
	builder *fbs.Builder, bl *bblock, startOffset uint32) fbs.UOffsetT {
	// Write the key to the buffer.
	k := builder.CreateByteVector(bl.baseKey)

	// Build the blockOffset.
	fb.BlockOffsetStart(builder)
	fb.BlockOffsetAddKey(builder, k)
	fb.BlockOffsetAddOffset(builder, startOffset)
	fb.BlockOffsetAddLen(builder, uint32(bl.end))
	return fb.BlockOffsetEnd(builder)
}
