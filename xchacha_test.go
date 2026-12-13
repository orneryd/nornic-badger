/*
 * SPDX-FileCopyrightText: © 2017-2026 Istari Digital, Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

package badger

import (
	"bytes"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/dgraph-io/badger/v4/pb"
	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/chacha20poly1305"
)

func xchachaTestOptions(dir string, key []byte, algorithm EncryptionAlgorithm) Options {
	return DefaultOptions(dir).WithLogger(nil).WithEncryptionKey(key).
		WithEncryptionAlgorithm(algorithm).WithIndexCacheSize(8 << 20).
		WithBlockCacheSize(8 << 20).WithValueThreshold(32)
}

func putCipherTestValue(t *testing.T, db *DB, key string, value []byte) {
	t.Helper()
	require.NoError(t, db.Update(func(txn *Txn) error { return txn.Set([]byte(key), value) }))
}

func requireCipherTestValue(t *testing.T, db *DB, key string, value []byte) {
	t.Helper()
	require.NoError(t, db.View(func(txn *Txn) error {
		item, err := txn.Get([]byte(key))
		if err != nil {
			return err
		}
		actual, err := item.ValueCopy(nil)
		if err != nil {
			return err
		}
		require.Equal(t, value, actual)
		return nil
	}))
}

func TestXChaChaModeSwitchKeepsOlderAESFilesReadable(t *testing.T) {
	dir := t.TempDir()
	master := bytes.Repeat([]byte{0x5a}, chacha20poly1305.KeySize)
	largeAES := bytes.Repeat([]byte("legacy-aes-value"), 100)
	largeX := bytes.Repeat([]byte("authenticated-xchacha-value"), 100)

	db, err := Open(xchachaTestOptions(dir, master, EncryptionAES))
	require.NoError(t, err)
	putCipherTestValue(t, db, "old", largeAES)
	require.NoError(t, db.Close())

	db, err = Open(xchachaTestOptions(dir, master, EncryptionXChaCha20Poly1305))
	require.NoError(t, err)
	requireCipherTestValue(t, db, "old", largeAES)
	putCipherTestValue(t, db, "new", largeX)
	require.NoError(t, db.Close())

	registry, err := OpenKeyRegistry(KeyRegistryOptions{
		Dir: dir, ReadOnly: true, EncryptionKey: master,
		EncryptionAlgorithm: EncryptionXChaCha20Poly1305,
	})
	require.NoError(t, err)
	var aesKeys, xKeys int
	for _, key := range registry.dataKeys {
		switch key.EncryptionAlgo {
		case pb.EncryptionAlgo_aes:
			aesKeys++
		case pb.EncryptionAlgo_xchacha20_poly1305:
			xKeys++
		}
	}
	require.Positive(t, aesKeys)
	require.Positive(t, xKeys)
	require.True(t, registry.HasEncryptionAlgorithm(EncryptionAES))
	require.True(t, registry.HasEncryptionAlgorithm(EncryptionXChaCha20Poly1305))
	require.False(t, registry.HasEncryptionAlgorithm(EncryptionAlgorithm(255)))
	require.NoError(t, registry.Close())

	// Reopening in AES mode must still decode XChaCha files, and compaction
	// must preserve both values while writing a new AES table.
	db, err = Open(xchachaTestOptions(dir, master, EncryptionAES))
	require.NoError(t, err)
	requireCipherTestValue(t, db, "old", largeAES)
	requireCipherTestValue(t, db, "new", largeX)
	require.NoError(t, db.Flatten(1))
	requireCipherTestValue(t, db, "old", largeAES)
	requireCipherTestValue(t, db, "new", largeX)
	require.NoError(t, db.Close())

	registry, err = OpenKeyRegistry(KeyRegistryOptions{
		Dir: dir, ReadOnly: true, EncryptionKey: master,
	})
	require.NoError(t, err)
	require.True(t, registry.HasEncryptionAlgorithm(EncryptionXChaCha20Poly1305),
		"a historical XChaCha key must remain detectable after AES becomes latest")
	require.NoError(t, registry.Close())

	readOnly := xchachaTestOptions(dir, master, EncryptionXChaCha20Poly1305).WithReadOnly(true)
	db, err = Open(readOnly)
	require.NoError(t, err)
	requireCipherTestValue(t, db, "old", largeAES)
	requireCipherTestValue(t, db, "new", largeX)
	require.NoError(t, db.Close())

	_, err = Open(xchachaTestOptions(dir, bytes.Repeat([]byte{0x7a}, 32), EncryptionXChaCha20Poly1305))
	require.ErrorIs(t, err, ErrEncryptionKeyMismatch)
}

func TestXChaChaBackupLoadsIntoNewKey(t *testing.T) {
	master := bytes.Repeat([]byte{0x31}, chacha20poly1305.KeySize)
	source, err := Open(xchachaTestOptions(t.TempDir(), master, EncryptionXChaCha20Poly1305))
	require.NoError(t, err)
	value := bytes.Repeat([]byte("portable-value"), 100)
	putCipherTestValue(t, source, "backup", value)
	var backup bytes.Buffer
	_, err = source.Backup(&backup, 0)
	require.NoError(t, err)
	require.NoError(t, source.Close())

	otherMaster := bytes.Repeat([]byte{0x74}, chacha20poly1305.KeySize)
	destination, err := Open(xchachaTestOptions(t.TempDir(), otherMaster, EncryptionXChaCha20Poly1305))
	require.NoError(t, err)
	require.NoError(t, destination.Load(bytes.NewReader(backup.Bytes()), 100))
	requireCipherTestValue(t, destination, "backup", value)
	require.NoError(t, destination.Close())
}

func TestXChaChaRejectsMissingOrShortMasterKey(t *testing.T) {
	for _, key := range [][]byte{nil, bytes.Repeat([]byte{1}, 16), bytes.Repeat([]byte{1}, 24)} {
		_, err := Open(xchachaTestOptions(t.TempDir(), key, EncryptionXChaCha20Poly1305))
		require.ErrorContains(t, err, "XChaCha20-Poly1305 requires a 32-byte key")
	}
	_, err := Open(xchachaTestOptions(t.TempDir(), bytes.Repeat([]byte{1}, 32), EncryptionAlgorithm(255)))
	require.ErrorContains(t, err, "unsupported Badger encryption algorithm")
}

func TestExistingAESKeySizesRemainReadable(t *testing.T) {
	for _, keySize := range []int{16, 24, 32} {
		t.Run(fmt.Sprintf("AES-%d", keySize*8), func(t *testing.T) {
			dir := t.TempDir()
			master := bytes.Repeat([]byte{0x5b}, keySize)
			opts := xchachaTestOptions(dir, master, EncryptionAES)
			db, err := Open(opts)
			require.NoError(t, err)
			value := bytes.Repeat([]byte("legacy-value"), 50)
			putCipherTestValue(t, db, "key", value)
			require.NoError(t, db.Close())
			db, err = Open(opts)
			require.NoError(t, err)
			requireCipherTestValue(t, db, "key", value)
			require.NoError(t, db.Close())
		})
	}
}

func TestXChaChaLogRecordAuthenticatesHeaderAndPayload(t *testing.T) {
	lf := &logFile{
		dataKey: &pb.DataKey{
			KeyId: 19, Data: bytes.Repeat([]byte{0x17}, chacha20poly1305.KeySize),
			EncryptionAlgo: pb.EncryptionAlgo_xchacha20_poly1305,
		},
		baseIV: bytes.Repeat([]byte{0x35}, 12),
	}
	entry := &Entry{Key: []byte("key"), Value: []byte("payload")}
	var encoded bytes.Buffer
	n, err := lf.encodeEntry(&encoded, entry, 20)
	require.NoError(t, err)
	require.Equal(t, n, encoded.Len())
	require.Equal(t, 16, lf.entryEncryptionOverhead())
	decoded, err := lf.decodeEntry(encoded.Bytes(), 20)
	require.NoError(t, err)
	require.Equal(t, entry.Key, decoded.Key)
	require.Equal(t, entry.Value, decoded.Value)
	replayed, err := (&safeRead{lf: lf, recordOffset: 20}).Entry(bytes.NewReader(encoded.Bytes()))
	require.NoError(t, err)
	require.Equal(t, entry.Key, replayed.Key)
	require.Equal(t, entry.Value, replayed.Value)

	corruptPayload := bytes.Clone(encoded.Bytes())
	corruptPayload[len(corruptPayload)-5] ^= 1 // ciphertext tag, before CRC
	_, err = lf.decodeEntry(corruptPayload, 20)
	require.Error(t, err)
	_, err = (&safeRead{lf: lf, recordOffset: 20}).Entry(bytes.NewReader(corruptPayload))
	require.ErrorContains(t, err, "authentication failed")

	corruptHeader := bytes.Clone(encoded.Bytes())
	corruptHeader[0] ^= 1
	_, err = lf.decodeEntry(corruptHeader, 20)
	require.Error(t, err)
	_, err = (&safeRead{lf: lf, recordOffset: 20}).Entry(bytes.NewReader(corruptHeader))
	require.ErrorContains(t, err, "authentication failed")

	// A zeroed header on real ciphertext must not be mistaken for padding.
	clear(corruptHeader[:5])
	_, err = (&safeRead{lf: lf, recordOffset: 20}).Entry(bytes.NewReader(corruptHeader))
	require.ErrorContains(t, err, "invalid XChaCha20-Poly1305 log padding")
}

func TestXChaChaReplayPadding(t *testing.T) {
	read := safeRead{lf: outputTestLogFile(pb.EncryptionAlgo_xchacha20_poly1305)}
	padding := make([]byte, 1<<17)
	for _, size := range []int{5, 6, maxHeaderSize, 5 + chacha20poly1305.Overhead + 4, len(padding)} {
		_, err := read.Entry(bytes.NewReader(padding[:size]))
		require.ErrorIs(t, err, io.EOF)
		if size > 5 {
			padding[size-1] = 1
			_, err = read.Entry(bytes.NewReader(padding[:size]))
			require.ErrorContains(t, err, "invalid XChaCha20-Poly1305 log padding")
			padding[size-1] = 0
		}
	}
}

func TestEncryptedLogReplayAfterKill(t *testing.T) {
	const childDir = "BADGER_TEST_KILL_DIR"
	inline := []byte("inline payload")
	large := bytes.Repeat([]byte("value log payload"), 256)
	opts := func(dir string, algo EncryptionAlgorithm) Options {
		return xchachaTestOptions(dir, bytes.Repeat([]byte{0x23}, 32), algo).
			WithSyncWrites(true).WithValueLogFileSize(1 << 20).WithMemTableSize(2 << 20)
	}
	if dir := os.Getenv(childDir); dir != "" {
		algo := EncryptionXChaCha20Poly1305
		if os.Getenv("BADGER_TEST_KILL_AES") == "true" {
			algo = EncryptionAES
		}
		db, err := Open(opts(dir, algo))
		require.NoError(t, err)
		putCipherTestValue(t, db, "inline", inline)
		putCipherTestValue(t, db, "large", large)
		self, err := os.FindProcess(os.Getpid())
		require.NoError(t, err)
		fmt.Println("writes acknowledged")
		require.NoError(t, self.Kill())
		select {} // Wait for signal delivery even if Kill returned synchronously.
	}
	for _, algo := range []EncryptionAlgorithm{EncryptionAES, EncryptionXChaCha20Poly1305} {
		name, err := algo.dataKeyAlgorithm()
		require.NoError(t, err)
		t.Run(name.String(), func(t *testing.T) {
			dir := t.TempDir()
			cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestEncryptedLogReplayAfterKill$")
			cmd.Env = append(os.Environ(), childDir+"="+dir, fmt.Sprintf("BADGER_TEST_KILL_AES=%t", algo == EncryptionAES))
			output, err := cmd.CombinedOutput()
			var exit *exec.ExitError
			require.ErrorAs(t, err, &exit)
			require.Contains(t, string(output), "writes acknowledged")
			db, err := Open(opts(dir, algo))
			require.NoError(t, err)
			defer db.Close()
			requireCipherTestValue(t, db, "inline", inline)
			requireCipherTestValue(t, db, "large", large)
		})
	}
}

func TestXChaChaLogReplayRejectsOversizedHeaderBeforeAllocating(t *testing.T) {
	lf := &logFile{dataKey: &pb.DataKey{
		KeyId: 19, Data: bytes.Repeat([]byte{0x17}, chacha20poly1305.KeySize),
		EncryptionAlgo: pb.EncryptionAlgo_xchacha20_poly1305,
	}}
	var encoded [maxHeaderSize]byte
	n := (header{klen: 1, vlen: ^uint32(0)}).Encode(encoded[:])
	_, err := (&safeRead{lf: lf}).Entry(bytes.NewReader(encoded[:n]))
	require.ErrorIs(t, err, errTruncate)
}

func TestXChaChaDataKeyWrapAuthenticatesMetadata(t *testing.T) {
	master := bytes.Repeat([]byte{0x42}, chacha20poly1305.KeySize)
	nonce := make([]byte, chacha20poly1305.NonceSizeX)
	_, err := rand.Read(nonce)
	require.NoError(t, err)
	key := &pb.DataKey{KeyId: 7, Data: bytes.Repeat([]byte{0x91}, 32), Iv: nonce,
		CreatedAt: 42, EncryptionAlgo: pb.EncryptionAlgo_xchacha20_poly1305}
	wrapper, err := wrapDataKey(key, master)
	require.NoError(t, err)
	stored := *key
	stored.Data = wrapper
	plaintext, err := unwrapDataKey(&stored, master)
	require.NoError(t, err)
	require.Equal(t, key.Data, plaintext)
	stored.Data[0] ^= 1
	_, err = unwrapDataKey(&stored, master)
	require.Error(t, err)
	stored.Data[0] ^= 1
	stored.KeyId++
	_, err = unwrapDataKey(&stored, master)
	require.Error(t, err)
}

func TestXChaChaManifestRewriteRetainsAlgorithm(t *testing.T) {
	manifest := createManifest()
	change := newCreateChange(9, 0, 3, 0, pb.EncryptionAlgo_xchacha20_poly1305)
	require.NoError(t, applyChangeSet(&manifest, &pb.ManifestChangeSet{Changes: []*pb.ManifestChange{change}}, Options{}))
	rewritten := manifest.asChanges()
	require.Len(t, rewritten, 1)
	require.Equal(t, pb.EncryptionAlgo_xchacha20_poly1305, rewritten[0].EncryptionAlgo)
}

func TestXChaChaCorruptedValueLogFailsClosed(t *testing.T) {
	dir := t.TempDir()
	master := bytes.Repeat([]byte{0x4f}, chacha20poly1305.KeySize)
	opts := xchachaTestOptions(dir, master, EncryptionXChaCha20Poly1305).WithValueThreshold(1)
	db, err := Open(opts)
	require.NoError(t, err)
	putCipherTestValue(t, db, "large", bytes.Repeat([]byte("payload"), 700))
	require.NoError(t, db.Close())

	files, err := filepath.Glob(filepath.Join(dir, "*.vlog"))
	require.NoError(t, err)
	require.NotEmpty(t, files)
	var changed bool
	for _, path := range files {
		data, err := os.ReadFile(path)
		require.NoError(t, err)
		if len(data) < 80 {
			continue
		}
		data[40] ^= 1
		require.NoError(t, os.WriteFile(path, data, 0o600))
		changed = true
		break
	}
	require.True(t, changed, "test must corrupt an encrypted value-log record")
	db, err = Open(opts)
	if err != nil {
		return
	}
	defer db.Close()
	err = db.View(func(txn *Txn) error {
		item, err := txn.Get([]byte("large"))
		if err != nil {
			return err
		}
		_, err = item.ValueCopy(nil)
		return err
	})
	require.Error(t, err)
	require.False(t, errors.Is(err, ErrKeyNotFound), "corruption must not silently drop the committed key")
}

func TestXChaChaCorruptedSSTFailsClosed(t *testing.T) {
	dir := t.TempDir()
	master := bytes.Repeat([]byte{0x50}, chacha20poly1305.KeySize)
	opts := xchachaTestOptions(dir, master, EncryptionXChaCha20Poly1305).WithValueThreshold(1 << 20)
	db, err := Open(opts)
	require.NoError(t, err)
	putCipherTestValue(t, db, "inline", bytes.Repeat([]byte("table-payload"), 30))
	require.NoError(t, db.Close())

	files, err := filepath.Glob(filepath.Join(dir, "*.sst"))
	require.NoError(t, err)
	require.NotEmpty(t, files)
	data, err := os.ReadFile(files[0])
	require.NoError(t, err)
	require.Greater(t, len(data), 80)
	data[16] ^= 1
	require.NoError(t, os.WriteFile(files[0], data, 0o600))

	db, err = Open(opts)
	if err != nil {
		return
	}
	defer db.Close()
	err = db.View(func(txn *Txn) error {
		item, err := txn.Get([]byte("inline"))
		if err != nil {
			return err
		}
		_, err = item.ValueCopy(nil)
		return err
	})
	require.Error(t, err)
	require.False(t, errors.Is(err, ErrKeyNotFound), "corruption must not silently drop the committed key")
}

func TestXChaChaValueLogGCAndReopen(t *testing.T) {
	dir := t.TempDir()
	master := bytes.Repeat([]byte{0x53}, chacha20poly1305.KeySize)
	opts := xchachaTestOptions(dir, master, EncryptionXChaCha20Poly1305).
		WithValueThreshold(1).WithValueLogFileSize(1 << 20)
	db, err := Open(opts)
	require.NoError(t, err)
	survivor := bytes.Repeat([]byte{0x73}, 4096)
	putCipherTestValue(t, db, "survivor", survivor)
	var latest []byte
	for i := 0; i < 600; i++ {
		latest = bytes.Repeat([]byte{0x66}, 4096)
		latest[0] = byte(i)
		putCipherTestValue(t, db, "rotating", latest)
	}
	require.NoError(t, db.Close())
	db, err = Open(opts)
	require.NoError(t, err)
	requireCipherTestValue(t, db, "rotating", latest)
	require.NoError(t, db.Flatten(1))
	// GC selection needs discard accounting from compaction. Seed that
	// accounting explicitly so this test deterministically rewrites an old
	// file that still holds the live survivor record.
	db.vlog.filesLock.RLock()
	var firstFID uint32
	for fid := range db.vlog.filesMap {
		if firstFID == 0 || fid < firstFID {
			firstFID = fid
		}
	}
	maxFID := db.vlog.maxFid
	db.vlog.filesLock.RUnlock()
	require.NotZero(t, firstFID)
	require.Greater(t, maxFID, firstFID, "fixture must rotate the value log")
	db.vlog.discardStats.Update(firstFID, 1<<20)
	var rewrote bool
	for attempt := 0; attempt < 5; attempt++ {
		err := db.RunValueLogGC(0.01)
		if errors.Is(err, ErrNoRewrite) {
			break
		}
		require.NoError(t, err)
		rewrote = true
	}
	require.True(t, rewrote, "test must exercise an authenticated value-log rewrite")
	requireCipherTestValue(t, db, "survivor", survivor)
	requireCipherTestValue(t, db, "rotating", latest)
	requireCipherTestValue(t, db, "survivor", survivor)
	require.NoError(t, db.Close())
	db, err = Open(opts)
	require.NoError(t, err)
	requireCipherTestValue(t, db, "rotating", latest)
	require.NoError(t, db.Close())
}
