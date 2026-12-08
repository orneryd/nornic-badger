package badger

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"testing"

	"github.com/dgraph-io/badger/v4/pb"
	"github.com/stretchr/testify/require"
)

func outputTestLogFile(algo pb.EncryptionAlgo) *logFile {
	return &logFile{dataKey: &pb.DataKey{KeyId: 15, Data: bytes.Repeat([]byte{7}, 32), EncryptionAlgo: algo}, baseIV: bytes.Repeat([]byte{5}, 12)}
}

func TestEncryptedLogOutputCompatibility(t *testing.T) {
	// Produced by the previous writer at fork revision 5923b6964.
	golden := map[pb.EncryptionAlgo]string{pb.EncryptionAlgo_aes: "2a108316a29bb8f18ef0778bf80091c81590803cbe213618afd2114eecea5b52", pb.EncryptionAlgo_xchacha20_poly1305: "682b43ec0191c2288c6ac198d82db8611f4750078af41e69789a81922b52fb38"}
	for algo, digest := range golden {
		t.Run(algo.String(), func(t *testing.T) {
			lf := outputTestLogFile(algo)
			var dst bytes.Buffer
			for i, n := range []int{0, 17, 8192, 1 << 18, 1} {
				dst.Reset()
				dst.WriteString("prefix")
				off := uint32(17 + 512*i)
				val := bytes.Repeat([]byte{byte(i + 1)}, n)
				entry := &Entry{Key: []byte("test-key"), Value: bytes.Clone(val)}
				size, err := lf.encodeEntry(&dst, entry, off)
				require.NoError(t, err)
				require.Equal(t, dst.Len()-6, size)
				require.Equal(t, "prefix", string(dst.Bytes()[:6]))
				rec := dst.Bytes()[6:]
				if n == 17 {
					require.Equal(t, digest, fmt.Sprintf("%x", sha256.Sum256(rec)))
				}
				decoded, err := (&safeRead{lf: lf, recordOffset: off}).Entry(bytes.NewReader(rec))
				require.NoError(t, err)
				require.Equal(t, entry.Key, decoded.Key)
				require.True(t, bytes.Equal(val, decoded.Value))
				require.Equal(t, "test-key", string(entry.Key))
				require.True(t, bytes.Equal(val, entry.Value))
			}
		})
	}
}

func TestEncryptedLogOutputClearsUnwrittenPlaintext(t *testing.T) {
	for _, algo := range []pb.EncryptionAlgo{pb.EncryptionAlgo_aes, pb.EncryptionAlgo_xchacha20_poly1305, pb.EncryptionAlgo(200)} {
		lf := outputTestLogFile(algo)
		lf.dataKey.Data = []byte{1}
		var dst bytes.Buffer
		dst.Grow(256)
		entry := &Entry{Key: []byte("key"), Value: []byte("unwritten value")}
		n, err := lf.encodeEntry(&dst, entry, 42)
		require.Error(t, err)
		require.Zero(t, n)
		size := len(entry.Key) + len(entry.Value)
		require.Equal(t, make([]byte, size), dst.AvailableBuffer()[:size])
		require.Equal(t, "unwritten value", string(entry.Value))
	}
}

func benchmarkEncryptedLogEntry(b *testing.B, algo pb.EncryptionAlgo, size int) {
	lf := outputTestLogFile(algo)
	entry := &Entry{Key: []byte("key"), Value: bytes.Repeat([]byte{9}, size)}
	var dst bytes.Buffer
	dst.Grow(size + 256)
	b.ReportAllocs()
	b.SetBytes(int64(size))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		dst.Reset()
		if _, err := lf.encodeEntry(&dst, entry, uint32(i)); err != nil {
			b.Fatal(err)
		}
	}
}

func TestEncryptedLogOutputAllocation(t *testing.T) {
	for _, algo := range []pb.EncryptionAlgo{pb.EncryptionAlgo_aes, pb.EncryptionAlgo_xchacha20_poly1305} {
		t.Run(algo.String(), func(t *testing.T) {
			result := testing.Benchmark(func(b *testing.B) { benchmarkEncryptedLogEntry(b, algo, 8192) })
			require.Less(t, result.AllocedBytesPerOp(), int64(8192), "an entry must not allocate a second value-sized buffer")
		})
	}
}

func BenchmarkLogEntryOutput(b *testing.B) {
	for _, algo := range []pb.EncryptionAlgo{pb.EncryptionAlgo_aes, pb.EncryptionAlgo_xchacha20_poly1305} {
		for _, n := range []int{32, 8192, 1 << 18} {
			b.Run(fmt.Sprintf("%s/%d", algo, n), func(b *testing.B) { benchmarkEncryptedLogEntry(b, algo, n) })
		}
	}
}
