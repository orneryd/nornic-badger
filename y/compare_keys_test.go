package y

import "testing"

func TestCompareKeysTimestampAndPrefixOrder(t *testing.T) {
	ordered := [][]byte{
		KeyWithTs([]byte("a"), 12),
		KeyWithTs([]byte("a"), 2),
		KeyWithTs([]byte("aa"), 100),
		KeyWithTs([]byte("b"), 12),
		KeyWithTs([]byte("b"), 2),
		KeyWithTs([]byte("bb"), 100),
	}
	for i, left := range ordered {
		for j, right := range ordered {
			got := CompareKeys(left, right)
			if (got < 0) != (i < j) || (got > 0) != (i > j) {
				t.Fatalf("CompareKeys(%q@%d, %q@%d) = %d", ParseKey(left), ParseTs(left), ParseKey(right), ParseTs(right), got)
			}
		}
	}
}
