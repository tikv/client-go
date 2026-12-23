package art

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	tikverr "github.com/tikv/client-go/v2/error"
	"github.com/tikv/client-go/v2/kv"
)

func init() {
	testMode = true
}

func TestSimple(t *testing.T) {
	tree := New()
	for i := 0; i < 256; i++ {
		key := []byte{byte(i)}
		_, err := tree.Get(key)
		require.Equal(t, err, tikverr.ErrNotExist)
		err = tree.Set(key, key)
		require.Nil(t, err)
		val, err := tree.Get(key)
		require.Nil(t, err, i)
		require.Equal(t, val, key, i)
	}
}

func TestSubNode(t *testing.T) {
	tree := New()
	require.Nil(t, tree.Set([]byte("a"), []byte("a")))
	require.Nil(t, tree.Set([]byte("aa"), []byte("aa")))
	require.Nil(t, tree.Set([]byte("aaa"), []byte("aaa")))
	v, err := tree.Get([]byte("a"))
	require.Nil(t, err)
	require.Equal(t, v, []byte("a"))
	v, err = tree.Get([]byte("aa"))
	require.Nil(t, err)
	require.Equal(t, v, []byte("aa"))
	v, err = tree.Get([]byte("aaa"))
	require.Nil(t, err)
	require.Equal(t, v, []byte("aaa"))
}

func BenchmarkReadAfterWriteArt(b *testing.B) {
	buf := make([][]byte, b.N)
	for i := 0; i < b.N; i++ {
		key := []byte{byte(i)}
		buf[i] = key
	}
	tree := New()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tree.Set(buf[i], buf[i])
		v, _ := tree.Get(buf[i])
		require.Equal(b, v, buf[i])
	}
}

func encodeInt(n int) []byte {
	return []byte(fmt.Sprintf("%010d", n))
}

func TestBenchKey(t *testing.T) {
	buffer := New()
	cnt := 100000
	for k := 0; k < cnt; k++ {
		key, value := encodeInt(k), encodeInt(k)
		buffer.Set(key, value)
	}
	for k := 0; k < cnt; k++ {
		v, err := buffer.Get(encodeInt(k))
		require.Nil(t, err, k)
		require.Equal(t, v, encodeInt(k))
	}
}

func TestLeafWithCommonPrefix(t *testing.T) {
	tree := New()
	tree.Set([]byte{1, 1, 1}, []byte{1, 1, 1})
	tree.Set([]byte{1, 1, 2}, []byte{1, 1, 2})
	v, err := tree.Get([]byte{1, 1, 1})
	require.Nil(t, err)
	require.Equal(t, v, []byte{1, 1, 1})
	v, err = tree.Get([]byte{1, 1, 2})
	require.Nil(t, err)
	require.Equal(t, v, []byte{1, 1, 2})
}

func TestUpdateInplace(t *testing.T) {
	tree := New()
	key := []byte{0}
	for i := 0; i < 256; i++ {
		val := make([]byte, 4096)
		tree.Set(key, val)
		require.Equal(t, tree.allocator.vlogAllocator.Blocks(), 1)
	}
}

func TestFlag(t *testing.T) {
	tree := New()
	tree.Set([]byte{0}, []byte{0}, kv.SetPresumeKeyNotExists)
	flags, err := tree.GetFlags([]byte{0})
	require.Nil(t, err)
	require.True(t, flags.HasPresumeKeyNotExists())
	tree.Set([]byte{1}, []byte{1}, kv.SetKeyLocked)
	flags, err = tree.GetFlags([]byte{1})
	require.Nil(t, err)
	require.True(t, flags.HasLocked())
	// iterate can also see the flags
	it, err := tree.Iter(nil, nil)
	require.Nil(t, err)
	require.True(t, it.Valid())
	require.Equal(t, it.Key(), []byte{0})
	require.Equal(t, it.Value(), []byte{0})
	require.True(t, it.Flags().HasPresumeKeyNotExists())
	require.False(t, it.Flags().HasLocked())
	require.Nil(t, it.Next())
	require.True(t, it.Valid())
	require.Equal(t, it.Key(), []byte{1})
	require.Equal(t, it.Value(), []byte{1})
	require.True(t, it.Flags().HasLocked())
	require.False(t, it.Flags().HasPresumeKeyNotExists())
	require.Nil(t, it.Next())
	require.False(t, it.Valid())
}

func TestLongPrefix1(t *testing.T) {
	key1 := []byte{109, 68, 66, 115, 0, 0, 0, 0, 0, 250, 0, 0, 0, 0, 0, 0, 0, 104, 68, 66, 58, 49, 0, 0, 0, 0, 251}
	key2 := []byte{109, 68, 66, 115, 0, 0, 0, 0, 0, 250, 0, 0, 0, 0, 0, 0, 0, 105, 68, 66, 58, 49, 0, 0, 0, 0, 251}
	buffer := New()
	require.Nil(t, buffer.Set(key1, []byte{1}))
	require.Nil(t, buffer.Set(key2, []byte{2}))
	val, err := buffer.Get(key1)
	require.Nil(t, err)
	require.Equal(t, val, []byte{1})
	val, err = buffer.Get(key2)
	require.Nil(t, err)
	require.Equal(t, val, []byte{2})
	require.Nil(t, buffer.Set(key2, []byte{3}))
	val, err = buffer.Get(key2)
	require.Nil(t, err)
	require.Equal(t, val, []byte{3})
}

func TestLongPrefix2(t *testing.T) {
	tree := New()
	key1 := []byte{0, 97, 0, 0, 0, 0, 0, 0, 0, 248, 0, 0, 0, 0, 0, 0, 0, 108, 127, 255, 255, 255, 255, 255, 255, 255}
	key2 := []byte{0, 97, 0, 0, 0, 0, 0, 0, 0, 248, 0, 0, 0, 0, 0, 0, 0, 108, 127, 255, 255, 255, 255, 255, 255, 254}
	key3 := []byte{0, 97, 0, 0, 0, 0, 0, 0, 0, 248, 0, 0, 0, 0, 0, 0, 0, 108, 127, 255, 255, 255, 255, 255, 255, 253}
	key4 := []byte{0, 97, 0, 0, 0, 0, 0, 0, 0, 248, 0, 0, 0, 0, 0, 0, 0, 76}
	key5 := []byte{0, 97, 0, 0, 0, 0, 0, 0, 0, 248, 0, 0, 0, 0, 0, 0, 0, 108, 127, 255, 255, 255, 255, 255, 255, 252}
	require.Nil(t, tree.Set(key1, key1))
	require.Nil(t, tree.Set(key2, key2))
	require.Nil(t, tree.Set(key3, key3))
	require.Nil(t, tree.Set(key4, key4))
	require.Nil(t, tree.Set(key5, key5))
	require.Nil(t, tree.Set(key4, key4))
	val, err := tree.Get(key1)
	require.Nil(t, err)
	require.Equal(t, val, key1)
	val, err = tree.Get(key2)
	require.Nil(t, err)
	require.Equal(t, val, key2)
	val, err = tree.Get(key3)
	require.Nil(t, err)
	require.Equal(t, val, key3)
	val, err = tree.Get(key4)
	require.Nil(t, err)
	require.Equal(t, val, key4)
	val, err = tree.Get(key5)
	require.Nil(t, err)
	require.Equal(t, val, key5)
}

func TestFlagOnlyKey(t *testing.T) {
	tree := New()
	tree.Set([]byte{0}, nil, kv.SetAssertNone)
	flags, err := tree.GetFlags([]byte{0})
	require.Nil(t, err)
	require.False(t, flags.HasAssertionFlags())
	_, err = tree.Get([]byte{0})
	require.Error(t, err)
}

func TestSearchPrefixMisatch(t *testing.T) {
	tree := New()
	tree.Set([]byte{1, 1, 1, 1, 1, 1}, []byte{1, 1, 1, 1, 1, 1})
	tree.Set([]byte{1, 1, 1, 1, 1, 2}, []byte{1, 1, 1, 1, 1, 2})
	_, err := tree.Get([]byte{1, 1, 1, 3, 1, 1})
	require.NotNil(t, err)
}

func TestSearchOptimisticMismatch(t *testing.T) {
	tree := New()
	prefix := make([]byte, 22)
	tree.Set(append(prefix, []byte{1}...), prefix)
	tree.Set(append(prefix, []byte{2}...), prefix)
	// the search key is matched within maxInNodePrefixLen, but the full key is not matched.
	_, err := tree.Get(append(make([]byte, 21), []byte{1, 1}...))
	require.NotNil(t, err)
}

func TestExpansion(t *testing.T) {
	// expand leaf
	tree := New()
	prefix := make([]byte, maxInNodePrefixLen)
	tree.Set(append(prefix, []byte{1, 1, 1, 1}...), []byte{1})
	an := tree.root.asNode4(&tree.allocator).children[0]
	require.Equal(t, an.kind, typeLeaf)
	tree.Set(append(prefix, []byte{1, 1, 1, 2}...), []byte{2})
	an = tree.root.asNode4(&tree.allocator).children[0]
	require.Equal(t, an.kind, typeNode4)
	n4 := an.asNode4(&tree.allocator)
	require.Equal(t, n4.nodeNum, uint8(2))
	require.Equal(t, n4.prefixLen, uint32(22))
	require.Equal(t, n4.keys[:2], []byte{1, 2})
	require.Equal(t, n4.children[0].asLeaf(&tree.allocator).GetKey(), append(prefix, []byte{1, 1, 1, 1}...))
	require.Equal(t, n4.children[1].asLeaf(&tree.allocator).GetKey(), append(prefix, []byte{1, 1, 1, 2}...))
	oldAddr := an.addr

	// expand node
	tree.Set(append(prefix, []byte{1, 255, 2}...), []byte{1, 2})
	an = tree.root.asNode4(&tree.allocator).children[0]
	require.Equal(t, an.kind, typeNode4)
	require.NotEqual(t, an.addr, oldAddr) // the node is expanded, parent node is the newly created.
	n4 = an.asNode4(&tree.allocator)
	require.Equal(t, n4.nodeNum, uint8(2))
	require.Equal(t, n4.prefixLen, uint32(20))
	// the old node4 is a child of new node4 now.
	oldAn := n4.children[0]
	require.Equal(t, oldAn.kind, typeNode4)
	require.Equal(t, oldAn.addr, oldAddr)
	oldN4 := oldAn.asNode4(&tree.allocator)
	require.Equal(t, oldN4.prefixLen, uint32(1))
	require.Equal(t, oldN4.prefix[:1], []byte{1})
	require.Equal(t, n4.keys[:2], []byte{1, 255})
	require.Equal(t, n4.children[1].asLeaf(&tree.allocator).GetKey(), append(prefix, []byte{1, 255, 2}...))
}

func TestDiscardValues(t *testing.T) {
	tree := New()
	tree.Set([]byte{1}, []byte{2})
	it := tree.IterWithFlags(nil, nil)
	handle := it.Handle()
	val, exist := tree.GetValueByHandle(handle)
	require.Equal(t, val, []byte{2})
	require.True(t, exist)
	key := tree.GetKeyByHandle(handle)
	require.Equal(t, key, []byte{1})

	tree.DiscardValues()
	_, exist = tree.GetValueByHandle(handle)
	require.False(t, exist)
	key = tree.GetKeyByHandle(handle)
	require.Equal(t, key, []byte{1})
	require.Panics(t, func() {
		tree.Get([]byte{3})
	})
	require.Panics(t, func() {
		tree.Set([]byte{3}, []byte{4})
	})
}

func encodeTableKey(tid int64, suffix byte) []byte {
	var k [10]byte
	k[0] = 't'
	u := uint64(tid) ^ 0x8000000000000000
	k[1] = byte(u >> 56)
	k[2] = byte(u >> 48)
	k[3] = byte(u >> 40)
	k[4] = byte(u >> 32)
	k[5] = byte(u >> 24)
	k[6] = byte(u >> 16)
	k[7] = byte(u >> 8)
	k[8] = byte(u)
	k[9] = suffix
	return k[:]
}

func TestARTDirtyTableTrackingAndReset(t *testing.T) {
	tree := New()
	require.False(t, tree.HasDirtyTablePrefix())
	require.False(t, tree.MaybeHasTableID(42))
	ids, ok, exact := tree.DirtyTableIDsExact(nil)
	require.True(t, ok)
	require.True(t, exact)
	require.Empty(t, ids)

	// Flags-only update does not mark table dirty.
	k1 := encodeTableKey(42, 1)
	tree.Set(k1, nil, kv.SetKeyLocked)
	require.False(t, tree.HasDirtyTablePrefix())

	// Non-table key does not mark table dirty.
	tree.Set([]byte("m_meta_key"), []byte("v"))
	require.False(t, tree.HasDirtyTablePrefix())
	require.False(t, tree.MaybeHasTableID(42))

	// Table keys (including negative table IDs) are tracked accurately.
	tree.Set(k1, []byte("v1"))
	tree.Set(encodeTableKey(-7, 2), []byte("v2"))
	require.True(t, tree.HasDirtyTablePrefix())
	require.True(t, tree.MaybeHasTableID(42))
	require.True(t, tree.MaybeHasTableID(-7))
	require.False(t, tree.MaybeHasTableID(99))
	ids, ok, exact = tree.DirtyTableIDsExact(nil)
	require.True(t, ok)
	require.True(t, exact)
	require.ElementsMatch(t, []int64{42, -7}, ids)

	// Staging Cleanup marks hadRevert so exact becomes false while entries remain.
	h := tree.Staging()
	tree.Set(encodeTableKey(100, 3), []byte("v3"))
	tree.Cleanup(h)
	_, ok, exact = tree.DirtyTableIDsExact(nil)
	require.True(t, ok)
	require.False(t, exact)

	// Overflow > 16 distinct tables degrades conservatively.
	for tid := int64(200); tid < 225; tid++ {
		tree.Set(encodeTableKey(tid, 1), []byte("v"))
	}
	require.True(t, tree.HasDirtyTablePrefix())
	require.True(t, tree.MaybeHasTableID(999999))
	_, ok, exact = tree.DirtyTableIDsExact(nil)
	require.False(t, ok)
	require.False(t, exact)

	// Populate node expansions (node4->16->48->256), then Reset.
	for i := 0; i < 300; i++ {
		tree.Set([]byte{'k', byte(i >> 8), byte(i)}, []byte("val"))
	}
	tree.Reset()
	require.EqualValues(t, 0, tree.allocator.nodeAllocator.blockedSnapshotCnt.Load())
	require.False(t, tree.HasDirtyTablePrefix())
	ids, ok, exact = tree.DirtyTableIDsExact(nil)
	require.True(t, ok)
	require.True(t, exact)
	require.Empty(t, ids)

	// Re-inserting after Reset must work cleanly with cleared free lists.
	for i := 0; i < 128; i++ {
		k := []byte{'r', byte(i)}
		tree.Set(k, []byte{byte(i)})
	}
	for i := 0; i < 128; i++ {
		v, err := tree.Get([]byte{'r', byte(i)})
		require.NoError(t, err)
		require.Equal(t, []byte{byte(i)}, v)
	}
}

func TestARTResetPreservesLiveSnapshotCount(t *testing.T) {
	t.Run("open A, Reset, open B, close A, close B", func(t *testing.T) {
		tree := New()
		for i := 0; i < 32; i++ {
			tree.Set([]byte{'a', byte(i)}, []byte("v1"))
		}
		iterA := tree.GetSnapshot().NewSnapshotIterator(nil, nil, false)
		require.EqualValues(t, 1, tree.allocator.nodeAllocator.blockedSnapshotCnt.Load())

		tree.Reset()
		require.EqualValues(t, 1, tree.allocator.nodeAllocator.blockedSnapshotCnt.Load())
		require.Empty(t, tree.allocator.nodeAllocator.freeNode4)
		require.Empty(t, tree.allocator.nodeAllocator.unusedNode4)

		iterB := tree.GetSnapshot().NewSnapshotIterator(nil, nil, false)
		require.EqualValues(t, 2, tree.allocator.nodeAllocator.blockedSnapshotCnt.Load())

		// Trigger node4 -> node16 -> node48 expansion while iterB is open;
		// replaced nodes must go to unused lists rather than free lists.
		for i := 0; i < 32; i++ {
			tree.Set([]byte{'b', byte(i)}, []byte("v2"))
		}
		require.NotEmpty(t, tree.allocator.nodeAllocator.unusedNode4)
		require.Empty(t, tree.allocator.nodeAllocator.freeNode4)

		// Closing iterA while iterB is still open must NOT release unused nodes.
		iterA.Close()
		require.EqualValues(t, 1, tree.allocator.nodeAllocator.blockedSnapshotCnt.Load())
		require.NotEmpty(t, tree.allocator.nodeAllocator.unusedNode4)
		require.Empty(t, tree.allocator.nodeAllocator.freeNode4)

		// Closing iterB drops count to 0 and moves unused nodes to free lists.
		iterB.Close()
		require.EqualValues(t, 0, tree.allocator.nodeAllocator.blockedSnapshotCnt.Load())
		require.Empty(t, tree.allocator.nodeAllocator.unusedNode4)
		require.NotEmpty(t, tree.allocator.nodeAllocator.freeNode4)
	})

	t.Run("open A, Reset, close A does not underflow", func(t *testing.T) {
		tree := New()
		tree.Set([]byte("k1"), []byte("v1"))
		iterA := tree.GetSnapshot().NewSnapshotIterator(nil, nil, false)
		require.EqualValues(t, 1, tree.allocator.nodeAllocator.blockedSnapshotCnt.Load())

		tree.Reset()
		require.EqualValues(t, 1, tree.allocator.nodeAllocator.blockedSnapshotCnt.Load())

		iterA.Close()
		require.EqualValues(t, 0, tree.allocator.nodeAllocator.blockedSnapshotCnt.Load())
	})
}
