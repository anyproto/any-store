package btree

import (
	"encoding/binary"
	"fmt"
	"math/rand"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// tempPagerSmall creates a pager with a specific page size and begins a write tx.
func tempPagerSmall(t *testing.T, pageSize uint32) *pager {
	t.Helper()
	freshPageBufferPool(t)
	p := newPager(filepath.Join(t.TempDir(), "t.db"), pageSize, 200, true)
	require.NoError(t, p.open())
	_, slot, err := p.beginRead()
	require.NoError(t, err)
	require.NoError(t, p.beginWrite(WalIndexHdr{}))
	t.Cleanup(func() {
		_ = p.rollback()
		p.endRead(slot)
		_ = p.close()
	})
	return p
}

// initBtreeLeafRoot sets up a fresh btree with a leaf root page.
func initBtreeLeafRoot(t *testing.T, p *pager) *btree {
	t.Helper()
	rootPg, err := p.allocatePage()
	require.NoError(t, err)
	bt := &btree{pager: p, rootPage: rootPg.pgno, writable: true}

	rootPg.header.pageType = pageTypeLeafIdx
	rootPg.header.cellContentOff = uint16(p.usableSize())
	hdr := 0
	if rootPg.pgno == 1 {
		hdr = dbHeaderSize
	}
	rootPg.header.serialize(rootPg.data[hdr:])
	p.releasePage(rootPg)
	return bt
}

// =============================================================================
// Test: Interior page split
//
// Uses the normal Put API with 512-byte pages and enough keys to force
// interior pages to overflow and split. Inserts keys in random order to
// ensure the separator lands in the middle.
// =============================================================================

func TestIntSplit_PathTrackedInteriorSplit(t *testing.T) {
	db := tempDBWithPageSize(t, 512)
	tx, err := db.BeginWrite()
	require.NoError(t, err)
	_, err = tx.CreateNamespace("t1")
	require.NoError(t, err)
	require.NoError(t, tx.Commit())

	// With 512-byte pages and 4-byte keys + 4-byte values:
	// - Leaf page capacity ~35 cells
	// - Interior page capacity ~45 cells
	// - One level: ~45 leaves * 35 = ~1575 keys to fill root interior
	// - After that, root interior splits on next leaf split
	// Insert 3000 keys in random order to force interior splits with
	// non-rightmost insertions.
	keys := make([]int, 3000)
	for i := range keys {
		keys[i] = i + 1
	}
	// Shuffle to ensure splits happen at non-rightmost positions
	rng := rand.New(rand.NewSource(42))
	rng.Shuffle(len(keys), func(i, j int) { keys[i], keys[j] = keys[j], keys[i] })

	// Insert in batches to avoid one giant transaction
	batchSize := 500
	for start := 0; start < len(keys); start += batchSize {
		end := start + batchSize
		if end > len(keys) {
			end = len(keys)
		}
		tx, err := db.BeginWrite()
		require.NoError(t, err)
		ns, err := db.getNamespaceLocked("t1")
		require.NoError(t, err)
		for _, k := range keys[start:end] {
			key := binary.BigEndian.AppendUint32(nil, uint32(k))
			val := binary.BigEndian.AppendUint32(nil, uint32(k))
			require.NoError(t, tx.Put(ns, key, val))
		}
		require.NoError(t, tx.Commit())
	}

	require.NoError(t, db.IntegrityCheck())
	assert.Equal(t, 3000, countKeys(t, db, "t1"))
}

// =============================================================================
// Test: Leaf splits on several levels, ascending keys, 512-byte pages
// =============================================================================

func TestIntSplit_NonPathSplitLeafAndInsert(t *testing.T) {
	p := tempPagerSmall(t, 512)
	bt := initBtreeLeafRoot(t, p)

	// Insert enough keys to create a multi-level tree.
	// With 512-byte pages and ~15-byte key/value pairs, a leaf holds ~30 cells.
	// Need ~1000 keys to trigger multiple levels of splits.
	n := 1500
	for i := 0; i < n; i++ {
		k := fmt.Appendf(nil, "k-%06d", i)
		v := fmt.Appendf(nil, "v-%06d", i)
		require.NoError(t, bt.Put(k, v))
	}

	// Verify all keys
	count, cerr := bt.Count()
	require.NoError(t, cerr)
	assert.Equal(t, n, count)

	// Verify a sample of keys
	for i := 0; i < n; i += 100 {
		k := fmt.Appendf(nil, "k-%06d", i)
		v, gerr := bt.Get(k)
		require.NoError(t, gerr, "key %s not found", k)
		assert.Equal(t, fmt.Appendf(nil, "v-%06d", i), v)
	}
}

// =============================================================================
// Test: Leaf splits with random key order
//
// Inserts keys in random order with 512-byte pages.
// Random order ensures leaf splits happen at non-rightmost positions in
// interior pages.
// =============================================================================

func TestIntSplit_NonPathRandomOrderSplits(t *testing.T) {
	p := tempPagerSmall(t, 512)
	bt := initBtreeLeafRoot(t, p)

	n := 2000
	keys := make([]int, n)
	for i := range keys {
		keys[i] = i
	}
	rng := rand.New(rand.NewSource(99))
	rng.Shuffle(len(keys), func(i, j int) { keys[i], keys[j] = keys[j], keys[i] })

	for _, idx := range keys {
		k := fmt.Appendf(nil, "r-%06d", idx)
		v := fmt.Appendf(nil, "v-%06d", idx)
		require.NoError(t, bt.Put(k, v))
	}

	count, cerr := bt.Count()
	require.NoError(t, cerr)
	assert.Equal(t, n, count)
}

// =============================================================================
// Test: Interior split with overflow separator keys (L1773-1776)
//
// Uses large keys (>102 bytes for 512-byte pages) to force overflow keys
// in interior cells during splits.
// =============================================================================

func TestIntSplit_OverflowInteriorKey(t *testing.T) {
	db := tempDBWithPageSize(t, 512)
	tx, err := db.BeginWrite()
	require.NoError(t, err)
	_, err = tx.CreateNamespace("t1")
	require.NoError(t, err)
	require.NoError(t, tx.Commit())

	// Insert keys that are large enough to cause overflow in interior cells.
	// maxLocalPayload(512) = 102 bytes. Keys > 102 bytes will overflow.
	n := 200
	for start := 0; start < n; start += 50 {
		end := start + 50
		if end > n {
			end = n
		}
		tx, err := db.BeginWrite()
		require.NoError(t, err)
		ns, err := db.getNamespaceLocked("t1")
		require.NoError(t, err)
		for i := start; i < end; i++ {
			// 150-byte key ensures overflow in interior cells
			k := make([]byte, 150)
			copy(k, fmt.Appendf(nil, "bigkey-%04d-", i))
			for j := 15; j < len(k); j++ {
				k[j] = byte('A' + (i % 26))
			}
			v := []byte("val")
			require.NoError(t, tx.Put(ns, k, v))
		}
		require.NoError(t, tx.Commit())
	}

	require.NoError(t, db.IntegrityCheck())
	assert.Equal(t, n, countKeys(t, db, "t1"))
}

// =============================================================================
// Test: Interior splits with overflowing dividers, 512-byte pages
// =============================================================================

func TestIntSplit_NonPathOverflowKeyInteriorSplit(t *testing.T) {
	p := tempPagerSmall(t, 512)
	bt := initBtreeLeafRoot(t, p)

	// Insert large keys to force overflow interior cells and interior splits.
	n := 300
	for i := 0; i < n; i++ {
		k := make([]byte, 120)
		copy(k, fmt.Appendf(nil, "lk-%04d-", i))
		for j := 10; j < len(k); j++ {
			k[j] = byte('a' + (i % 26))
		}
		v := []byte("v")
		require.NoError(t, bt.Put(k, v))
	}

	count, cerr := bt.Count()
	require.NoError(t, cerr)
	assert.Equal(t, n, count)
}

// =============================================================================
// Test: Interior splits with random key order
// =============================================================================

func TestIntSplit_DeepInteriorSplitRandomOrder(t *testing.T) {
	db := tempDBWithPageSize(t, 512)
	tx, err := db.BeginWrite()
	require.NoError(t, err)
	_, err = tx.CreateNamespace("t1")
	require.NoError(t, err)
	require.NoError(t, tx.Commit())

	n := 5000
	keys := make([]int, n)
	for i := range keys {
		keys[i] = i + 1
	}
	rng := rand.New(rand.NewSource(7))
	rng.Shuffle(len(keys), func(i, j int) { keys[i], keys[j] = keys[j], keys[i] })

	batchSize := 250
	for start := 0; start < n; start += batchSize {
		end := start + batchSize
		if end > n {
			end = n
		}
		tx, err := db.BeginWrite()
		require.NoError(t, err)
		ns, err := db.getNamespaceLocked("t1")
		require.NoError(t, err)
		for _, k := range keys[start:end] {
			key := binary.BigEndian.AppendUint32(nil, uint32(k))
			val := make([]byte, 20)
			binary.BigEndian.PutUint32(val, uint32(k))
			require.NoError(t, tx.Put(ns, key, val))
		}
		require.NoError(t, tx.Commit())
	}

	require.NoError(t, db.IntegrityCheck())
	assert.Equal(t, n, countKeys(t, db, "t1"))
}

// =============================================================================
// Test: Leaf splits below several interior levels
// =============================================================================

func TestIntSplit_NonPathMultiLevelTraversal(t *testing.T) {
	p := tempPagerSmall(t, 512)
	bt := initBtreeLeafRoot(t, p)

	// Insert enough keys to create 3+ levels.
	// With 512-byte pages and ~15-byte entries, need ~2000+ keys.
	n := 2500
	for i := 0; i < n; i++ {
		k := fmt.Appendf(nil, "m-%06d", i)
		v := fmt.Appendf(nil, "v-%04d", i)
		require.NoError(t, bt.Put(k, v))
	}

	count, cerr := bt.Count()
	require.NoError(t, cerr)
	assert.Equal(t, n, count)
}

// =============================================================================
// Test: An update to a value that doesn't fit on the page splits the leaf
// =============================================================================

func TestIntSplit_UpdateLeafCellNilPathSplit(t *testing.T) {
	p := tempPagerSmall(t, 512)
	bt := initBtreeLeafRoot(t, p)

	// First, fill a leaf page with small values
	n := 40
	for i := 0; i < n; i++ {
		k := fmt.Appendf(nil, "u-%06d", i)
		v := []byte("s") // small value
		require.NoError(t, bt.Put(k, v))
	}

	// Now update the keys with much larger values to split leaves
	for i := 0; i < n; i++ {
		k := fmt.Appendf(nil, "u-%06d", i)
		v := make([]byte, 200) // large value — will cause page overflow
		copy(v, fmt.Appendf(nil, "bigval-%04d", i))
		require.NoError(t, bt.Put(k, v))
	}

	count, cerr := bt.Count()
	require.NoError(t, cerr)
	assert.Equal(t, n, count)

	// Verify updated values
	for i := 0; i < n; i++ {
		k := fmt.Appendf(nil, "u-%06d", i)
		v, gerr := bt.Get(k)
		require.NoError(t, gerr, "key %s not found", k)
		expected := make([]byte, 200)
		copy(expected, fmt.Appendf(nil, "bigval-%04d", i))
		assert.Equal(t, expected, v)
	}
}

// =============================================================================
// Test: A divider goes into the middle of an interior page
// =============================================================================

func TestIntSplit_InPlaceInteriorInsertMiddle(t *testing.T) {
	db := tempDBWithPageSize(t, 512)
	tx, err := db.BeginWrite()
	require.NoError(t, err)
	_, err = tx.CreateNamespace("t1")
	require.NoError(t, err)
	require.NoError(t, tx.Commit())

	// Insert sequential keys first to build the tree structure
	tx, err = db.BeginWrite()
	require.NoError(t, err)
	ns, err := db.getNamespaceLocked("t1")
	require.NoError(t, err)
	for i := 0; i < 200; i++ {
		// Use even numbers to leave gaps
		key := binary.BigEndian.AppendUint32(nil, uint32(i*2))
		require.NoError(t, tx.Put(ns, key, make([]byte, 10)))
	}
	require.NoError(t, tx.Commit())

	// Now fill in the gaps — these insert separators in the middle of interior pages
	tx, err = db.BeginWrite()
	require.NoError(t, err)
	ns, err = db.getNamespaceLocked("t1")
	require.NoError(t, err)
	for i := 0; i < 200; i++ {
		key := binary.BigEndian.AppendUint32(nil, uint32(i*2+1))
		require.NoError(t, tx.Put(ns, key, make([]byte, 10)))
	}
	require.NoError(t, tx.Commit())

	require.NoError(t, db.IntegrityCheck())
	assert.Equal(t, 400, countKeys(t, db, "t1"))
}

// =============================================================================
// Test: Very large tree with mixed operations forcing all split paths
//
// This test combines insertions and updates in random order to maximize
// code coverage of all split-related paths.
// =============================================================================

func TestIntSplit_MixedInsertUpdateSplits(t *testing.T) {
	p := tempPagerSmall(t, 512)
	bt := initBtreeLeafRoot(t, p)

	// Phase 1: insert 500 keys sequentially
	for i := 0; i < 500; i++ {
		k := fmt.Appendf(nil, "x-%06d", i)
		v := []byte("val")
		require.NoError(t, bt.Put(k, v))
	}

	// Phase 2: update a subset with larger values to cause splits
	for i := 0; i < 500; i += 3 {
		k := fmt.Appendf(nil, "x-%06d", i)
		v := make([]byte, 300) // big enough to overflow the leaf
		copy(v, fmt.Appendf(nil, "big-%04d", i))
		require.NoError(t, bt.Put(k, v))
	}

	// Phase 3: insert more keys in random order
	more := make([]int, 500)
	for i := range more {
		more[i] = 500 + i
	}
	rng := rand.New(rand.NewSource(123))
	rng.Shuffle(len(more), func(i, j int) { more[i], more[j] = more[j], more[i] })

	for _, idx := range more {
		k := fmt.Appendf(nil, "x-%06d", idx)
		v := fmt.Appendf(nil, "v-%04d", idx)
		require.NoError(t, bt.Put(k, v))
	}

	count, cerr := bt.Count()
	require.NoError(t, cerr)
	assert.Equal(t, 1000, count)
}

// =============================================================================
// Test: Splits of leaves below two interior levels
// =============================================================================
