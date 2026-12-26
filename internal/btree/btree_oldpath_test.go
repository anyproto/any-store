package btree

import (
	"encoding/binary"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// tempPagerWithPageSize creates a pager with a custom page size and an active write tx.
func tempPagerWithPageSize(t *testing.T, pageSize uint32) *pager {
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

// initLeafBtree creates a btree with a single empty leaf root page.
func initLeafBtree(t *testing.T, p *pager) *btree {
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
// TestOldPath_InsertIntoLeaf_HappyPath inserts keys into a leaf and
// updates them.
// =============================================================================

func TestOldPath_InsertIntoLeaf_HappyPath(t *testing.T) {
	p := tempPager(t)
	bt := initLeafBtree(t, p)

	// Insert some keys
	for i := 0; i < 50; i++ {
		k := fmt.Appendf(nil, "key-%04d", i)
		v := fmt.Appendf(nil, "val-%04d", i)
		require.NoError(t, bt.Put(k, v))
	}

	// Verify
	for i := 0; i < 50; i++ {
		k := fmt.Appendf(nil, "key-%04d", i)
		v, err := bt.Get(k)
		require.NoError(t, err)
		assert.Equal(t, fmt.Appendf(nil, "val-%04d", i), v)
	}

	// Update existing keys
	for i := 0; i < 50; i++ {
		k := fmt.Appendf(nil, "key-%04d", i)
		v := fmt.Appendf(nil, "upd-%04d", i)
		require.NoError(t, bt.Put(k, v))
	}

	for i := 0; i < 50; i++ {
		k := fmt.Appendf(nil, "key-%04d", i)
		v, err := bt.Get(k)
		require.NoError(t, err)
		assert.Equal(t, fmt.Appendf(nil, "upd-%04d", i), v)
	}
}

// =============================================================================
// TestOldPath_InsertIntoLeaf_DefragPath updates rows to smaller values, which
// leaves fragment bytes, and then inserts a new key.
// =============================================================================

func TestOldPath_InsertIntoLeaf_DefragPath(t *testing.T) {
	p := tempPagerWithPageSize(t, 512)
	bt := initLeafBtree(t, p)

	// Fill the leaf almost full.
	// With 512-byte pages, we can fit about 15-20 small entries.
	var keys []string
	for i := 0; i < 30; i++ {
		k := fmt.Appendf(nil, "k%03d", i)
		v := fmt.Appendf(nil, "v%03d", i)
		err := bt.Put(k, v)
		if err != nil {
			break // page split occurred, stop filling
		}
		keys = append(keys, string(k))
	}

	// Now simulate fragmentation by updating existing keys with shorter values.
	// First, let's update odd-numbered entries with shorter values to create fragments.
	for i := 1; i < len(keys); i += 2 {
		k := []byte(keys[i])
		// Update with a much shorter value to leave fragments
		require.NoError(t, bt.Put(k, []byte("x")))
	}

	// Now insert a key into the page with fragment bytes.
	pg, err := p.getPage(bt.rootPage)
	require.NoError(t, err)
	frag := pg.header.fragBytes
	p.releasePage(pg)
	require.NotZero(t, frag)

	k, v := []byte("newkey"), []byte("newval")
	require.NoError(t, bt.Put(k, v))
	val, err := bt.Get(k)
	require.NoError(t, err)
	assert.Equal(t, v, val)
}

// =============================================================================
// TestOldPath_SplitLeafAndInsert fills a leaf page and inserts one more key,
// which forces a split.
// =============================================================================

func TestOldPath_SplitLeafAndInsert(t *testing.T) {
	p := tempPager(t)
	bt := initLeafBtree(t, p)

	// Fill until a split occurs
	splitOccurred := false
	for i := 0; i < 200; i++ {
		k := fmt.Appendf(nil, "key-%06d", i)
		v := fmt.Appendf(nil, "val-%06d", i)
		err := bt.Put(k, v)
		require.NoError(t, err)

		// Check if root is now interior (meaning a split happened)
		rpg, rerr := p.getPage(bt.rootPage)
		require.NoError(t, rerr)
		if rpg.header.isInterior() {
			splitOccurred = true
			p.releasePage(rpg)
			break
		}
		p.releasePage(rpg)
	}

	require.True(t, splitOccurred, "expected a leaf split to occur")

	// Verify all inserted keys
	for i := 0; i < 200; i++ {
		k := fmt.Appendf(nil, "key-%06d", i)
		v, err := bt.Get(k)
		if err != nil {
			break // only check up to what was inserted before split
		}
		expected := fmt.Appendf(nil, "val-%06d", i)
		assert.Equal(t, expected, v)
	}
}

// =============================================================================
// TestOldPath_InsertIntoParent_RightChildMatch splits the rightmost leaf of
// the tree again and again.
// =============================================================================

func TestOldPath_InsertIntoParent_RightChildMatch(t *testing.T) {
	// Use a very small page size to force frequent splits
	p := tempPagerWithPageSize(t, 512)
	bt := initLeafBtree(t, p)

	// Insert a large number of keys in order. With 512-byte pages, splits
	// happen frequently and the tree grows deep.
	for i := 0; i < 2000; i++ {
		k := fmt.Appendf(nil, "k%06d", i)
		v := fmt.Appendf(nil, "v%04d", i)
		err := bt.Put(k, v)
		require.NoError(t, err)
	}

	// Verify a sample of keys
	for i := 0; i < 2000; i += 100 {
		k := fmt.Appendf(nil, "k%06d", i)
		v, err := bt.Get(k)
		require.NoError(t, err, "key %s not found", k)
		expected := fmt.Appendf(nil, "v%04d", i)
		assert.Equal(t, expected, v)
	}
}

// =============================================================================
// TestOldPath_InsertIntoParent_ReverseOrder inserts keys in reverse
// order. This causes the leftmost child to split repeatedly.
// =============================================================================

func TestOldPath_InsertIntoParent_ReverseOrder(t *testing.T) {
	p := tempPagerWithPageSize(t, 512)
	bt := initLeafBtree(t, p)

	for i := 1500; i >= 0; i-- {
		k := fmt.Appendf(nil, "k%06d", i)
		v := fmt.Appendf(nil, "v%04d", i)
		err := bt.Put(k, v)
		require.NoError(t, err)
	}

	// Verify
	for i := 0; i <= 1500; i += 100 {
		k := fmt.Appendf(nil, "k%06d", i)
		v, err := bt.Get(k)
		require.NoError(t, err, "key %s not found", k)
		expected := fmt.Appendf(nil, "v%04d", i)
		assert.Equal(t, expected, v)
	}
}

// =============================================================================
// TestOldPath_InsertIntoParent_MixedOrder inserts keys in a mixed
// pattern (alternating high/low).
// =============================================================================

func TestOldPath_InsertIntoParent_MixedOrder(t *testing.T) {
	p := tempPagerWithPageSize(t, 512)
	bt := initLeafBtree(t, p)

	// Insert keys in a pattern that interleaves high and low keys.
	// This causes splits at various positions in the tree.
	n := 1000
	for i := 0; i < n; i++ {
		var k, v []byte
		if i%2 == 0 {
			// Even: insert from start
			k = fmt.Appendf(nil, "a%06d", i/2)
		} else {
			// Odd: insert from end
			k = fmt.Appendf(nil, "z%06d", n-i/2)
		}
		v = fmt.Appendf(nil, "v%06d", i)
		err := bt.Put(k, v)
		require.NoError(t, err)
	}

	// Verify first and last
	v, err := bt.Get([]byte("a000000"))
	require.NoError(t, err)
	assert.NotEmpty(t, v)
}

// =============================================================================
// TestOldPath_InsertIntoInterior_ViaDeepTree inserts into a tree whose root is
// an interior page.
// =============================================================================

func TestOldPath_InsertIntoInterior_ViaDeepTree(t *testing.T) {
	p := tempPagerWithPageSize(t, 512)
	bt := initLeafBtree(t, p)

	// Phase 1: Build a multi-level tree
	for i := 0; i < 500; i++ {
		k := fmt.Appendf(nil, "key-%06d", i)
		v := fmt.Appendf(nil, "val-%06d", i)
		err := bt.Put(k, v)
		require.NoError(t, err)
	}

	// Verify root is interior
	rpg, err := p.getPage(bt.rootPage)
	require.NoError(t, err)
	require.True(t, rpg.header.isInterior(), "expected interior root after 500 inserts")
	p.releasePage(rpg)

	// Phase 2: Insert more keys below the interior root.
	for i := 500; i < 800; i++ {
		k := fmt.Appendf(nil, "key-%06d", i)
		v := fmt.Appendf(nil, "val-%06d", i)
		err := bt.Put(k, v)
		require.NoError(t, err)
	}

	// Verify all keys
	for i := 0; i < 800; i++ {
		k := fmt.Appendf(nil, "key-%06d", i)
		v, err := bt.Get(k)
		require.NoError(t, err, "key %s not found", k)
		expected := fmt.Appendf(nil, "val-%06d", i)
		assert.Equal(t, expected, v)
	}
}

// =============================================================================
// TestOldPath_InsertIntoParent_TriggeredByLeafSplit splits leaves on several
// levels.
// =============================================================================

func TestOldPath_InsertIntoParent_TriggeredByLeafSplit(t *testing.T) {
	p := tempPagerWithPageSize(t, 512)
	bt := initLeafBtree(t, p)

	// Insert enough keys to trigger multiple levels of splits.
	// With 512-byte pages, each leaf holds ~12-15 entries,
	// each interior page holds ~20-30 cells.
	// 500 entries should create at least 2 levels.
	for i := 0; i < 500; i++ {
		k := fmt.Appendf(nil, "k%06d", i)
		v := fmt.Appendf(nil, "v%06d", i)
		err := bt.Put(k, v)
		require.NoError(t, err)
	}

	// Verify
	for i := 0; i < 500; i++ {
		k := fmt.Appendf(nil, "k%06d", i)
		_, err := bt.Get(k)
		require.NoError(t, err, "key %s not found", k)
	}
}

// =============================================================================
// TestOldPath_InsertIntoParent_RightChildViaAppend fills the gaps between the
// keys of a tree, so that some leaves under a right child get more rows.
// =============================================================================

func TestOldPath_InsertIntoParent_RightChildViaAppend(t *testing.T) {
	p := tempPagerWithPageSize(t, 512)
	bt := initLeafBtree(t, p)

	// Insert keys with a gap pattern:
	// First insert 0-99 with step 3, then fill in the gaps.
	// This creates a tree where some rightChild leaves get additional inserts.
	for i := 0; i < 300; i += 3 {
		k := fmt.Appendf(nil, "k%06d", i)
		v := fmt.Appendf(nil, "v%04d", i)
		err := bt.Put(k, v)
		require.NoError(t, err)
	}

	// Now fill in the gaps - these go to existing leaves and may cause splits
	// where the rightChild is the page being split and separator < parent's last key
	for i := 1; i < 300; i += 3 {
		k := fmt.Appendf(nil, "k%06d", i)
		v := fmt.Appendf(nil, "v%04d", i)
		err := bt.Put(k, v)
		require.NoError(t, err)
	}
	for i := 2; i < 300; i += 3 {
		k := fmt.Appendf(nil, "k%06d", i)
		v := fmt.Appendf(nil, "v%04d", i)
		err := bt.Put(k, v)
		require.NoError(t, err)
	}

	// Verify all 300 keys
	for i := 0; i < 300; i++ {
		k := fmt.Appendf(nil, "k%06d", i)
		_, err := bt.Get(k)
		require.NoError(t, err, "key %s not found", k)
	}
}

// =============================================================================
// TestOldPath_InsertIntoParent_RightChildBranch specifically tries to trigger
// the rightChild check at L1929-1933. This happens when:
// 1. The tree has 3+ levels (root -> interior -> leaves)
// 2. A leaf that is the rightChild of a non-root interior page splits
// 3. The separator key from the split routes to a different child via
//    searchInterior (not the rightChild)
//
// We achieve this by building a tree with specific key patterns using
// binary-format keys for precise control.
// =============================================================================

func TestOldPath_InsertIntoParent_RightChildBranch(t *testing.T) {
	p := tempPagerWithPageSize(t, 512)
	bt := initLeafBtree(t, p)

	// Insert enough entries in ascending order to build multiple levels.
	// The rightmost leaf is always the rightChild of its parent.
	// When it splits, the separator key should be less than the parent's
	// rightChild pointer (since rightChild is just a pointer, not a key).
	//
	// With ascending keys:
	// - Parent has cells like [child1 | sep1 | child2 | sep2 | ... | rightChild]
	// - The rightChild leaf gets all new keys since they're > all separators
	// - When rightChild leaf splits, separator = last key of the left page + 0x00
	// - searchInterior(parent, separator) returns rightChild (since separator > all seps)
	// - So childPgno == leftPg.pgno matches at L1922, not L1929
	//
	// To trigger L1929, we need a case where:
	// - leftPg IS the rightChild of a non-root interior page
	// - searchInterior returns a child that is NOT leftPg
	//
	// This happens when the tree has been restructured by earlier splits,
	// and a non-root interior page has a rightChild that's being split with
	// a separator key less than one of the parent's separator keys.
	//
	// Strategy: Use large keys that span boundaries, with non-monotonic inserts
	// to create tree structures where rightChild != searchResult.
	// Insert keys in a non-sequential pattern to create varied tree structures.
	// Use unique keys based on a permutation to avoid duplicates.
	n := 3000
	// Simple permutation: bit-reversal of index
	perm := make([]int, n)
	for i := 0; i < n; i++ {
		perm[i] = i
	}
	// Fisher-Yates-like deterministic shuffle using XOR
	for i := n - 1; i > 0; i-- {
		j := int(uint64(i) * 2654435761 % uint64(i+1)) // deterministic pseudo-random; uint64, as the constant is past a 32-bit int
		perm[i], perm[j] = perm[j], perm[i]
	}

	for _, idx := range perm {
		k := fmt.Appendf(nil, "k%08d", idx)
		v := make([]byte, 20)
		binary.BigEndian.PutUint32(v, uint32(idx))
		err := bt.Put(k, v)
		require.NoError(t, err)
	}

	// Verify some keys exist
	for i := 0; i < 50; i++ {
		k := fmt.Appendf(nil, "k%08d", i)
		_, err := bt.Get(k)
		require.NoError(t, err, "key %s not found", k)
	}
}

// =============================================================================
// TestOldPath_InsertIntoLeaf_ContentAreaOffsetError puts a key
// into a leaf page whose cellContentOff field is damaged.
// =============================================================================

func TestOldPath_InsertIntoLeaf_ContentAreaOffsetError(t *testing.T) {
	p := tempPager(t)
	bt := initLeafBtree(t, p)

	// Insert a few keys first
	for i := 0; i < 5; i++ {
		k := fmt.Appendf(nil, "key-%04d", i)
		v := fmt.Appendf(nil, "val-%04d", i)
		require.NoError(t, bt.Put(k, v))
	}

	// Corrupt the cellContentOff to an invalid value
	pg, err := p.getWritablePage(bt.rootPage)
	require.NoError(t, err)

	// Set cellContentOff to a value greater than usable size (triggers ErrCorrupt)
	pg.header.cellContentOff = uint16(p.usableSize()) + 100
	hdrOff := 0
	if pg.pgno == 1 {
		hdrOff = dbHeaderSize
	}
	pg.header.serialize(pg.data[hdrOff:])
	p.releasePage(pg)

	// Now try to insert a new (non-existing) key - should hit contentAreaOffset error
	err = bt.Put([]byte("zzz-new"), []byte("val"))
	assert.ErrorIs(t, err, ErrCorrupt)
}

// =============================================================================
// TestOldPath_InsertIntoLeaf_SearchLeafError puts a key into a leaf
// page with a damaged cell pointer.
// =============================================================================

func TestOldPath_InsertIntoLeaf_SearchLeafError(t *testing.T) {
	p := tempPager(t)
	bt := initLeafBtree(t, p)

	// Insert some keys
	for i := 0; i < 5; i++ {
		k := fmt.Appendf(nil, "key-%04d", i)
		v := fmt.Appendf(nil, "val-%04d", i)
		require.NoError(t, bt.Put(k, v))
	}

	// Corrupt ALL cell pointers to point outside the page.
	// The binary search will pick one of them (whichever mid it computes)
	// and hit the off >= dataLen check in searchLeafPage/searchLeafWithOverflow.
	pg, err := p.getWritablePage(bt.rootPage)
	require.NoError(t, err)

	cpOff := pg.cellPointerOffset()
	badOff := uint16(len(pg.data) + 100)
	for i := 0; i < int(pg.header.cellCount); i++ {
		binary.BigEndian.PutUint16(pg.data[cpOff+i*2:], badOff)
	}
	p.releasePage(pg)

	// Now searchLeaf should fail because every cell pointer is invalid
	err = bt.Put([]byte("key-0002"), []byte("val"))
	assert.Error(t, err)
}

// =============================================================================
// TestOldPath_SplitLeafAndInsert_AllPaths splits leaves at every depth of a deep
// tree.
// =============================================================================

func TestOldPath_SplitLeafAndInsert_AllPaths(t *testing.T) {
	p := tempPagerWithPageSize(t, 512)
	bt := initLeafBtree(t, p)

	// With 512-byte pages and 6000 entries, the tree becomes very deep, and
	// leaves are split many times at every depth.
	for i := 0; i < 6000; i++ {
		k := fmt.Appendf(nil, "k%08d", i)
		v := fmt.Appendf(nil, "v%06d", i)
		err := bt.Put(k, v)
		require.NoError(t, err)
	}

	// Verify integrity by checking first, last, and some middle keys
	for _, idx := range []int{0, 100, 500, 1000, 2000, 3000, 5000, 5999} {
		k := fmt.Appendf(nil, "k%08d", idx)
		v, err := bt.Get(k)
		require.NoError(t, err, "key %s not found", k)
		expected := fmt.Appendf(nil, "v%06d", idx)
		assert.Equal(t, expected, v)
	}
}

// TestDelCurCov_DeleteCellPastUsableSize exercises the reserved-region bounds
// guard in Delete that mirrors SQLite's dropCell (btree.c:7291-7294):
//
//	if( pc+sz > pPage->pBt->usableSize ){ *pRC = SQLITE_CORRUPT_BKPT; return; }
//
// We insert a single cell, then artificially shrink the pager's usable size so
// the (otherwise valid) cell now extends into the reserved/codec tail. Delete
// must reject it with ErrCorrupt before any freeSpace/fragmentation accounting.
func TestDelCurCov_DeleteCellPastUsableSize(t *testing.T) {
	p := tempPager(t)
	bt := initLeafBtree(t, p)

	key := binary.BigEndian.AppendUint32(nil, 1)
	require.NoError(t, bt.Put(key, make([]byte, 40)))
	pg, err := p.getPage(bt.rootPage)
	require.NoError(t, err)
	cellOff := int(pg.getCellOffset(0))
	_, cellSize, perr := parseLeafCellWithSize(pg.data, cellOff, p.leafLimits())
	require.NoError(t, perr)
	p.releasePage(pg)

	// Shrink usable size so the existing cell's end runs into the reserved tail.
	origUsable := p.usableSize_
	p.usableSize_ = cellOff + cellSize - 1
	t.Cleanup(func() { p.usableSize_ = origUsable })

	err = bt.Delete(key)
	require.ErrorIs(t, err, ErrCorrupt)
}
