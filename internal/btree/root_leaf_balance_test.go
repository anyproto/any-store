package btree

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// pageHeaderOf returns the header of page pgno as the writer sees it.
func pageHeaderOf(t *testing.T, db *DB, pgno uint32) pageHeader {
	t.Helper()
	tx, err := db.BeginWrite()
	require.NoError(t, err)
	defer func() { require.NoError(t, tx.Rollback()) }()
	bt := &btree{pager: db.pager, rootPage: pgno, walMaxFrame: tx.walHdr.mxFrame, writable: true}
	pg, err := bt.getPage(pgno)
	require.NoError(t, err)
	defer db.pager.releasePage(pg)
	return pg.header
}

// createNamespaces creates the named namespaces in one transaction.
func createNamespaces(t testing.TB, db *DB, names ...string) {
	t.Helper()
	tx, err := db.BeginWrite()
	require.NoError(t, err)
	for _, name := range names {
		_, err = tx.CreateNamespace(name)
		require.NoError(t, err)
	}
	require.NoError(t, tx.Commit())
}

func requireNamespaces(t *testing.T, db *DB, names ...string) {
	t.Helper()
	rtx, err := db.BeginRead()
	require.NoError(t, err)
	defer func() { require.NoError(t, rtx.Rollback()) }()
	for _, name := range names {
		_, err = rtx.GetNamespace(name)
		require.NoError(t, err, "namespace %.8q", name)
	}
}

// longNames returns n distinct namespace names of the given length.
func longNames(n, length int) []string {
	names := make([]string, n)
	for i := range names {
		names[i] = fmt.Sprintf("%02d", i) + strings.Repeat("n", length-2)
	}
	return names
}

// A cell that fills a leaf to its last byte stays on the page
// (sz+2>nFree, btree.c:7433); a cell one byte longer goes to balance().
func TestLeafInsert_ExactFit(t *testing.T) {
	// 512-byte pages: 28 cells of 16 bytes fill a leaf (8 + 28*18), four names
	// of 93 bytes fill page 1 (108 + 4*101).
	key := func(i int) []byte { return binary.BigEndian.AppendUint32(nil, uint32(i)) }
	leafWith := func(t *testing.T, db *DB, ns *Namespace, first, n int) {
		tx, err := db.BeginWrite()
		require.NoError(t, err)
		for i := first; i < first+n; i++ {
			require.NoError(t, tx.Put(ns, key(i), make([]byte, 10)))
		}
		require.NoError(t, tx.Commit())
	}
	for _, extra := range []int{0, 1} {
		t.Run(fmt.Sprintf("root leaf/%d", extra), func(t *testing.T) {
			// given
			db := tempDBWithPageSize(t, 512)
			createNamespaces(t, db, "t1")
			ns, err := db.getNamespaceLocked("t1")
			require.NoError(t, err)
			leafWith(t, db, ns, 1, 27)
			before := balances(db)
			// when
			tx, err := db.BeginWrite()
			require.NoError(t, err)
			require.NoError(t, tx.Put(ns, key(28), make([]byte, 10+extra)))
			require.NoError(t, tx.Commit())
			// then
			hdr := pageHeaderOf(t, db, ns.rootPage)
			assert.Equal(t, extra == 0, hdr.isLeaf())
			assert.Equal(t, extra == 0, balances(db) == before)
			if extra == 0 {
				assert.Equal(t, uint16(28), hdr.cellCount)
				assert.Equal(t, uint16(8+28*2), hdr.cellContentOff, "no byte is free")
			}
			assert.Equal(t, 28, countKeys(t, db, "t1"))
			require.NoError(t, db.IntegrityCheck())
		})
		t.Run(fmt.Sprintf("page 1/%d", extra), func(t *testing.T) {
			db := tempDBWithPageSize(t, 512)
			names := longNames(4, 93)
			names[3] += strings.Repeat("x", extra)
			createNamespaces(t, db, names[:3]...)
			before := balances(db)
			createNamespaces(t, db, names[3])
			hdr := pageHeaderOf(t, db, 1)
			assert.Equal(t, extra == 0, hdr.isLeaf())
			assert.Equal(t, extra == 0, balances(db) == before)
			requireNamespaces(t, db, names...)
			require.NoError(t, db.IntegrityCheck())
		})
		t.Run(fmt.Sprintf("inner leaf/%d", extra), func(t *testing.T) {
			// given: the first leaf of a two-level tree with room for one cell
			db := tempDBWithPageSize(t, 512)
			createNamespaces(t, db, "t1")
			ns, err := db.getNamespaceLocked("t1")
			require.NoError(t, err)
			leafWith(t, db, ns, 100, 60)
			root := pageHeaderOf(t, db, ns.rootPage)
			require.True(t, root.isInterior())
			first := leftmostLeaf(t, db, ns.rootPage)
			tx, err := db.BeginWrite()
			require.NoError(t, err)
			for i := int(writerHeader(t, db, first).cellCount); i > 20; i-- {
				require.NoError(t, tx.Delete(ns, key(99+i)))
			}
			require.NoError(t, tx.Commit())
			leafWith(t, db, ns, 1, 27-int(pageHeaderOf(t, db, first).cellCount))
			require.Equal(t, uint16(27), pageHeaderOf(t, db, first).cellCount)
			before := balances(db)
			// when
			tx, err = db.BeginWrite()
			require.NoError(t, err)
			require.NoError(t, tx.Put(ns, key(50), make([]byte, 10+extra)))
			require.NoError(t, tx.Commit())
			// then
			assert.Equal(t, extra == 0, balances(db) == before)
			if extra == 0 {
				assert.Equal(t, uint16(28), pageHeaderOf(t, db, first).cellCount)
			}
			require.NoError(t, db.IntegrityCheck())
		})
	}
	// The same with a hole of three bytes on the page: the free bytes count,
	// not the gap.
	t.Run("fragments", func(t *testing.T) {
		db := tempDBWithPageSize(t, 512)
		createNamespaces(t, db, "t1")
		ns, err := db.getNamespaceLocked("t1")
		require.NoError(t, err)
		leafWith(t, db, ns, 1, 27)
		tx, err := db.BeginWrite()
		require.NoError(t, err)
		require.NoError(t, tx.Put(ns, key(5), make([]byte, 7)))
		require.Equal(t, uint8(3), writerHeader(t, db, ns.rootPage).fragBytes)
		before := balances(db)
		require.NoError(t, tx.Put(ns, key(28), make([]byte, 13)))
		require.NoError(t, tx.Commit())
		assert.Equal(t, before, balances(db))
		hdr := pageHeaderOf(t, db, ns.rootPage)
		assert.True(t, hdr.isLeaf())
		assert.Equal(t, uint16(28), hdr.cellCount)
		require.NoError(t, db.IntegrityCheck())
	})
}

// balances counts the balances of a page with its siblings.
func balances(db *DB) int64 {
	return db.pager.balanceNonrootDispatchCount.Load() + db.pager.balanceQuickDispatchCount.Load()
}

// leftmostLeaf returns the first leaf of the tree at root.
func leftmostLeaf(t *testing.T, db *DB, root uint32) uint32 {
	t.Helper()
	tx, err := db.BeginWrite()
	require.NoError(t, err)
	defer func() { require.NoError(t, tx.Rollback()) }()
	for {
		pg, err := db.pager.getPage(root)
		require.NoError(t, err)
		h := pg.header
		if h.isInterior() {
			root = h.rightChild
			if h.cellCount > 0 {
				root = binary.BigEndian.Uint32(pg.data[pg.getCellOffset(0):])
			}
		}
		db.pager.releasePage(pg)
		if h.isLeaf() {
			return root
		}
	}
}

// writerHeader is the header of a page as the open write transaction sees it.
func writerHeader(t *testing.T, db *DB, pgno uint32) pageHeader {
	t.Helper()
	pg, err := db.pager.getPage(pgno)
	require.NoError(t, err)
	defer db.pager.releasePage(pg)
	return pg.header
}

// Five names of 76 bytes need 528 bytes on page 1 and 428 on its child, which
// then has fewer than dbHeaderSize bytes free: it cannot be copied back, and
// page 1 stays an interior page with no cells and one child.
func TestRootLeaf_Page1ChildDoesNotFitBack(t *testing.T) {
	// given
	db := tempDBWithPageSize(t, 512)
	names := longNames(6, 76)
	createNamespaces(t, db, names[:4]...)

	// when
	createNamespaces(t, db, names[4])

	// then
	hdr := pageHeaderOf(t, db, 1)
	require.True(t, hdr.isInterior(), "page 1 keeps its single child")
	assert.Equal(t, uint16(0), hdr.cellCount)
	child := pageHeaderOf(t, db, hdr.rightChild)
	assert.True(t, child.isLeaf())
	assert.Equal(t, uint16(5), child.cellCount)
	requireNamespaces(t, db, names[:5]...)
	require.NoError(t, db.IntegrityCheck())

	// and the tree keeps working under the zero-cell root
	createNamespaces(t, db, names[5])
	tx, err := db.BeginWrite()
	require.NoError(t, err)
	require.NoError(t, tx.DeleteNamespace(names[0]))
	require.NoError(t, tx.Commit())
	requireNamespaces(t, db, names[1:]...)
	require.NoError(t, db.IntegrityCheck())
}

// Page 1 takes over its last child when the child's cells fill page 1 to the
// last byte, and not when they need a byte more (btree.c:8942).
func TestRootLeaf_Page1ChildFitsExactly(t *testing.T) {
	for last, leaf := range map[int]bool{60: true, 61: false} { // a cell and its pointer take 8 bytes more
		t.Run(fmt.Sprint(last), func(t *testing.T) {
			db := tempDBWithPageSize(t, 512)
			names := append(longNames(8, 76), "z"+strings.Repeat("n", last-1))
			createNamespaces(t, db, names...)
			root := pageHeaderOf(t, db, 1)
			require.EqualValues(t, 1, root.cellCount)
			second := int(pageHeaderOf(t, db, root.rightChild).cellCount)
			first := len(names) - second

			// Leave one cell on the first leaf and four, with the last one, on the
			// second.
			tx, err := db.BeginWrite()
			require.NoError(t, err)
			for _, name := range append(names[first:first+second-4:first+second-4], names[:first-1]...) {
				require.NoError(t, tx.DeleteNamespace(name))
			}
			require.NoError(t, tx.Commit())

			root = pageHeaderOf(t, db, 1)
			require.Equal(t, leaf, root.isLeaf())
			if leaf {
				require.EqualValues(t, dbHeaderSize+8+2*5, root.cellContentOff)
			} else {
				require.Zero(t, root.cellCount)
			}
			require.NoError(t, db.IntegrityCheck())
		})
	}
}

// An update that grows a cell past its page, on a leaf that has siblings, is
// balanced with them rather than split in two.
func TestUpdateLeafCell_GrowOnNonRootLeafBalances(t *testing.T) {
	// given
	db := tempDB(t)
	createNamespaces(t, db, "t1")
	const n = 300
	putN(t, db, "t1", n, 100)
	ns, err := db.getNamespaceLocked("t1")
	require.NoError(t, err)
	rootHdr := pageHeaderOf(t, db, ns.rootPage)
	require.True(t, rootHdr.isInterior(), "the fixture needs more than one leaf")
	before := db.pager.balanceNonrootDispatchCount.Load()
	big := bytes.Repeat([]byte{'w'}, 900)

	// when: neighbouring keys grow until their leaf overflows
	grown := 0
	tx, err := db.BeginWrite()
	require.NoError(t, err)
	for i := 100; i < 120 && db.pager.balanceNonrootDispatchCount.Load() == before; i++ {
		require.NoError(t, tx.Put(ns, binary.BigEndian.AppendUint32(nil, uint32(i)), big))
		grown++
	}
	require.NoError(t, tx.Commit())

	// then
	require.Greater(t, db.pager.balanceNonrootDispatchCount.Load(), before, "no update overflowed its leaf")
	rtx, err := db.BeginRead()
	require.NoError(t, err)
	defer func() { _ = rtx.Rollback() }()
	for i := 1; i <= n; i++ {
		got, err := rtx.Get(ns, binary.BigEndian.AppendUint32(nil, uint32(i)))
		require.NoError(t, err, "key %d", i)
		want := make([]byte, 100)
		if i >= 100 && i < 100+grown {
			want = big
		}
		require.Equal(t, want, got, "key %d", i)
	}
	require.NoError(t, db.IntegrityCheck())
}

// An update to a shorter value leaves the bytes left over as fragments of the
// page, up to 60 of them; one more rebuilds the page.
func TestUpdateLeafCell_FragmentLimit(t *testing.T) {
	for _, tc := range []struct{ left, want int }{{20, 60}, {21, 0}} {
		t.Run(fmt.Sprintf("40+%d bytes", tc.left), func(t *testing.T) {
			// given
			db := tempDBWithPageSize(t, 512)
			createNamespaces(t, db, "t1")
			putN(t, db, "t1", 3, 90) // no overflow chain in either format
			ns, err := db.getNamespaceLocked("t1")
			require.NoError(t, err)
			tx, err := db.BeginWrite()
			require.NoError(t, err)
			defer func() { _ = tx.Rollback() }()
			require.NoError(t, tx.Put(ns, binary.BigEndian.AppendUint32(nil, 1), make([]byte, 90-40)))
			require.Equal(t, 40, int(writerHeader(t, db, ns.rootPage).fragBytes))
			// when
			require.NoError(t, tx.Put(ns, binary.BigEndian.AppendUint32(nil, 2), make([]byte, 90-tc.left)))
			// then
			require.Equal(t, tc.want, int(writerHeader(t, db, ns.rootPage).fragBytes))
			require.NoError(t, tx.Commit())
			require.NoError(t, db.IntegrityCheck())
		})
	}
}

// An insert that has to rebuild its leaf refuses a page whose fragment count is
// not that of its cells (defragmentPage, btree.c:1721). With a count that is too
// high the page would seem to have room for the cell, which would then be written
// over the cell pointers.
func TestLeafInsert_WrongFragmentCount(t *testing.T) {
	key := func(i int) []byte { return binary.BigEndian.AppendUint32(nil, uint32(i)) }
	for _, tc := range []struct {
		count, value int
		want         error
	}{
		{count: 20, value: 64}, // the right count
		{count: 19, value: 64, want: ErrCorrupt},
		{count: 60, value: 64, want: ErrCorrupt},
		{count: 60, value: 95, want: ErrCorrupt}, // more than the page has room for
	} {
		t.Run(fmt.Sprintf("%d/%d", tc.count, tc.value), func(t *testing.T) {
			// given: 11 cells of 38 bytes, one of them made 20 bytes shorter, and a
			// gap of 64 bytes
			db := tempDBWithPageSize(t, 512)
			createNamespaces(t, db, "t")
			putN(t, db, "t", 11, 32)
			ns, err := db.getNamespaceLocked("t")
			require.NoError(t, err)
			tx, err := db.BeginWrite()
			require.NoError(t, err)
			defer func() { _ = tx.Rollback() }()
			require.NoError(t, tx.Put(ns, key(2), make([]byte, 12)))
			pg, err := db.pager.getWritablePage(ns.rootPage)
			require.NoError(t, err)
			require.EqualValues(t, 20, pg.header.fragBytes)
			pg.header.fragBytes = uint8(tc.count)
			pg.header.serialize(pg.data)
			db.pager.releasePage(pg)

			// when
			err = tx.Put(ns, key(100), make([]byte, tc.value))

			// then
			require.ErrorIs(t, err, tc.want)
			requireNoPins(t, db.pager)
			n := 11
			if tc.want == nil {
				require.NoError(t, tx.Commit())
				n = 12
			} else {
				require.NoError(t, tx.Rollback())
			}
			require.NoError(t, db.IntegrityCheck())
			require.Equal(t, n, countKeys(t, db, "t"))
		})
	}
}

// Every rebuild of the root-leaf split and of a growing update is failed in
// turn. Each failure must leave a transaction that rolls back to the committed
// state with a sound file.
func TestRootLeafPaths_RebuildFailureRollsBack(t *testing.T) {
	errInjected := errors.New("injected rebuild failure")
	for _, tc := range []struct {
		name     string
		key      uint32 // 29 is new, 14 exists
		rebuilds int
	}{
		{name: "insert into a full root leaf", key: 29, rebuilds: 1}, // the new sibling, balance_quick
		{name: "update that grows a cell", key: 14, rebuilds: 3},     // the old leaf without the cell, then both siblings
	} {
		t.Run(tc.name, func(t *testing.T) {
			// given: a root leaf of 28 cells that a 200-byte value overflows
			db := tempDBWithPageSize(t, 512)
			createNamespaces(t, db, "t1")
			putN(t, db, "t1", 28, 10)
			ns, err := db.getNamespaceLocked("t1")
			require.NoError(t, err)
			key := binary.BigEndian.AppendUint32(nil, tc.key)
			value := bytes.Repeat([]byte{'w'}, 200)

			failures := 0
			for nth := 1; ; nth++ {
				// when: the nth rebuild of this pager's pages fails
				calls := 0
				setRebuildPageFaultHook(func(pg *page) error {
					if pg.cache != db.pager.writerCache {
						return nil
					}
					calls++
					if calls == nth {
						return errInjected
					}
					return nil
				})
				tx, err := db.BeginWrite()
				require.NoError(t, err)
				err = tx.Put(ns, key, value)
				setRebuildPageFaultHook(nil)
				if err == nil {
					require.NoError(t, tx.Commit())
					break
				}

				// then
				require.ErrorIs(t, err, errInjected, "rebuild %d", nth)
				require.NoError(t, tx.Rollback())
				failures++
				require.NoError(t, db.IntegrityCheck(), "after failing rebuild %d", nth)
				require.Equal(t, 28, countKeys(t, db, "t1"), "after failing rebuild %d", nth)
				hdr := pageHeaderOf(t, db, ns.rootPage)
				require.True(t, hdr.isLeaf(), "after failing rebuild %d", nth)
			}
			require.Equal(t, tc.rebuilds, failures)
			require.NoError(t, db.IntegrityCheck())
			rtx, err := db.BeginRead()
			require.NoError(t, err)
			defer func() { _ = rtx.Rollback() }()
			got, err := rtx.Get(ns, key)
			require.NoError(t, err)
			assert.Equal(t, value, got)
		})
	}
}

// A write descends through interior pages like a read and must refuse a
// corrupt child pointer rather than follow it.
func TestPut_RefusesCorruptChildPointer(t *testing.T) {
	for _, tc := range []struct {
		name  string
		child func(db *DB) uint32
	}{
		{name: "zero", child: func(*DB) uint32 { return 0 }},
		{name: "past the end of the file", child: func(db *DB) uint32 { return db.pager.dbSize.Load() + 100 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// given
			db := tempDBWithPageSize(t, 512)
			createNamespaces(t, db, "t1")
			putN(t, db, "t1", 200, 10)
			ns, err := db.getNamespaceLocked("t1")
			require.NoError(t, err)
			tx, err := db.BeginWrite()
			require.NoError(t, err)
			defer func() { _ = tx.Rollback() }()
			root, err := db.pager.getWritablePage(ns.rootPage)
			require.NoError(t, err)
			require.True(t, root.header.isInterior())
			off := int(root.getCellOffset(0))
			binary.BigEndian.PutUint32(root.data[off:], tc.child(db))
			db.pager.releasePage(root)

			// when: the smallest key descends through the first cell
			err = tx.Put(ns, binary.BigEndian.AppendUint32(nil, 0), []byte("v"))

			// then
			require.ErrorIs(t, err, ErrCorrupt)
		})
	}
}

// When a gathered sibling cannot be read, every sibling's pin is released,
// not only those up to the one that failed.
func TestBalanceNonroot_PoolFailureReleasesAllSiblings(t *testing.T) {
	// given: a root with three leaves; the first one's first cell is malformed
	db := tempDBWithPageSize(t, 512)
	createNamespaces(t, db, "t1")
	putN(t, db, "t1", 60, 10)
	ns, err := db.getNamespaceLocked("t1")
	require.NoError(t, err)
	tx, err := db.BeginWrite()
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	p := db.pager
	root, err := p.getWritablePage(ns.rootPage)
	require.NoError(t, err)
	require.True(t, root.header.isInterior())
	require.GreaterOrEqual(t, int(root.header.cellCount), 2)
	var children []uint32
	for i := 0; i < 2; i++ {
		off := int(root.getCellOffset(i))
		children = append(children, binary.BigEndian.Uint32(root.data[off:]))
	}
	if root.header.cellCount == 2 {
		children = append(children, root.header.rightChild)
	} else {
		off := int(root.getCellOffset(2))
		children = append(children, binary.BigEndian.Uint32(root.data[off:]))
	}
	first, err := p.getWritablePage(children[0])
	require.NoError(t, err)
	// a key length varint that never ends
	off := int(first.getCellOffset(0))
	for i := 0; i < 9; i++ {
		first.data[off+i] = 0xff
	}
	p.releasePage(first)
	p.releasePage(root)
	middle, err := p.getPage(children[1])
	require.NoError(t, err)
	var keys [][]byte
	for i := range int(middle.header.cellCount) {
		cell, _, err := parseLeafCellWithSize(middle.data, int(middle.getCellOffset(i)), p.leafLimits())
		require.NoError(t, err)
		keys = append(keys, bytes.Clone(cell.key))
	}
	p.releasePage(middle)

	// when: deletes leave the middle leaf under a third full
	for _, k := range keys {
		if err = tx.Delete(ns, k); err != nil {
			break
		}
	}

	// then
	require.ErrorIs(t, err, ErrCorrupt)
	for _, pgno := range children {
		requireUnpinned(t, p, pgno)
	}
}

// A catalog cell too large for page 1 leaves it a zero-cell root over one
// leaf. Deleting that entry empties the leaf in one step, with no balance in
// between to collapse it: the root must become an empty leaf again.
func TestRootLeaf_Page1DeleteLastLargeEntry(t *testing.T) {
	skipInLegacyFormatSuite(t)
	// given
	db := tempDBWithPageSize(t, 512)
	name := strings.Repeat("n", 473)
	createNamespaces(t, db, name)
	hdr := pageHeaderOf(t, db, 1)
	require.True(t, hdr.isInterior(), "the fixture needs the entry on a child of page 1")
	require.Equal(t, uint16(0), hdr.cellCount)

	// when
	tx, err := db.BeginWrite()
	require.NoError(t, err)
	require.NoError(t, tx.DeleteNamespace(name))
	require.NoError(t, tx.Commit())

	// then
	hdr = pageHeaderOf(t, db, 1)
	assert.True(t, hdr.isLeaf())
	assert.Equal(t, uint16(0), hdr.cellCount)
	require.NoError(t, db.IntegrityCheck())
	createNamespaces(t, db, "again")
	requireNamespaces(t, db, "again")
	require.NoError(t, db.IntegrityCheck())
}
