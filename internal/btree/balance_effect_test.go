package btree

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/rand"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestPage_NFree: the gap and the fragments, after btreeComputeFreeSpace's
// tests (btree.c:2162).
func TestPage_NFree(t *testing.T) {
	const u = 512
	for _, tc := range []struct {
		name  string
		pgno  uint32
		h     pageHeader
		free  int
		wrong bool
	}{
		{"leaf", 2, pageHeader{pageType: pageTypeLeafIdx, cellCount: 10, cellContentOff: 300}, 300 - 8 - 20, false},
		{"interior", 2, pageHeader{pageType: pageTypeIntIdx, cellCount: 10, cellContentOff: 300}, 300 - 12 - 20, false},
		{"page 1", 1, pageHeader{pageType: pageTypeLeafIdx, cellCount: 10, cellContentOff: 300}, 300 - 100 - 8 - 20, false},
		{"fragments", 2, pageHeader{pageType: pageTypeLeafIdx, cellCount: 10, cellContentOff: 300, fragBytes: 60}, 300 + 60 - 8 - 20, false},
		{"empty", 2, pageHeader{pageType: pageTypeLeafIdx, cellContentOff: u}, u - 8, false},
		{"full", 2, pageHeader{pageType: pageTypeLeafIdx, cellCount: 10, cellContentOff: 28}, 0, false},
		{"content in the pointers", 2, pageHeader{pageType: pageTypeLeafIdx, cellCount: 10, cellContentOff: 27}, 0, true},
		{"more than the page", 2, pageHeader{pageType: pageTypeLeafIdx, cellContentOff: 500, fragBytes: 13}, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			free, err := (&page{pgno: tc.pgno, header: tc.h, data: make([]byte, u)}).nFree(u)
			if tc.wrong {
				require.ErrorIs(t, err, ErrCorrupt)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.free, free)
		})
	}
}

// interiorStat adds up the interior pages of a tree as treeShape lists them.
// low counts those under one third full, without the root.
func interiorStat(shape []string, u int) (n, low int, fill float64) {
	for i, l := range shape {
		var pgno, depth, cells, free int
		var kind string
		if _, err := fmt.Sscanf(l, "p%d %d %s %d %d", &pgno, &depth, &kind, &cells, &free); err != nil {
			panic(err)
		}
		if kind != "internal" || i == 0 {
			continue
		}
		n++
		fill += float64(u-free) / float64(u)
		if free*3 > u*2 {
			low++
		}
	}
	return n, low, fill / float64(max(n, 1))
}

// TestBalance_InteriorFill: an index filled in descending order, or in runs of
// ascending keys of which each comes before the last one, gets interior pages
// that are not left under one third full.
func TestBalance_InteriorFill(t *testing.T) {
	const n = 20000
	for _, run := range []int{1, 40} {
		t.Run(fmt.Sprintf("runs of %d", run), func(t *testing.T) {
			db := openModelDB(t, Options{PageSize: 4096})
			createNamespaces(t, db, "t")
			ns, err := db.getNamespaceLocked("t")
			require.NoError(t, err)
			tx, err := db.BeginWrite()
			require.NoError(t, err)
			defer func() { _ = tx.Rollback() }()
			for i := range n {
				k := binary.BigEndian.AppendUint32(nil, uint32(n-(i/run+1)*run+i%run))
				require.NoError(t, tx.Put(ns, append(k, make([]byte, 196+i%30)...), nil))
			}
			bt := writerBtree(tx, ns)
			count, low, fill := interiorStat(treeShape(t, bt, ns.rootPage, 1, nil), 4096)
			t.Logf("%d interior pages, %d under a third, fill %.3f, depth %d", count, low, fill, treeDepth(t, bt))
			require.Greater(t, count, 20)
			require.Zero(t, low)
			require.Greater(t, fill, 0.44)
			require.LessOrEqual(t, treeDepth(t, bt), 5)
		})
	}
}

// TestBalance_InsertRepairsUnderfullParent: interior pages with one cell each,
// as older releases left them. An insert that splits a leaf goes on to the
// parent, which is under one third full, and the tree loses a level.
func TestBalance_InsertRepairsUnderfullParent(t *testing.T) {
	db := tempDBWithPageSize(t, 512)
	createNamespaces(t, db, "t")
	ns, err := db.getNamespaceLocked("t")
	require.NoError(t, err)
	tx, err := db.BeginWrite()
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	bt := writerBtree(tx, ns)
	newPage := func(fill func(pg *page) error) uint32 {
		pg, err := db.pager.allocatePage()
		require.NoError(t, err)
		defer db.pager.releasePage(pg)
		require.NoError(t, fill(pg))
		return pg.pgno
	}
	key := func(i int) []byte { return []byte{byte(i)} }
	leaf := func(i int) uint32 { // five entries, and no room for a sixth in either format
		return newPage(func(pg *page) error {
			cells := make([]cellData, 5)
			for j := range cells {
				cells[j] = cellData{key: append(key(i), byte(j)), value: make([]byte, 90)}
			}
			return bt.rebuildLeafPage(pg, cells)
		})
	}
	interior := func(i int) uint32 { // leaves i and i+10
		cells := []cellData{{leftChild: leaf(i), key: key(i + 10)}}
		right := leaf(i + 10)
		return newPage(func(pg *page) error { return bt.rebuildInteriorPage(pg, cells, right) })
	}
	cells := []cellData{{leftChild: interior(10), key: key(30)}, {leftChild: interior(30), key: key(50)}}
	right := interior(50)
	root, err := db.pager.getWritablePage(ns.rootPage)
	require.NoError(t, err)
	require.NoError(t, bt.rebuildInteriorPage(root, cells, right))
	db.pager.releasePage(root)
	require.NoError(t, tx.Commit())
	require.NoError(t, db.IntegrityCheck())
	tx, err = db.BeginWrite()
	require.NoError(t, err)
	bt = writerBtree(tx, ns)
	require.Equal(t, 3, treeDepth(t, bt))

	require.NoError(t, tx.Put(ns, key(31), make([]byte, 90)))
	require.Equal(t, 2, treeDepth(t, bt))
	requireNoPins(t, db.pager)
	require.NoError(t, tx.Commit())
	require.NoError(t, db.IntegrityCheck())
}

// chainHeads lists the first chain page of every divider that has a chain.
func chainHeads(t *testing.T, bt *btree, pgno uint32, heads map[uint32]bool) (interior int) {
	pg, err := bt.getPage(pgno)
	require.NoError(t, err)
	defer bt.pager.releasePage(pg)
	if pg.header.isLeaf() {
		return 0
	}
	for i := range int(pg.header.cellCount) + 1 {
		child, err := pg.childAt(i, len(pg.data))
		require.NoError(t, err)
		interior += chainHeads(t, bt, child, heads)
	}
	for i := range int(pg.header.cellCount) {
		c, _, err := parseInteriorCell(pg.data, int(pg.getCellOffset(i)), bt.usablePageSize())
		require.NoError(t, err)
		if c.overflowPg != 0 {
			heads[c.overflowPg] = true
		}
	}
	return interior + 1
}

// TestBalance_InteriorCellsKeepChains: a balance of interior pages moves their
// cells with the chains they have. A Put balances leaves once, so it frees at
// most the two dividers between three of them and writes at most four.
func TestBalance_InteriorCellsKeepChains(t *testing.T) {
	db := tempDBWithPageSize(t, 512)
	createNamespaces(t, db, "t")
	ns, err := db.getNamespaceLocked("t")
	require.NoError(t, err)
	tx, err := db.BeginWrite()
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	bt := writerBtree(tx, ns)
	r := rand.New(rand.NewSource(1))
	heads, interior, splits := map[uint32]bool{}, 0, 0
	for i := range 400 {
		k := binary.BigEndian.AppendUint32(nil, r.Uint32())
		require.NoError(t, tx.Put(ns, append(k, make([]byte, 600)...), nil))
		now := map[uint32]bool{}
		n := chainHeads(t, bt, ns.rootPage, now)
		if n > interior && interior > 0 {
			splits++
		}
		kept := 0
		for h := range heads {
			if now[h] {
				kept++
			}
		}
		require.GreaterOrEqual(t, kept, len(heads)-2, "put %d", i)
		require.LessOrEqual(t, len(now)-kept, nbMaxOut-1, "put %d", i)
		heads, interior = now, n
	}
	require.Greater(t, splits, 20)
}

// dirtyPages lists the pages the transaction has changed so far, without page 1.
func dirtyPages(p *pager) (out []uint32) {
	for pgno := uint32(2); pgno <= p.dbSize.Load(); pgno++ {
		if pg := p.writerCache.hashFind(pgno); pg != nil && pg.dirty {
			out = append(out, pgno)
		}
	}
	return out
}

// TestBalance_UnchangedPagesStayClean: an append that gets a page of its own
// leaves the last leaf as it is (balance_quick), and a delete of a key that is
// not there writes nothing.
func TestBalance_UnchangedPagesStayClean(t *testing.T) {
	s := newSmallTree(t)
	require.ErrorIs(t, s.tx.Delete(s.ns, smallTreeKey(5)), ErrKeyNotFound)
	require.Empty(t, dirtyPages(s.db.pager))
	quick := 0
	for i := range 40 {
		parent, _ := s.child(t, s.ns.rootPage, -1)
		leaf, _ := s.child(t, parent, -1)
		was := s.db.pager.balanceQuickDispatchCount.Load()
		require.NoError(t, s.tx.Put(s.ns, smallTreeKey((s.n+i)*10), make([]byte, 60)))
		if s.db.pager.balanceQuickDispatchCount.Load() > was {
			quick++
			require.NotContains(t, dirtyPages(s.db.pager), leaf)
			require.Contains(t, dirtyPages(s.db.pager), parent)
		}
		require.NoError(t, s.tx.Commit())
		var err error
		s.tx, err = s.db.BeginWrite()
		require.NoError(t, err)
	}
	require.Greater(t, quick, 3)
}

// TestBalance_FourOverflowDividers: one Put makes a balance of three leaves
// write five and hand the parent four dividers of the largest size, none of
// which fits. That is the most apOvfl[] holds.
//
//	L | s1 a b | s2 c     put new between a and b     L | a | new | b | c
//
// s1 and s2 are short keys, deleted before, so the two dividers the balance
// drops are short. The leaves around them have long dividers that fill the
// parent.
func TestBalance_FourOverflowDividers(t *testing.T) {
	skipInLegacyFormatSuite(t) // its leaf cells are not large enough
	for _, ps := range []uint32{512, 1024, 4096, 65536} {
		t.Run(fmt.Sprint(ps), func(t *testing.T) {
			db := tempDBWithPageSize(t, ps)
			createNamespaces(t, db, "t")
			ns, err := db.getNamespaceLocked("t")
			require.NoError(t, err)
			u := db.pager.usableSize()
			lim := db.pager.leafLimits()
			long := func(id uint32) []byte { // local part maxLocal, one chain page
				return append(binary.BigEndian.AppendUint32(nil, id), bytes.Repeat([]byte{'k'}, maxLocalPayload(u)+u-9)...)
			}
			short := func(id uint32) []byte { return binary.BigEndian.AppendUint32(nil, id) }
			tx, err := db.BeginWrite()
			require.NoError(t, err)
			defer func() { _ = tx.Rollback() }()
			put := func(k []byte, cell int) { // a leaf cell of cell bytes or a little less
				for n := 0; ; n++ {
					if s := leafCellSizeWithOverflow(k, make([]byte, n), lim); s <= cell && s > cell-8 {
						require.NoError(t, tx.Put(ns, k, make([]byte, n)))
						return
					}
					require.Less(t, n, 3*u)
				}
			}
			page := u - 28          // about the largest leaf cell
			put(long(50), page-120) // L
			put(short(60), 100)
			put(long(110), page/2-60) // a
			put(long(130), page/2-60) // b
			put(short(140), 40)
			put(long(210), page) // c
			fill := (u - 12 - 2*(4+1+4+1+2)) / (maxInteriorCell(u) - 4)
			for i := range fill {
				put(long(uint32(300+10*i)), page)
			}
			require.NoError(t, tx.Delete(ns, short(60)))
			require.NoError(t, tx.Delete(ns, short(140)))
			db.pager.maxBalanceNUp.Store(0)
			put(long(120), page)
			require.EqualValues(t, 4, db.pager.maxBalanceNUp.Load())
			requireNoPins(t, db.pager)
			require.NoError(t, tx.Commit())
			require.NoError(t, db.IntegrityCheck())
		})
	}
}
