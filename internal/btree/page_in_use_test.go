package btree

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestAllocate_PageInUse: a page that a balance is about to allocate or to
// free is one that it holds, because the freelist or a divider's chain names
// it. The Put ends with ErrCorrupt before the page is allocated or freed, and
// all entries are there after a rollback. SQLite tests the reference count
// (btreeGetUnusedPage, btree.c:2457; clearCellOverflow, btree.c:7005).
func TestAllocate_PageInUse(t *testing.T) {
	const n = 160
	for _, tc := range []struct {
		damage string // what names the page
		page   string // the page named
		last   bool   // append to the last leaf, else insert into one inside
	}{
		{"free leaves", "parent", false},
		{"free leaves", "left", false},
		{"free leaves", "leaf", false},
		{"free leaves", "right", false},
		{"free leaves", "parent", true},
		{"free leaves", "leaf", true},
		{"free leaves", "trunk", false},
		{"trunk", "parent", false},
		{"trunk", "leaf", false},
		{"chain", "left", false},
		{"chain", "right", false},
		{"chain", "parent", false},
		{"chain's second page", "left", false},
		{"end of file", "", false},
	} {
		name := tc.damage + "/" + tc.page
		if tc.last {
			name += "/append"
		}
		t.Run(name, func(t *testing.T) {
			keyLen := 300 // a divider's chain has one page
			if tc.damage == "chain's second page" {
				keyLen = 800
			}
			key := func(i int) []byte {
				return append(binary.BigEndian.AppendUint16(nil, uint16(i)), bytes.Repeat([]byte{'k'}, keyLen)...)
			}
			if tc.damage == "free leaves" && (tc.page == "left" || tc.page == "right") {
				// The new cell has a chain there, which is written while
				// nobody holds the siblings, in SQLite too.
				skipInLegacyFormatSuite(t)
			}
			db := tempDBWithPageSize(t, 512)
			p := db.pager
			createNamespaces(t, db, "t", "u")
			ns, err := db.getNamespaceLocked("t")
			require.NoError(t, err)
			other, err := db.getNamespaceLocked("u")
			require.NoError(t, err)
			tx, err := db.BeginWrite()
			require.NoError(t, err)
			defer func() { _ = tx.Rollback() }()
			for i := range n {
				require.NoError(t, tx.Put(ns, key(i*10), make([]byte, 60)))
				require.NoError(t, tx.Put(other, key(i*10), make([]byte, 60)))
			}
			if tc.damage == "free leaves" || tc.damage == "trunk" {
				require.NoError(t, tx.DeleteNamespace("u"))
				require.NotZero(t, p.header.FirstFreelistPg)
			}

			// The first key to put: after all others, or one whose leaf has a
			// sibling on either side.
			at := n * 10
			bt := writerBtree(tx, ns)
			leaf, path, err := bt.descendPath(key(at), nil)
			require.NoError(t, err)
			for i := n / 2; !tc.last && (path[len(path)-1].idx == 0 || path[len(path)-1].idx == int(path[len(path)-1].pg.header.cellCount)); i++ {
				at = i*10 + 1
				bt.releasePath(leaf, path)
				leaf, path, err = bt.descendPath(key(at), nil)
				require.NoError(t, err)
			}
			parent, slot := path[len(path)-1].pg, path[len(path)-1].idx
			require.Greater(t, len(path), 1)
			require.Positive(t, slot)
			pages := map[string]uint32{"parent": parent.pgno, "leaf": leaf.pgno, "trunk": p.header.FirstFreelistPg}
			pages["left"], err = parent.childAt(slot-1, len(parent.data))
			require.NoError(t, err)
			if !tc.last {
				pages["right"], err = parent.childAt(slot+1, len(parent.data))
				require.NoError(t, err)
			}
			sp, err := tx.Savepoint()
			require.NoError(t, err)
			require.NoError(t, p.makeWritable(parent))
			div, err := parent.cellAt(slot-1, bt.leafLimits())
			require.NoError(t, err)
			chain := parent.data[div.off+div.size-4:][:4]
			var held *page
			switch tc.damage {
			case "free leaves":
				trunk, err := p.getWritablePage(p.header.FirstFreelistPg)
				require.NoError(t, err)
				leaves := int(binary.BigEndian.Uint32(trunk.data[4:]))
				require.Positive(t, leaves)
				for i := range leaves {
					binary.BigEndian.PutUint32(trunk.data[8+4*i:], pages[tc.page])
				}
				p.releasePage(trunk)
			case "trunk":
				p.header.FirstFreelistPg = pages[tc.page]
			case "chain":
				require.NotZero(t, binary.BigEndian.Uint32(chain))
				binary.BigEndian.PutUint32(chain, pages[tc.page])
			case "chain's second page":
				pg, err := p.getWritablePage(binary.BigEndian.Uint32(chain))
				require.NoError(t, err)
				binary.BigEndian.PutUint32(pg.data, pages[tc.page])
				p.releasePage(pg)
			case "end of file":
				require.Zero(t, p.header.FirstFreelistPg)
				held, err = p.getPageNoContent(p.dbSize.Load() + 1)
				require.NoError(t, err)
			}
			bt.releasePath(leaf, path)

			var was []byte
			if tc.damage == "free leaves" || tc.damage == "trunk" {
				pg, err := p.getPage(pages[tc.page])
				require.NoError(t, err)
				was = bytes.Clone(pg.data)
				p.releasePage(pg)
			}
			size := p.dbSize.Load()
			for i := 0; i < 8 && err == nil; i++ {
				err = tx.Put(ns, key(at+i), make([]byte, 60))
			}
			require.ErrorIs(t, err, ErrCorrupt)
			switch tc.damage {
			case "end of file":
				p.releasePage(held)
				require.Equal(t, size, p.dbSize.Load())
			case "chain":
				require.Zero(t, p.header.TotalFreelistPgs)
			case "chain's second page":
				require.EqualValues(t, 1, p.header.TotalFreelistPgs)
			default: // nothing has been written yet
				pg, err := p.getPage(pages[tc.page])
				require.NoError(t, err)
				require.True(t, bytes.Equal(was, pg.data))
				p.releasePage(pg)
			}
			requireNoPins(t, p)
			require.NoError(t, tx.RollbackToSavepoint(sp))
			for i := range n {
				v, err := tx.Get(ns, key(i*10))
				require.NoError(t, err)
				require.Len(t, v, 60)
			}
		})
	}
}

// TestFreelist_Damage: a trunk that names itself or page 1, a count of free
// pages that does not fit the trunk, and a chain whose page names itself end
// with ErrCorrupt before a page is allocated or freed.
func TestFreelist_Damage(t *testing.T) {
	put := func(t *testing.T, p *pager, pgno uint32, off int, v uint32) {
		pg, err := p.getWritablePage(pgno)
		require.NoError(t, err)
		binary.BigEndian.PutUint32(pg.data[off:], v)
		p.releasePage(pg)
	}
	alloc := func(p *pager, _ uint32) error { _, err := p.allocatePage(); return err }
	free := func(p *pager, chain uint32) error {
		return p.freeOverflowChain(cellData{overflowPg: chain, spilled: 600}) // two pages
	}
	for _, tc := range []struct {
		name   string
		damage func(t *testing.T, p *pager, trunk, chain uint32)
		do     func(p *pager, chain uint32) error
	}{
		{"next trunk is the trunk", func(t *testing.T, p *pager, trunk, _ uint32) { put(t, p, trunk, 0, trunk) }, alloc},
		{"next trunk is page 1", func(t *testing.T, p *pager, trunk, _ uint32) { put(t, p, trunk, 0, 1) }, alloc},
		{"trunk is page 1", func(_ *testing.T, p *pager, _, _ uint32) { p.header.FirstFreelistPg = 1 }, alloc},
		{"count is zero", func(_ *testing.T, p *pager, _, _ uint32) { p.header.TotalFreelistPgs = 0 }, alloc},
		{"count without a trunk", func(_ *testing.T, p *pager, _, _ uint32) { p.header.FirstFreelistPg = 0 }, alloc},
		{"count is one beside a next trunk", func(t *testing.T, p *pager, trunk, chain uint32) { put(t, p, trunk, 0, chain) }, alloc},
		{"count is two, the last trunk is empty", func(_ *testing.T, p *pager, _, _ uint32) { p.header.TotalFreelistPgs = 2 }, alloc},
		{"count is the number of leaves", func(t *testing.T, p *pager, trunk, chain uint32) {
			put(t, p, trunk, 4, 1)
			put(t, p, trunk, 8, chain)
		}, alloc},
		{"free beside a count of zero", func(_ *testing.T, p *pager, _, _ uint32) { p.header.TotalFreelistPgs = 0 }, (*pager).freePage},
		{"free beside a count without a trunk", func(_ *testing.T, p *pager, _, _ uint32) { p.header.FirstFreelistPg = 0 }, (*pager).freePage},
		{"free the trunk", func(_ *testing.T, p *pager, _, chain uint32) { p.header.FirstFreelistPg = chain }, (*pager).freePage},
		{"free beside a trunk on page 1", func(_ *testing.T, p *pager, _, _ uint32) { p.header.FirstFreelistPg = 1 }, (*pager).freePage},
		{"free beside a count of all pages but the first", func(_ *testing.T, p *pager, _, _ uint32) { p.header.TotalFreelistPgs = p.dbSize.Load() - 1 }, (*pager).freePage},
		{"chain names itself", func(t *testing.T, p *pager, _, chain uint32) { put(t, p, chain, 0, chain) }, free},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// given
			db := tempDBWithPageSize(t, 512)
			p := db.pager
			tx, err := db.BeginWrite()
			require.NoError(t, err)
			defer func() { _ = tx.Rollback() }()
			var pgnos [2]uint32
			for i := range pgnos {
				pg, err := p.allocatePage()
				require.NoError(t, err)
				pgnos[i] = pg.pgno
				p.releasePage(pg)
			}
			trunk, chain := pgnos[0], pgnos[1]
			require.NoError(t, p.freePage(trunk))
			require.Equal(t, trunk, p.header.FirstFreelistPg)
			tc.damage(t, p, trunk, chain)
			first, total := p.header.FirstFreelistPg, p.header.TotalFreelistPgs
			before := bytes.Clone(p.writerCache.hashFind(trunk).data)

			// when
			err = tc.do(p, chain)

			// then
			require.ErrorIs(t, err, ErrCorrupt)
			require.Equal(t, before, p.writerCache.hashFind(trunk).data)
			require.Equal(t, first, p.header.FirstFreelistPg)
			require.Equal(t, total, p.header.TotalFreelistPgs)
			requireNoPins(t, p)
		})
	}
}

// TestFreePage_TrunkInUse: the header names a page of a tree as the trunk, and the
// drop of that tree has it pinned. On a page of 64 KiB without cells the bytes of a
// leaf count are zero: the free of the child would be written into it.
func TestFreePage_TrunkInUse(t *testing.T) {
	// given
	db := tempDBWithPageSize(t, 65536)
	createNamespaces(t, db, "t")
	ns, err := db.getNamespaceLocked("t")
	require.NoError(t, err)
	tx, err := db.BeginWrite()
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	p := db.pager
	child, err := p.allocatePage()
	require.NoError(t, err)
	bt := writerBtree(tx, ns)
	bt.zeroPage(child, pageTypeLeafIdx)
	root, err := p.getWritablePage(ns.rootPage)
	require.NoError(t, err)
	bt.zeroPage(root, pageTypeIntIdx)
	root.setChild(0, child.pgno)
	p.releasePage(child)
	p.releasePage(root)
	p.header.FirstFreelistPg, p.header.TotalFreelistPgs = root.pgno, 1
	before := bytes.Clone(root.data)

	// when
	err = db.freeTreePages(root.pgno)

	// then
	require.ErrorIs(t, err, ErrCorrupt)
	require.True(t, bytes.Equal(before, root.data), "the free is written into the page of the tree")
	require.EqualValues(t, 1, p.header.TotalFreelistPgs)
	requireNoPins(t, p)
}

// TestUpdate_CellOutsideTheContentArea: an update writes a cell in its place
// only where the page keeps its cells (btree.c:9622-9627).
func TestUpdate_CellOutsideTheContentArea(t *testing.T) {
	db := tempDBWithPageSize(t, 512)
	createNamespaces(t, db, "t")
	ns, err := db.getNamespaceLocked("t")
	require.NoError(t, err)
	tx, err := db.BeginWrite()
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	require.NoError(t, tx.Put(ns, []byte("a"), []byte("one")))
	require.NoError(t, tx.Put(ns, []byte("b"), []byte("two")))
	pg, err := db.pager.getWritablePage(ns.rootPage)
	require.NoError(t, err)
	defer db.pager.releasePage(pg)
	off := int(pg.getCellOffset(0)) // the cell of "a", copied into the gap
	gap := pg.cellPointerOffset() + 2*int(pg.header.cellCount)
	copy(pg.data[gap:], pg.data[off:off+6])
	binary.BigEndian.PutUint16(pg.data[pg.cellPointerOffset():], uint16(gap))
	v, err := tx.Get(ns, []byte("a"))
	require.NoError(t, err)
	require.Equal(t, "one", string(v))
	before := bytes.Clone(pg.data)

	require.ErrorIs(t, tx.Put(ns, []byte("a"), []byte("new")), ErrCorrupt)
	require.Equal(t, before, pg.data)
}

// A child pointer in the reserved bytes of a page is none.
func TestChildAt_ReservedBytes(t *testing.T) {
	const usable = 512 - 32
	pg := &page{pgno: 2, data: make([]byte, 512)}
	pg.header = pageHeader{pageType: pageTypeIntIdx, cellCount: 1, rightChild: 7}
	at := func(off int) (uint32, error) {
		binary.BigEndian.PutUint16(pg.data[pg.cellPointerOffset():], uint16(off))
		binary.BigEndian.PutUint32(pg.data[off:], 5)
		return pg.childAt(0, usable)
	}
	child, err := at(usable - 4)
	require.NoError(t, err)
	require.Equal(t, uint32(5), child)
	_, err = at(usable - 3)
	require.ErrorIs(t, err, ErrCorrupt)
	child, err = pg.childAt(1, usable)
	require.NoError(t, err)
	require.Equal(t, uint32(7), child)
}
