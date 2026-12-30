package btree

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

// smallTree is a tree of three levels on pages of 512 bytes, open for writing.
type smallTree struct {
	db *DB
	tx *WriteTx
	ns *Namespace
	bt *btree
	n  int // keys 0, 10, ... 10*(n-1)
}

func smallTreeKey(i int) []byte {
	return append(binary.BigEndian.AppendUint16(nil, uint16(i)), bytes.Repeat([]byte{'k'}, 30)...)
}

func newSmallTree(t *testing.T) *smallTree {
	s := &smallTree{db: tempDBWithPageSize(t, 512), n: 150}
	createNamespaces(t, s.db, "a", "t", "u")
	var err error
	s.ns, err = s.db.getNamespaceLocked("t")
	require.NoError(t, err)
	s.tx, err = s.db.BeginWrite()
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.tx.Rollback() })
	for i := range s.n {
		require.NoError(t, s.tx.Put(s.ns, smallTreeKey(i*10), make([]byte, 60)))
	}
	require.NoError(t, s.tx.Commit())
	s.tx, err = s.db.BeginWrite()
	require.NoError(t, err)
	s.bt = writerBtree(s.tx, s.ns)
	require.Equal(t, 3, treeDepth(t, s.bt))
	return s
}

func (s *smallTree) child(t *testing.T, pgno uint32, i int) (child uint32, n int) {
	pg, err := s.db.pager.getPage(pgno)
	require.NoError(t, err)
	defer s.db.pager.releasePage(pg)
	n = int(pg.header.cellCount)
	if i < 0 {
		i = n
	}
	child, err = pg.childAt(i, len(pg.data))
	require.NoError(t, err)
	return child, n
}

func (s *smallTree) setChild(t *testing.T, pgno uint32, i int, child uint32) {
	pg, err := s.db.pager.getWritablePage(pgno)
	require.NoError(t, err)
	pg.setChild(i, child)
	s.db.pager.releasePage(pg)
}

// image is a copy of a page as the writer has it.
func (s *smallTree) image(t *testing.T, pgno uint32) []byte {
	pg, err := s.db.pager.getPage(pgno)
	require.NoError(t, err)
	defer s.db.pager.releasePage(pg)
	return bytes.Clone(pg.data)
}

// firstKey is the number of the first key on a leaf.
func (s *smallTree) firstKey(t *testing.T, pgno uint32) int {
	pg, err := s.db.pager.getPage(pgno)
	require.NoError(t, err)
	defer s.db.pager.releasePage(pg)
	k, err := leafKeyAt(pg, 0, s.db.pager.leafLimits())
	require.NoError(t, err)
	return int(binary.BigEndian.Uint16(k))
}

// TestBalance_RefusesChildPointer: a child slot beside the leaf to balance
// names a page that cannot be there. The balance reads it and ends with
// ErrCorrupt before it changes a page; SQLite counts the references on the
// page (btree.c:8658, 9155).
func TestBalance_RefusesChildPointer(t *testing.T) {
	for _, bad := range []string{"0", "page 1", "past the end", "parent", "root", "the leaf itself", "the other sibling", "an interior page"} {
		for _, op := range []string{"insert", "delete"} {
			t.Run(bad+"/"+op, func(t *testing.T) {
				s := newSmallTree(t)
				parent, _ := s.child(t, s.ns.rootPage, 1)
				leaf, _ := s.child(t, parent, 1)
				other, _ := s.child(t, parent, 2)
				uncle, _ := s.child(t, s.ns.rootPage, 0)
				first := s.firstKey(t, leaf)
				s.setChild(t, parent, 0, map[string]uint32{
					"0": 0, "page 1": 1, "past the end": s.db.pager.dbSize.Load() + 1, "parent": parent, "root": s.ns.rootPage,
					"the leaf itself": leaf, "the other sibling": other, "an interior page": uncle,
				}[bad])
				pages := s.db.pager.dbSize.Load()
				names, above := s.image(t, 1), s.image(t, parent)
				var err error
				for i := 0; i < 9 && err == nil; i++ {
					if op == "insert" {
						err = s.tx.Put(s.ns, smallTreeKey(first+i+1), make([]byte, 60))
					} else {
						err = s.tx.Delete(s.ns, smallTreeKey(first+10*i))
					}
				}
				require.ErrorIs(t, err, ErrCorrupt)
				require.Equal(t, pages, s.db.pager.dbSize.Load())
				require.True(t, bytes.Equal(names, s.image(t, 1)), "page 1 has changed")
				require.True(t, bytes.Equal(above, s.image(t, parent)), "the parent has changed")
				requireNoPins(t, s.db.pager)
				require.NoError(t, s.tx.Rollback())
				require.NoError(t, s.db.IntegrityCheck())
			})
		}
	}
}

// TestPut_ChildIsPage1: the slot of the leaf an insert goes to names page
// 1, the namespaces' root. The descent refuses it, and no entry goes there.
func TestPut_ChildIsPage1(t *testing.T) {
	for _, last := range []bool{false, true} {
		t.Run(fmt.Sprintf("last=%v", last), func(t *testing.T) {
			s := newSmallTree(t)
			slot, key := 1, 0
			if last {
				slot, key = -1, 40000 // after the names
			}
			parent, n := s.child(t, s.ns.rootPage, slot)
			if last {
				_, n = s.child(t, parent, 0)
				slot = n
			} else {
				leaf, _ := s.child(t, parent, slot)
				key = s.firstKey(t, leaf) + 1
			}
			s.setChild(t, parent, slot, 1)
			var err error
			for i := 0; i < 9 && err == nil; i++ {
				err = s.tx.Put(s.ns, smallTreeKey(key+i), make([]byte, 60))
			}
			require.ErrorIs(t, err, ErrCorrupt)
			requireNoPins(t, s.db.pager)
			pg, err := s.db.pager.getPage(1)
			require.NoError(t, err)
			require.True(t, pg.header.isLeaf())
			names := 0
			for i := range int(pg.header.cellCount) {
				k, err := leafKeyAt(pg, i, s.db.pager.leafLimits())
				require.NoError(t, err)
				if len(k) == 1 {
					names++
				}
			}
			s.db.pager.releasePage(pg)
			require.Equal(t, 3, names)
		})
	}
}

// TestBalance_PagePinnedTwice: a page to balance that someone else holds is
// refused, the root too (btree.c:9155).
func TestBalance_PagePinnedTwice(t *testing.T) {
	for _, root := range []bool{false, true} {
		t.Run(fmt.Sprintf("root=%v", root), func(t *testing.T) {
			s := newSmallTree(t)
			ns := s.ns
			if root {
				var err error
				ns, err = s.db.getNamespaceLocked("u")
				require.NoError(t, err)
			}
			pgno := ns.rootPage
			if !root {
				parent, _ := s.child(t, pgno, 0)
				pgno, _ = s.child(t, parent, 0)
			}
			pg, err := s.db.pager.getPage(pgno)
			require.NoError(t, err)
			for i := 1; i < 9 && err == nil; i++ {
				err = s.tx.Put(ns, smallTreeKey(i), make([]byte, 60))
			}
			require.ErrorIs(t, err, ErrCorrupt)
			require.EqualValues(t, 1, pg.pinCount)
			s.db.pager.releasePage(pg)
			requireNoPins(t, s.db.pager)
		})
	}
}

// TestBalance_CellOutsideContentArea: a cell begins in the gap before the content
// area or runs over the end of the page. The delete of that cell and a balance
// that reads it end with ErrCorrupt (btree.c:2001, 7273, 7664).
func TestBalance_CellOutsideContentArea(t *testing.T) {
	for _, op := range []string{"delete", "balance"} {
		for _, where := range []string{"gap", "end"} {
			t.Run(op+"/"+where, func(t *testing.T) {
				s := newSmallTree(t)
				p := s.db.pager
				parent, _ := s.child(t, s.ns.rootPage, 1)
				leaf, _ := s.child(t, parent, 1)
				first := s.firstKey(t, leaf)
				damaged := leaf
				if op == "balance" {
					damaged, _ = s.child(t, parent, 0)
				}
				pg, err := p.getWritablePage(damaged)
				require.NoError(t, err)
				last := int(pg.header.cellCount) - 1
				key := s.firstKey(t, damaged) // of the damaged cell
				if where == "gap" {
					require.Equal(t, pg.header.cellContentOff, pg.getCellOffset(last))
					pg.header.cellContentOff++
					pg.header.serialize(pg.data)
					key += 10 * last
				} else {
					c, err := pg.cellAt(0, p.leafLimits())
					require.NoError(t, err)
					require.EqualValues(t, p.usableSize(), c.off+c.size)
					copy(pg.data[c.off+1:], bytes.Clone(c.in(pg.data)))
					pg.setCellOffset(0, uint16(c.off+1))
				}
				p.releasePage(pg)

				if op == "delete" {
					err = s.tx.Delete(s.ns, smallTreeKey(key))
				}
				for i := 1; i < 9 && err == nil; i++ {
					err = s.tx.Put(s.ns, smallTreeKey(first+i), make([]byte, 60))
				}
				require.ErrorIs(t, err, ErrCorrupt)
				requireNoPins(t, p)
				require.NoError(t, s.tx.Rollback())
				require.NoError(t, s.db.IntegrityCheck())
			})
		}
	}
}

// TestBalance_StrayDivider: a divider that stays on the parent begins in the gap
// before the content area, because the header has the area begin too late, or
// inside a divider that the balance drops. Its bytes would not move with it, and
// the keys below it would be lost.
func TestBalance_StrayDivider(t *testing.T) {
	const n = 40
	for _, where := range []string{"gap", "start of the dropped divider", "inside the dropped divider"} {
		t.Run(where, func(t *testing.T) {
			db := tempDBWithPageSize(t, 512)
			createNamespaces(t, db, "t")
			putN(t, db, "t", n, 60)
			ns, err := db.getNamespaceLocked("t")
			require.NoError(t, err)
			tx, err := db.BeginWrite()
			require.NoError(t, err)
			defer func() { _ = tx.Rollback() }()

			root, err := db.pager.getWritablePage(ns.rootPage)
			require.NoError(t, err)
			last := int(root.header.cellCount) - 1
			require.Greater(t, last, 3)
			switch where {
			case "gap":
				require.Equal(t, root.header.cellContentOff, root.getCellOffset(last))
				root.header.cellContentOff = root.getCellOffset(last - 1)
				root.header.serialize(root.data)
			case "start of the dropped divider":
				root.setCellOffset(last, root.getCellOffset(2))
			default:
				root.setCellOffset(last, root.getCellOffset(2)+1)
			}
			db.pager.releasePage(root)

			// Inserts on the third leaf until it is balanced with the ones beside it.
			// That drops dividers 1 and 2. Divider 0 stays at the end of the page: a
			// stray one that moved would lead there, and nothing else would refuse it.
			before := db.pager.balanceNonrootDispatchCount.Load()
			for i := byte(0); err == nil && db.pager.balanceNonrootDispatchCount.Load() == before; i++ {
				err = tx.Put(ns, []byte{0, 0, 0, 16, i}, make([]byte, 60))
			}
			require.ErrorIs(t, err, ErrCorrupt)
			requireNoPins(t, db.pager)
			require.NoError(t, tx.Rollback())
			require.NoError(t, db.IntegrityCheck())
			require.Equal(t, n, countKeys(t, db, "t"))
		})
	}
}

// TestBalance_OverlappingDividers: two dividers of the parent overlap, both
// within its bounds: at the end of the page, where closing the hole of one
// moves the other past the end, or at the start of the content area, where the
// other one then begins above it.
func TestBalance_OverlappingDividers(t *testing.T) {
	for _, atStart := range []bool{false, true} {
		for _, swap := range []bool{false, true} {
			t.Run(fmt.Sprintf("start=%v/swap=%v", atStart, swap), func(t *testing.T) {
				db := tempDBWithPageSize(t, 512)
				createNamespaces(t, db, "t")
				ns, err := db.getNamespaceLocked("t")
				require.NoError(t, err)
				tx, err := db.BeginWrite()
				require.NoError(t, err)
				defer func() { _ = tx.Rollback() }()
				for i := range 36 {
					require.NoError(t, tx.Put(ns, smallTreeKey(i*10), make([]byte, 60)))
				}
				bt := writerBtree(tx, ns)
				root, err := db.pager.getWritablePage(ns.rootPage)
				require.NoError(t, err)
				require.GreaterOrEqual(t, int(root.header.cellCount), 3)
				c0, err := root.childAt(0, len(root.data))
				require.NoError(t, err)
				c1, err := root.childAt(1, len(root.data))
				require.NoError(t, err)
				ref, err := root.cellAt(0, bt.leafLimits())
				require.NoError(t, err)
				cell := bytes.Clone(ref.in(root.data))
				hi := int(root.getCellOffset(0)) // the cell at the end of the page
				if atStart {
					hi, err = root.contentAreaOffset(512)
					require.NoError(t, err)
					hi += 10
				}
				lo := hi - 10
				if atStart {
					copy(root.data[hi:], cell)
				} else {
					require.Equal(t, 512, hi+len(cell))
				}
				copy(root.data[lo:], cell[:5])
				a, b := hi, lo
				if swap {
					a, b = lo, hi
				}
				binary.BigEndian.PutUint32(root.data[a:], c0)
				binary.BigEndian.PutUint32(root.data[b:], c1)
				root.setCellOffset(0, uint16(a))
				root.setCellOffset(1, uint16(b))
				pg, err := db.pager.getPage(c1)
				require.NoError(t, err)
				ov, err := bt.leafOverflow(int(pg.header.cellCount)/2, []byte("x"), make([]byte, 390))
				require.NoError(t, err)
				err = bt.balance(pg, []pathEntry{{root, 1}}, ov)
				require.ErrorIs(t, err, ErrCorrupt)
				requireNoPins(t, db.pager)
			})
		}
	}
}

// TestBalance_DividerOverlapsDropped: the divider right of the two that a
// balance drops begins three bytes before the one at the end of the page. As
// that hole closes, the divider would move past the end.
func TestBalance_DividerOverlapsDropped(t *testing.T) {
	db := tempDBWithPageSize(t, 512)
	createNamespaces(t, db, "t")
	ns, err := db.getNamespaceLocked("t")
	require.NoError(t, err)
	tx, err := db.BeginWrite()
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	for i := range 36 {
		require.NoError(t, tx.Put(ns, smallTreeKey(i*10), make([]byte, 60)))
	}
	bt := writerBtree(tx, ns)
	root, err := db.pager.getWritablePage(ns.rootPage)
	require.NoError(t, err)
	require.GreaterOrEqual(t, int(root.header.cellCount), 4)
	// Dividers 1 and 3 change places on the page, so that the one before divider 0
	// stays: inside a dropped one the damage is found without a look at the end.
	d1, err := root.cellAt(1, bt.leafLimits())
	require.NoError(t, err)
	d3, err := root.cellAt(3, bt.leafLimits())
	require.NoError(t, err)
	require.Equal(t, d1.size, d3.size)
	cell := bytes.Clone(d1.in(root.data))
	copy(d1.in(root.data), d3.in(root.data))
	copy(d3.in(root.data), cell)
	root.setCellOffset(1, uint16(d3.off))
	root.setCellOffset(3, uint16(d1.off))
	c1, err := root.childAt(1, len(root.data))
	require.NoError(t, err)
	c2, err := root.childAt(2, len(root.data))
	require.NoError(t, err)
	// The last byte of the child is the first one of the cell at the end, 0:
	// page 256 takes the place of child 2.
	for pgno := uint32(0); pgno != 256; {
		pg, err := db.pager.allocatePage()
		require.NoError(t, err)
		if pgno = pg.pgno; pgno == 256 {
			src, err := db.pager.getPage(c2)
			require.NoError(t, err)
			require.NoError(t, bt.copyNodeContent(src, pg))
			db.pager.releasePage(src)
		}
		db.pager.releasePage(pg)
	}
	off := int(root.getCellOffset(0)) - 3
	binary.BigEndian.PutUint32(root.data[off:], 256)
	root.setCellOffset(2, uint16(off))
	for i := range 4 {
		_, err := root.cellAt(i, bt.leafLimits())
		require.NoError(t, err)
	}
	pg, err := db.pager.getPage(c1)
	require.NoError(t, err)
	ov, err := bt.leafOverflow(int(pg.header.cellCount)/2, []byte("x"), make([]byte, 390))
	require.NoError(t, err)
	require.ErrorIs(t, bt.balance(pg, []pathEntry{{root, 1}}, ov), ErrCorrupt)
	requireNoPins(t, db.pager)
}

// TestBalance_ParentContentArea: page 1 has no cells and leads to a leaf that did
// not fit it. When the start of its content is damaged, the balance of the leaf
// ends before it writes to the leaf (btree.c:9165-9167).
func TestBalance_ParentContentArea(t *testing.T) {
	p := tempPagerWithPageSize(t, 512)
	bt := &btree{pager: p, rootPage: 1, writable: true}
	for i := range byte(4) {
		require.NoError(t, bt.Put([]byte{i}, make([]byte, 100)))
	}
	root, err := p.getWritablePage(1)
	require.NoError(t, err)
	require.True(t, root.header.isInterior())
	require.Zero(t, root.header.cellCount)
	root.header.cellContentOff = 513
	root.header.serialize(root.data[dbHeaderSize:])
	leaf, err := p.getPage(root.header.rightChild)
	require.NoError(t, err)
	before := bytes.Clone(leaf.data)
	p.releasePage(leaf)
	p.releasePage(root)
	require.ErrorIs(t, bt.Put([]byte{4}, make([]byte, 100)), ErrCorrupt)
	require.True(t, bytes.Equal(before, leaf.data), "the leaf has changed")
	requireNoPins(t, p)
}

// TestGather_FragmentBytes: a sibling with more fragment bytes than content is
// refused (btree.c:8325-8331).
func TestGather_FragmentBytes(t *testing.T) {
	bt := initLeafBtree(t, tempPager(t))
	require.NoError(t, bt.Put([]byte("key"), make([]byte, 60))) // 65 bytes
	pg, err := bt.pager.getWritablePage(bt.rootPage)
	require.NoError(t, err)
	defer bt.pager.releasePage(pg)
	s := bt.pager.takeBalanceScratch()
	pg.header.fragBytes = 65
	_, err = s.gather(pg, nil, bt.leafLimits())
	require.NoError(t, err)
	pg.header.fragBytes++
	_, err = s.gather(pg, nil, bt.leafLimits())
	require.ErrorIs(t, err, ErrCorrupt)
}

// TestLeaf_FragmentBytes: a leaf with more fragment bytes than content takes no
// record and gives none (btree.c:9552, 9862). A value of the same size is written over
// the old one, as in SQLite.
func TestLeaf_FragmentBytes(t *testing.T) {
	bt := initLeafBtree(t, tempPager(t))
	for i := range byte(3) {
		require.NoError(t, bt.Put([]byte{i}, make([]byte, 30)))
	}
	pg, err := bt.pager.getWritablePage(bt.rootPage)
	require.NoError(t, err)
	defer bt.pager.releasePage(pg)
	pg.header.fragBytes = 255
	pg.header.serialize(pg.data[pg.hdrOffset():])
	before := bytes.Clone(pg.data)
	require.ErrorIs(t, bt.Put([]byte{3}, nil), ErrCorrupt)
	require.ErrorIs(t, bt.Put([]byte{1}, make([]byte, 29)), ErrCorrupt)
	require.ErrorIs(t, bt.Put([]byte{1}, make([]byte, 31)), ErrCorrupt)
	require.ErrorIs(t, bt.Delete([]byte{1}), ErrCorrupt)
	require.True(t, bytes.Equal(before, pg.data), "the leaf has changed")
	require.NoError(t, bt.Put([]byte{1}, bytes.Repeat([]byte{1}, 30)))
}

// TestLeaf_FragmentsBesideTheCell: the content area holds the cell and the
// fragment bytes. When a damaged count leaves no room for both, a write in place
// would make a header that no write accepts any more: it is refused before the
// page changes and before the chain of the cell is free.
func TestLeaf_FragmentsBesideTheCell(t *testing.T) {
	const cell = 23 // of a value of 20 bytes
	for _, tc := range []struct {
		name  string
		frag  uint8
		chain bool // the last record, the first of the content area, has one
		do    func(bt *btree) error
	}{
		{"delete at the content start", cell + 1, false, func(bt *btree) error { return bt.Delete([]byte{1}) }},
		{"delete with a chain", cell + 1, true, func(bt *btree) error { return bt.Delete([]byte{1}) }},
		{"delete behind it", cell + 1, false, func(bt *btree) error { return bt.Delete([]byte{0}) }},
		{"shorter value", 2*cell - 14, false, func(bt *btree) error { return bt.Put([]byte{1}, make([]byte, 5)) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// given
			p := tempPager(t)
			bt := initLeafBtree(t, p)
			require.NoError(t, bt.Put([]byte{0}, make([]byte, 20)))
			last := make([]byte, 20)
			if tc.chain {
				last = make([]byte, 5000)
			}
			require.NoError(t, bt.Put([]byte{1}, last))
			pg, err := p.getWritablePage(bt.rootPage)
			require.NoError(t, err)
			defer p.releasePage(pg)
			pg.header.fragBytes = tc.frag
			pg.header.serialize(pg.data)
			_, err = pg.nFree(p.usableSize())
			require.NoError(t, err)
			before := bytes.Clone(pg.data)

			// when
			err = tc.do(bt)

			// then
			require.ErrorIs(t, err, ErrCorrupt)
			require.True(t, bytes.Equal(before, pg.data), "the leaf has changed")
			require.Zero(t, p.header.TotalFreelistPgs, "the chain is free")

			// when: one fragment byte less fits
			pg.header.fragBytes--
			pg.header.serialize(pg.data)
			require.NoError(t, tc.do(bt))
			// then
			_, err = pg.nFree(p.usableSize())
			require.NoError(t, err)
		})
	}
}

// TestLeaf_CellOutsideContentArea: a cell that begins before the content area
// takes no other value, whatever its size, and is not deleted (dropCell,
// btree.c:7273-7281; freeSpace, btree.c:2001). The overflow chain of the old value stays.
func TestLeaf_CellOutsideContentArea(t *testing.T) {
	key, old := []byte{4}, bytes.Repeat([]byte{1}, 4600) // 515 bytes on the leaf
	for name, change := range map[string]func(bt *btree) error{
		"no room on the leaf": func(bt *btree) error { return bt.Put(key, make([]byte, 1000)) },
		"longer":              func(bt *btree) error { return bt.Put(key, make([]byte, 600)) },
		"same size":           func(bt *btree) error { return bt.Put(key, make([]byte, 4600)) },
		"shorter":             func(bt *btree) error { return bt.Put(key, make([]byte, 500)) },
		"much shorter":        func(bt *btree) error { return bt.Put(key, make([]byte, 100)) },
		"delete":              func(bt *btree) error { return bt.Delete(key) },
	} {
		t.Run(name, func(t *testing.T) {
			bt := initLeafBtree(t, tempPager(t))
			for i := range byte(4) {
				require.NoError(t, bt.Put([]byte{i}, make([]byte, 800)))
			}
			require.NoError(t, bt.Put(key, old))
			pg, err := bt.pager.getWritablePage(bt.rootPage)
			require.NoError(t, err)
			defer bt.pager.releasePage(pg)
			pg.header.cellContentOff = pg.getCellOffset(3)
			pg.header.serialize(pg.data[pg.hdrOffset():])
			before := bytes.Clone(pg.data)

			require.ErrorIs(t, change(bt), ErrCorrupt)
			require.True(t, bytes.Equal(before, pg.data), "the leaf has changed")
			require.Zero(t, bt.pager.header.TotalFreelistPgs, "the old chain is free")
			val, err := bt.Get(key)
			require.NoError(t, err)
			require.True(t, bytes.Equal(old, val))
		})
	}
}

// TestWriteCells_DoNotFit: cells read from a damaged leaf can be longer than the
// page. They are refused before one is written over the cell pointers
// (btree.c:7675).
func TestWriteCells_DoNotFit(t *testing.T) {
	bt := initLeafBtree(t, tempPager(t))
	pg, err := bt.pager.getWritablePage(bt.rootPage)
	require.NoError(t, err)
	defer bt.pager.releasePage(pg)
	const size = 71
	src := make([]byte, size+1)
	cells := slices.Repeat([]cellRef{{0, size}}, (bt.usablePageSize()-8)/(size+2))
	require.Zero(t, (bt.usablePageSize()-8)%(size+2), "the cells fill the page to the last byte")
	require.NoError(t, bt.writeCells(pg, src, cells))
	require.ErrorIs(t, bt.writeCells(pg, src, append(cells, cells[0])), ErrCorrupt)
	cells[len(cells)-1].size++
	require.ErrorIs(t, bt.writeCells(pg, src, cells), ErrCorrupt, "a byte too many")
}

// TestCollectLeafCells_Copy: the cells are in a copy of the page, so they can be
// written back to it in any order.
func TestCollectLeafCells_Copy(t *testing.T) {
	bt := initLeafBtree(t, tempPager(t))
	for i := range byte(40) {
		require.NoError(t, bt.Put([]byte{i}, bytes.Repeat([]byte{i}, int(i))))
	}
	pg, err := bt.pager.getWritablePage(bt.rootPage)
	require.NoError(t, err)
	defer bt.pager.releasePage(pg)
	cells, buf, err := bt.collectLeafCells(pg)
	require.NoError(t, err)
	slices.Reverse(cells)
	require.NoError(t, bt.writeCells(pg, buf, cells))
	require.Len(t, cells, 40)
	for i := range 40 {
		c, _, err := parseLeafCellWithSize(pg.data, int(pg.getCellOffset(39-i)), bt.leafLimits())
		require.NoError(t, err)
		require.Equal(t, []byte{byte(i)}, c.key)
		require.Equal(t, bytes.Repeat([]byte{byte(i)}, i), c.value)
	}
}

// TestCollectLeafCells_Damaged: a cell or a slot that is not on the page.
func TestCollectLeafCells_Damaged(t *testing.T) {
	bt := initLeafBtree(t, tempPager(t))
	require.NoError(t, bt.Put([]byte("key"), make([]byte, 60)))
	pg, err := bt.pager.getWritablePage(bt.rootPage)
	require.NoError(t, err)
	defer bt.pager.releasePage(pg)
	off := pg.getCellOffset(0)
	pg.setCellOffset(0, off+1) // reads 60 and 'k' as the two lengths
	_, _, err = bt.collectLeafCells(pg)
	require.ErrorIs(t, err, ErrCorrupt)
	pg.setCellOffset(0, off)
	_, _, err = bt.collectLeafCells(pg)
	require.NoError(t, err)
	for i := 8; i < len(pg.data); i++ {
		pg.data[i] = 2 // every slot holds 514, where a cell of 2+2 bytes begins
	}
	pg.header.cellCount = uint16((bt.usablePageSize() - 8) / 2)
	_, _, err = bt.collectLeafCells(pg)
	require.NoError(t, err)
	pg.header.cellCount++
	_, _, err = bt.collectLeafCells(pg)
	require.ErrorIs(t, err, ErrCorrupt)
}

// TestInsertLeafCellAt_NoRoom: a cell that would reach the slots is refused
// before anything is written (btree.c:1888).
func TestInsertLeafCellAt_NoRoom(t *testing.T) {
	bt := initLeafBtree(t, tempPager(t))
	require.NoError(t, bt.Put([]byte("a"), nil))
	pg, err := bt.pager.getWritablePage(bt.rootPage)
	require.NoError(t, err)
	defer bt.pager.releasePage(pg)
	key, value := []byte("b"), make([]byte, 10)
	size := leafCellSizeWithOverflow(key, value, bt.leafLimits())
	room := pg.cellPointerOffset() + 2*2 + size
	pg.header.cellContentOff = uint16(room - 1)
	before := bytes.Clone(pg.data)
	require.ErrorIs(t, bt.insertLeafCellAt(pg, 1, size, key, value), ErrCorrupt)
	require.Equal(t, before, pg.data)
	pg.header.cellContentOff++
	require.NoError(t, bt.insertLeafCellAt(pg, 1, size, key, value))
}

// TestPut_FailedChain: a new record whose overflow chain cannot be written
// leaves the tree as it was, without a rollback. The leaf has room for its cell in
// the gap, only among the fragments, or not at all.
func TestPut_FailedChain(t *testing.T) {
	db := tempDBWithPageSize(t, 512)
	createNamespaces(t, db, "t")
	ns, err := db.getNamespaceLocked("t")
	require.NoError(t, err)
	key := func(i int) []byte { return binary.BigEndian.AppendUint32(nil, uint32(i)) }
	const cell, pages = 39 + 7, 2 // the least local part, and two chain pages
	value := make([]byte, 39+pages*508-4)
	require.Equal(t, cell, leafCellSizeWithOverflow(key(0), value, db.pager.leafLimits()))
	for _, tc := range []struct {
		name      string
		records   int
		drop      int // a record deleted before
		gap, free bool
	}{
		{"gap", 4, 0, true, true},
		{"fragments", 8, 4, false, true},
		{"full", 8, 0, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for n := 1; n <= pages; n++ {
				tx, err := db.BeginWrite()
				require.NoError(t, err)
				defer func() { _ = tx.Rollback() }()
				ref := map[string][]byte{}
				for i := 1; i <= tc.records; i++ {
					k, v := key(i*10), bytes.Repeat([]byte{byte(i)}, 50)
					require.NoError(t, tx.Put(ns, k, v))
					ref[string(k)] = v
				}
				if tc.drop > 0 {
					require.NoError(t, tx.Delete(ns, key(tc.drop*10)))
					delete(ref, string(key(tc.drop*10)))
				}
				bt := writerBtree(tx, ns)
				pg, err := bt.getPage(ns.rootPage)
				require.NoError(t, err)
				free, err := pg.nFree(bt.usablePageSize())
				require.NoError(t, err)
				require.Equal(t, tc.free, free >= cell+2)
				require.Equal(t, tc.gap, free-int(pg.header.fragBytes) >= cell+2)
				bt.pager.releasePage(pg)
				shape := treeShape(t, bt, ns.rootPage, 1, nil)

				left := n
				setAllocPageFaultHook(func() error {
					if left--; left == 0 {
						return errSweep
					}
					return nil
				})
				err = tx.Put(ns, key(15), value)
				setAllocPageFaultHook(nil)
				require.ErrorIs(t, err, errSweep)
				require.Equal(t, shape, treeShape(t, bt, ns.rootPage, 1, nil), "chain page %d", n)
				requireModel(t, &tx.ReadTx, ns, ref)
				require.NoError(t, tx.Rollback())
			}
		})
	}
}

// TestRebuildLeafPage_DamagedCellKeepsChain: the overflow chain of the changed row
// is not freed when another cell of its page cannot be read.
func TestRebuildLeafPage_DamagedCellKeepsChain(t *testing.T) {
	db := tempDBWithPageSize(t, 512)
	createNamespaces(t, db, "t")
	ns, err := db.getNamespaceLocked("t")
	require.NoError(t, err)
	key := func(i uint32) []byte { return binary.BigEndian.AppendUint32(nil, i) }
	tx, err := db.BeginWrite()
	require.NoError(t, err)
	require.NoError(t, tx.Put(ns, key(1), make([]byte, 1071))) // 59 bytes on the page, two overflow pages
	require.NoError(t, tx.Put(ns, key(2), make([]byte, 20)))
	require.NoError(t, tx.Put(ns, key(3), make([]byte, 20)))
	require.NoError(t, tx.Commit())
	for name, op := range map[string]func(tx *WriteTx) error{
		"update": func(tx *WriteTx) error { return tx.Put(ns, key(1), make([]byte, 1072)) },
		"delete": func(tx *WriteTx) error { return tx.Delete(ns, key(1)) },
	} {
		tx, err := db.BeginWrite()
		require.NoError(t, err)
		pg, err := db.pager.getWritablePage(ns.rootPage)
		require.NoError(t, err)
		pg.setCellOffset(2, uint16(db.pager.usableSize()-1)) // no room for two lengths
		db.pager.releasePage(pg)
		free := db.pager.header.TotalFreelistPgs
		require.ErrorIs(t, op(tx), ErrCorrupt, name)
		require.Equal(t, free, db.pager.header.TotalFreelistPgs, name)
		require.NoError(t, tx.Rollback())
	}
}

// TestUpdateLeafCell_Page1NoRoom: a larger value that page 1 has no room for, and
// a page without the file header would have.
func TestUpdateLeafCell_Page1NoRoom(t *testing.T) {
	p := tempPagerWithPageSize(t, 512)
	bt := &btree{pager: p, rootPage: 1, writable: true}
	for i := range byte(6) {
		require.NoError(t, bt.Put([]byte{i}, make([]byte, 60)))
	}
	require.Equal(t, 1, treeDepth(t, bt))
	grown := bytes.Repeat([]byte{7}, 100)
	require.NoError(t, bt.Put([]byte{2}, grown))
	got, err := bt.Get([]byte{2})
	require.NoError(t, err)
	require.Equal(t, grown, got)
	require.Equal(t, 2, treeDepth(t, bt))
}

// TestRebuildLeafPage_DamagedCell: a cell that cannot be read stops an operation
// on another cell that has to rebuild their page. Without the error the page
// would lose the cells after it.
func TestRebuildLeafPage_DamagedCell(t *testing.T) {
	db := tempDBWithPageSize(t, 512)
	createNamespaces(t, db, "t")
	putN(t, db, "t", 6, 60) // cells of 66 bytes, the first one at the end of the page
	ns, err := db.getNamespaceLocked("t")
	require.NoError(t, err)
	first := binary.BigEndian.AppendUint32(nil, 1)
	for name, op := range map[string]func(tx *WriteTx) error{
		"update": func(tx *WriteTx) error { return tx.Put(ns, first, make([]byte, 61)) },
		"delete": func(tx *WriteTx) error { return tx.Delete(ns, first) },
	} {
		tx, err := db.BeginWrite()
		require.NoError(t, err)
		pg, err := db.pager.getWritablePage(ns.rootPage)
		require.NoError(t, err)
		pg.setCellOffset(5, uint16(db.pager.usableSize()-1)) // no room for two lengths
		db.pager.releasePage(pg)
		require.ErrorIs(t, op(tx), ErrCorrupt, name)
		requireNoPins(t, db.pager)
		require.NoError(t, tx.Rollback())
		require.Equal(t, 6, countKeys(t, db, "t"))
	}
}
