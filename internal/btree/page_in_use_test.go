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
	key := func(i int) []byte {
		return append(binary.BigEndian.AppendUint16(nil, uint16(i)), bytes.Repeat([]byte{'k'}, 300)...)
	}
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
			pages["left"], err = parent.childAt(slot - 1)
			require.NoError(t, err)
			if !tc.last {
				pages["right"], err = parent.childAt(slot + 1)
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
