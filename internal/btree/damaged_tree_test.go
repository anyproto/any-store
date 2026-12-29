package btree

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A page fetched as one of a tree has to be one: the checks of btreeInitPage
// (btree.c:2214-2261), getAndInitPage (btree.c:2375-2410) and moveToChild
// (btree.c:5442-5468). The tests here damage one page of a database file and
// require every read and write that meets it to answer ErrCorrupt, where it
// would otherwise leave rows out or write the page back as a sound one. The
// other half, that no page of a sound tree is refused, is
// TestTreePage_SoundPagesPass.

const (
	treeFilePageSize = 512
	treeFileRows     = 6000
)

// treeFile is a database file with a three-level tree in namespace "t" and
// the pages of it the tests damage: root, its interior children near and
// inner next to each other, the leaves nearLeaf and leaf next to each other
// under near, and the leaves on both sides of the border between near and
// inner, which a scan reaches through an interior page.
type treeFile struct {
	path                     string
	img                      []byte
	root, near, inner        uint32
	nearLeaf, leaf           uint32
	lastOfNear, firstOfInner uint32
}

func treeFileKey(i int) []byte { return fmt.Appendf(nil, "k%06d", i) }

func newTreeFile(t *testing.T) *treeFile {
	t.Helper()
	f := &treeFile{path: filepath.Join(t.TempDir(), "tree.db")}
	db := f.open(t)
	tx, err := db.BeginWrite()
	require.NoError(t, err)
	ns, err := tx.CreateNamespace("t")
	require.NoError(t, err)
	for i := range treeFileRows {
		require.NoError(t, tx.Put(ns, treeFileKey(i), make([]byte, 40)))
	}
	require.NoError(t, tx.Commit())
	require.NoError(t, db.Close())
	f.findPages(t, ns.rootPage)
	return f
}

// newMasterTreeFile is newTreeFile with the master tree in place of the one in
// namespace "t", under its root on page 1.
func newMasterTreeFile(t *testing.T) *treeFile {
	t.Helper()
	f := &treeFile{path: filepath.Join(t.TempDir(), "master.db")}
	db := f.open(t)
	tx, err := db.BeginWrite()
	require.NoError(t, err)
	for i := range treeFileRows {
		_, err := tx.CreateNamespace(string(treeFileKey(i)))
		require.NoError(t, err)
	}
	require.NoError(t, tx.Commit())
	require.NoError(t, db.Close())
	f.findPages(t, 1)
	return f
}

func (f *treeFile) findPages(t *testing.T, root uint32) {
	t.Helper()
	var err error
	f.img, err = os.ReadFile(f.path)
	require.NoError(t, err)
	f.root = root
	f.near, f.inner = f.child(f.root, 1), f.child(f.root, 2)
	f.nearLeaf, f.leaf = f.child(f.near, 1), f.child(f.near, 2)
	f.lastOfNear, f.firstOfInner = binary.BigEndian.Uint32(f.page(f.near)[8:]), f.child(f.inner, 0)
	require.EqualValues(t, pageTypeIntIdx, f.page(f.inner)[0])
	require.EqualValues(t, pageTypeLeafIdx, f.page(f.leaf)[0])
}

func (f *treeFile) open(t *testing.T) *DB {
	t.Helper()
	freshPageBufferPool(t)
	db, err := Open(f.path, Options{PageSize: treeFilePageSize, NoCommitSync: true})
	require.NoError(t, err)
	return db
}

// damaged writes a copy of the file in which b replaces the bytes at off of
// page pgno.
func (f *treeFile) damaged(t *testing.T, pgno uint32, off int, b []byte) *treeFile {
	t.Helper()
	c := *f
	c.path = filepath.Join(t.TempDir(), "damaged.db")
	c.img = bytes.Clone(f.img)
	copy(c.page(pgno)[off:], b)
	require.NoError(t, os.WriteFile(c.path, c.img, 0o600))
	return &c
}

func (f *treeFile) page(pgno uint32) []byte {
	return f.img[(pgno-1)*treeFilePageSize:][:treeFilePageSize]
}

// header returns the offset of the b-tree header of page pgno.
func (f *treeFile) header(pgno uint32) int {
	if pgno == 1 {
		return dbHeaderSize
	}
	return 0
}

// cell returns the offset of cell i of interior page pgno.
func (f *treeFile) cell(pgno uint32, i int) int {
	return int(binary.BigEndian.Uint16(f.page(pgno)[f.header(pgno)+12+2*i:]))
}

func (f *treeFile) child(pgno uint32, i int) uint32 {
	return binary.BigEndian.Uint32(f.page(pgno)[f.cell(pgno, i):])
}

// firstRow returns the number of the first row in the subtree of pgno.
func (f *treeFile) firstRow(t *testing.T, pgno uint32) int {
	t.Helper()
	for f.page(pgno)[0] == pageTypeIntIdx {
		pgno = f.child(pgno, 0)
	}
	pg := f.page(pgno)
	off := binary.BigEndian.Uint16(pg[8:])
	var n int
	_, err := fmt.Sscanf(string(pg[off+2:off+9]), "k%06d", &n)
	require.NoError(t, err)
	return n
}

// treeReads are the operations that follow child pointers to key, or over the
// whole tree.
var treeReads = []struct {
	name string
	run  func(tx *ReadTx, ns *Namespace, key []byte) error
}{
	{"First+Next", func(tx *ReadTx, ns *Namespace, _ []byte) error {
		c := tx.NewCursor(ns)
		defer c.Close()
		err := c.First()
		for err == nil && c.Valid() {
			err = c.Next()
		}
		return err
	}},
	{"Last+Previous", func(tx *ReadTx, ns *Namespace, _ []byte) error {
		c := tx.NewCursor(ns)
		defer c.Close()
		err := c.Last()
		for err == nil && c.Valid() {
			err = c.Previous()
		}
		return err
	}},
	{"Seek", func(tx *ReadTx, ns *Namespace, key []byte) error {
		c := tx.NewCursor(ns)
		defer c.Close()
		return c.Seek(key)
	}},
	{"RangeFraction", func(tx *ReadTx, ns *Namespace, key []byte) error {
		c := tx.NewCursor(ns)
		defer c.Close()
		_, err := c.RangeFraction(key, nil)
		return err
	}},
	{"Get", func(tx *ReadTx, ns *Namespace, key []byte) error {
		_, err := tx.Get(ns, key)
		return err
	}},
	{"Has", func(tx *ReadTx, ns *Namespace, key []byte) error {
		_, err := tx.Has(ns, key)
		return err
	}},
	{"SeekKey", func(tx *ReadTx, ns *Namespace, key []byte) error {
		_, err := tx.SeekKey(ns, key)
		return err
	}},
	{"btree.Get", func(tx *ReadTx, ns *Namespace, key []byte) error {
		_, err := treeOf(tx, ns).Get(key)
		return err
	}},
	{"Count", func(tx *ReadTx, ns *Namespace, _ []byte) error {
		_, err := tx.Count(ns)
		return err
	}},
	{"NamespaceSize", func(tx *ReadTx, ns *Namespace, _ []byte) error {
		_, err := tx.NamespaceSize(ns)
		return err
	}},
}

// requireCacheUnpinned fails if op has left a page of the cache pinned.
func requireCacheUnpinned(t testing.TB, cache *pcache, op string, args ...any) {
	t.Helper()
	for _, pg := range cache.apHash {
		for ; pg != nil; pg = pg.hashNext {
			require.Zero(t, pg.pinCount, "%s: page %d", fmt.Sprintf(op, args...), pg.pgno)
		}
	}
}

func treeOf(tx *ReadTx, ns *Namespace) *btree {
	return &btree{pager: tx.pager, cache: tx.cache, rootPage: ns.rootPage, walMaxFrame: tx.walHdr.mxFrame, writable: tx.writable}
}

// treeDamage is bytes b written at off of page pgno.
type treeDamage struct {
	name string
	pgno uint32
	off  int
	b    []byte
}

// damages is the damage a read that meets the page has to refuse.
func (f *treeFile) damages() []treeDamage {
	pointer := func(child uint32) []byte { return binary.BigEndian.AppendUint32(nil, child) }
	noCells, manyCells := []byte{0, 0}, []byte{0xff, 0xff}
	// one more of the smallest cells than a page has room for
	leafCells := binary.BigEndian.AppendUint16(nil, (treeFilePageSize-8+1)/5+1)
	interiorCells := binary.BigEndian.AppendUint16(nil, (treeFilePageSize-12)/8+1)
	root := f.header(f.root)

	damages := []treeDamage{
		{"child out of range", f.near, f.cell(f.near, 2), pointer(1 << 20)},
		{"child 0", f.near, f.cell(f.near, 2), pointer(0)},
		{"child is page 1", f.near, f.cell(f.near, 2), pointer(1)},
		{"child is an ancestor", f.near, f.cell(f.near, 2), pointer(f.root)},
		{"child is the page itself", f.near, f.cell(f.near, 2), pointer(f.near)},
		{"leaf zeroed", f.leaf, 0, make([]byte, treeFilePageSize)},
		{"leaf of type 7", f.leaf, 0, []byte{7}},
		{"leaf of type 13", f.leaf, 0, []byte{pageTypeLeafTbl}},
		{"leaf without cells", f.leaf, 3, noCells},
		{"leaf of 65535 cells", f.leaf, 3, manyCells},
		{"leaf of a cell too many", f.leaf, 3, leafCells},
		{"last leaf of its parent without cells", f.lastOfNear, 3, noCells},
		{"last leaf of its parent of type 7", f.lastOfNear, 0, []byte{7}},
		{"first leaf of its parent without cells", f.firstOfInner, 3, noCells},
		{"first leaf of its parent of type 7", f.firstOfInner, 0, []byte{7}},
		{"interior page zeroed", f.inner, 0, make([]byte, treeFilePageSize)},
		{"interior page of type 7", f.inner, 0, []byte{7}},
		{"interior page of type 5", f.inner, 0, []byte{pageTypeIntTbl}},
		{"interior page without cells", f.inner, 3, noCells},
		{"interior page of 65535 cells", f.inner, 3, manyCells},
		{"interior page of a cell too many", f.inner, 3, interiorCells},
		{"root zeroed", f.root, root, make([]byte, treeFilePageSize)},
		{"root of type 7", f.root, root, []byte{7}},
		{"root of type 5", f.root, root, []byte{pageTypeIntTbl}},
		{"root of 65535 cells", f.root, root + 3, manyCells},
	}
	if f.root != 1 { // which may have one child and no cells (btree.c:5608-5613)
		damages = append(damages, treeDamage{"interior root without cells", f.root, root + 3, noCells})
	}
	return damages
}

func TestCursor_DamagedTree(t *testing.T) {
	f := newTreeFile(t)
	for _, damage := range f.damages() {
		// a row below the damage
		row := damage.pgno
		if row == f.root || row == f.near {
			row = f.leaf
		}
		key := treeFileKey(f.firstRow(t, row))
		t.Run(damage.name, func(t *testing.T) {
			db := f.damaged(t, damage.pgno, damage.off, damage.b).open(t)
			defer func() { require.NoError(t, db.Close()) }()

			rtx, err := db.BeginRead()
			require.NoError(t, err)
			defer func() { require.NoError(t, rtx.Rollback()) }()
			ns, err := rtx.GetNamespace("t")
			require.NoError(t, err)
			for _, op := range treeReads {
				require.NotPanics(t, func() { err = op.run(rtx, ns, key) }, "ReadTx %s", op.name)
				require.ErrorIs(t, err, ErrCorrupt, "ReadTx %s", op.name)
				requireCacheUnpinned(t, rtx.cache, "ReadTx %s", op.name)
			}

			wtx, err := db.BeginWrite()
			require.NoError(t, err)
			defer func() { require.NoError(t, wtx.Rollback()) }()
			for _, op := range treeReads {
				require.NotPanics(t, func() { err = op.run(&wtx.ReadTx, ns, key) }, "WriteTx %s", op.name)
				require.ErrorIs(t, err, ErrCorrupt, "WriteTx %s", op.name)
				requireCacheUnpinned(t, db.pager.writerCache, "WriteTx %s", op.name)
			}
			require.ErrorIs(t, wtx.Put(ns, key, nil), ErrCorrupt, "Put")
			requireCacheUnpinned(t, db.pager.writerCache, "Put")
			require.ErrorIs(t, wtx.Delete(ns, key), ErrCorrupt, "Delete")
			requireCacheUnpinned(t, db.pager.writerCache, "Delete")
		})
	}
}

// A write also meets pages no descent has looked at: the siblings a balance
// gathers (btree.c:8319) and the pages of a dropped tree (btree.c:10213).
// SQLite asks neither for a cell, so a page of the right type without cells
// is taken in and freed. The start of the content is looked at by the balance
// only (btree.c:8325-8331).
func TestWrite_DamagedTree(t *testing.T) {
	f := newTreeFile(t)
	for _, damage := range []struct {
		name    string
		leaf    bool
		off     int
		b       []byte
		ok      bool // both take the page
		balance bool // only the balance refuses it
	}{
		{name: "leaf zeroed", leaf: true, b: make([]byte, treeFilePageSize)},
		{name: "leaf of type 7", leaf: true, b: []byte{7}},
		{name: "leaf of type 13", leaf: true, b: []byte{pageTypeLeafTbl}},
		{name: "leaf of 65535 cells", leaf: true, off: 3, b: []byte{0xff, 0xff}},
		{name: "leaf without cells", leaf: true, off: 3, b: []byte{0, 0}, ok: true},
		{name: "leaf with content at 0", leaf: true, off: 5, b: []byte{0, 0}, balance: true},
		{name: "leaf with content in the pointers", leaf: true, off: 5, b: []byte{0, 9}, balance: true},
		{name: "leaf with content past the page", leaf: true, off: 5, b: []byte{2, 1}, balance: true},
		{name: "interior page zeroed", b: make([]byte, treeFilePageSize)},
		{name: "interior page of type 7", b: []byte{7}},
		{name: "interior page of type 5", b: []byte{pageTypeIntTbl}},
		{name: "interior page of 65535 cells", off: 3, b: []byte{0xff, 0xff}},
		{name: "interior page without cells", off: 3, b: []byte{0, 0}, ok: true},
		{name: "interior page with content at 0", off: 5, b: []byte{0, 0}, balance: true},
		{name: "interior page with content in the pointers", off: 5, b: []byte{0, 13}, balance: true},
		{name: "interior page with content past the page", off: 5, b: []byte{2, 1}, balance: true},
	} {
		pgno, beside := f.inner, f.near
		if damage.leaf {
			pgno, beside = f.leaf, f.nearLeaf
		}
		for _, op := range []struct {
			name string
			run  func(t *testing.T, tx *WriteTx, ns *Namespace) error
		}{
			{"balance beside it", func(t *testing.T, tx *WriteTx, ns *Namespace) error {
				// the rows before the page's own: its left neighbour
				// empties and is balanced with it
				for i := f.firstRow(t, beside); i < f.firstRow(t, pgno); i++ {
					if err := tx.Delete(ns, treeFileKey(i)); err != nil {
						return err
					}
				}
				return nil
			}},
			{"drop", func(_ *testing.T, tx *WriteTx, ns *Namespace) error {
				return tx.DeleteNamespace(ns.name)
			}},
		} {
			t.Run(damage.name+"/"+op.name, func(t *testing.T) {
				d := f.damaged(t, pgno, damage.off, damage.b)
				db := d.open(t)
				tx, err := db.BeginWrite()
				require.NoError(t, err)
				ns, err := tx.GetNamespace("t")
				require.NoError(t, err)

				err = op.run(t, tx, ns)

				requireCacheUnpinned(t, db.pager.writerCache, "%s", op.name)
				require.NoError(t, tx.Rollback())
				require.NoError(t, db.Close())
				if damage.ok || damage.balance && op.name == "drop" {
					require.NoError(t, err)
				} else {
					require.ErrorIs(t, err, ErrCorrupt)
				}
				after, err := os.ReadFile(d.path)
				require.NoError(t, err)
				require.True(t, bytes.Equal(d.img, after), "the file changed")
			})
		}
	}
}

// The integrity check does not see that a leaf has lost its cells when its header is
// sound, as in SQLite (checkTreePage, btree.c:10840). An interior page without cells it
// reports, by the pages that are lost with it.
func TestIntegrityCheck_PageWithoutCells(t *testing.T) {
	f := newTreeFile(t)
	emptyLeaf := []byte{pageTypeLeafIdx, 0, 0, 0, 0, treeFilePageSize >> 8, treeFilePageSize & 0xff, 0}
	db := f.damaged(t, f.leaf, 0, emptyLeaf).open(t)
	require.NoError(t, db.IntegrityCheck())
	require.NoError(t, db.Close())

	db = f.damaged(t, f.inner, 3, []byte{0, 0}).open(t)
	require.ErrorIs(t, db.IntegrityCheck(), ErrCorrupt)
	require.NoError(t, db.Close())
}

// A write follows child pointers no descent has followed, to a balance's
// sibling and to the pages of a dropped tree, so the number is checked too.
func TestWrite_DamagedChildPointer(t *testing.T) {
	f := newTreeFile(t)
	for name, child := range map[string]uint32{"out of range": 1 << 20, "0": 0, "1": 1} {
		d := f.damaged(t, f.near, f.cell(f.near, 2), binary.BigEndian.AppendUint32(nil, child))
		for op, run := range map[string]func(tx *WriteTx, ns *Namespace) error{
			"balance beside it": func(tx *WriteTx, ns *Namespace) error {
				for i := f.firstRow(t, f.nearLeaf); i < f.firstRow(t, f.leaf); i++ {
					if err := tx.Delete(ns, treeFileKey(i)); err != nil {
						return err
					}
				}
				return nil
			},
			"drop": func(tx *WriteTx, ns *Namespace) error { return tx.DeleteNamespace(ns.name) },
		} {
			t.Run(name+"/"+op, func(t *testing.T) {
				db := d.open(t)
				defer func() { require.NoError(t, db.Close()) }()
				tx, err := db.BeginWrite()
				require.NoError(t, err)
				ns, err := tx.GetNamespace("t")
				require.NoError(t, err)

				err = run(tx, ns)

				requireCacheUnpinned(t, db.pager.writerCache, "%s", op)
				require.NoError(t, tx.Rollback())
				require.ErrorIs(t, err, ErrCorrupt)
			})
		}
	}
}

// A drop holds the pages above the one it clears, so a child that is one of them
// is found before anything of it is freed (btree.c:10215-10220). A cell pointer
// into the header or into the cell pointers is damage.
func TestDeleteNamespace_DamagedPointers(t *testing.T) {
	f := newTreeFile(t)
	for name, damage := range map[string]struct {
		page uint32
		off  int
		b    []byte
	}{
		"child is the root":           {f.near, f.cell(f.near, 2), binary.BigEndian.AppendUint32(nil, f.root)},
		"child is the page":           {f.near, f.cell(f.near, 2), binary.BigEndian.AppendUint32(nil, f.near)},
		"last child is the root":      {f.near, 8, binary.BigEndian.AppendUint32(nil, f.root)},
		"interior cell in the header": {f.near, 12 + 2*2, []byte{0, 4}},
		"leaf cell in the header":     {f.leaf, 8 + 2*2, []byte{0, 4}},
		"leaf cell in the pointers":   {f.leaf, 8 + 2*2, []byte{0, 9}},
		"leaf cell at the page's end": {f.leaf, 8 + 2*2, []byte{0xff, 0xff}},
	} {
		t.Run(name, func(t *testing.T) {
			db := f.damaged(t, damage.page, damage.off, damage.b).open(t)
			defer func() { require.NoError(t, db.Close()) }()
			tx, err := db.BeginWrite()
			require.NoError(t, err)
			ns, err := db.getNamespaceLocked("t")
			require.NoError(t, err)
			_, err = tx.NamespaceSize(ns)
			require.ErrorIs(t, err, ErrCorrupt)

			err = tx.DeleteNamespace("t")

			requireCacheUnpinned(t, db.pager.writerCache, "drop")
			free := freePages(t, db.pager)
			require.NoError(t, tx.Rollback())
			require.ErrorIs(t, err, ErrCorrupt)
			slices.Sort(free)
			require.Len(t, slices.Compact(slices.Clone(free)), len(free), "a page was freed twice")
		})
	}
}

// The bytes a codec keeps at the end of a page hold no part of a cell: a cell
// that starts or ends there is damage, for a read of its value as for a drop.
func TestCell_InReservedBytes(t *testing.T) {
	value := func(tx *WriteTx, ns *Namespace, key []byte) error {
		_, err := tx.Get(ns, key)
		return err
	}
	cursor := func(tx *WriteTx, ns *Namespace, key []byte) error {
		c := tx.NewCursor(ns)
		defer c.Close()
		if err := c.SeekExact(key); err != nil {
			return err
		}
		_, err := c.Value()
		return err
	}
	size := func(tx *WriteTx, ns *Namespace, _ []byte) error {
		_, err := tx.NamespaceSize(ns)
		return err
	}
	drop := func(tx *WriteTx, _ *Namespace, _ []byte) error { return tx.DeleteNamespace("t") }

	for name, opts := range map[string]Options{
		"checksum":   {PageSize: 512, Checksum: true},
		"encryption": {PageSize: 512, Key: make([]byte, KeyLen)},
	} {
		for _, damage := range []string{"leaf cell starts", "leaf cell ends", "chain pointer ends", "interior cell ends"} {
			for op, do := range map[string]func(*WriteTx, *Namespace, []byte) error{
				"Get": value, "Cursor.Value": cursor, "NamespaceSize": size, "DeleteNamespace": drop,
			} {
				interior := damage == "interior cell ends"
				if interior && (op == "Get" || op == "Cursor.Value") {
					continue // a search reads the keys only
				}
				t.Run(name+"/"+damage+"/"+op, func(t *testing.T) {
					// given
					db, err := testOpen(t, filepath.Join(t.TempDir(), "t.db"), opts)
					require.NoError(t, err)
					defer func() { require.NoError(t, db.Close()) }()
					usable := db.pager.usableSize()
					require.Less(t, usable, 512)
					createNamespaces(t, db, "t")
					ns, err := db.getNamespaceLocked("t")
					require.NoError(t, err)
					tx, err := db.BeginWrite()
					require.NoError(t, err)
					defer func() { require.NoError(t, tx.Rollback()) }()
					val := make([]byte, 40)
					if damage == "chain pointer ends" {
						val = make([]byte, 700)
					}
					for i := range 60 {
						require.NoError(t, tx.Put(ns, treeFileKey(i), val))
					}

					bt := writerBtree(tx, ns)
					leaf, path, err := bt.descendPath(treeFileKey(0), nil)
					require.NoError(t, err)
					require.NotEmpty(t, path)
					pg := leaf
					if interior {
						pg = path[0].pg
					}
					// the cell at the end of the page
					at, last := 0, cellRef{}
					for i := range int(pg.header.cellCount) {
						if c, err := pg.cellAt(i, bt.leafLimits()); assert.NoError(t, err) && c.off > last.off {
							at, last = i, c
						}
					}
					require.EqualValues(t, usable, last.off+last.size)
					key := treeFileKey(at)
					cell := pg.data[last.off:]
					switch damage {
					case "leaf cell starts": // an empty key and an empty value
						key = nil
						binary.BigEndian.PutUint16(pg.data[pg.cellPointerOffset():], uint16(usable))
						clear(pg.data[usable:])
					case "leaf cell ends":
						require.EqualValues(t, len(val), cell[1])
						cell[1]++
					case "chain pointer ends": // the whole pointer is behind the content
						c := bytes.Clone(cell[:last.size])
						copy(pg.data[last.off+overflowPtrSize:], c)
						binary.BigEndian.PutUint16(pg.data[pg.cellPointerOffset()+2*at:], uint16(last.off+overflowPtrSize))
					case "interior cell ends":
						cell[4]++
					}
					bt.releasePath(leaf, path)

					// when
					err = do(tx, ns, key)

					// then
					require.ErrorIs(t, err, ErrCorrupt)
					requireNoPins(t, db.pager)
				})
			}
		}
	}
}

// freePages returns the pages of the freelist, trunks and leaves.
func freePages(t *testing.T, p *pager) (free []uint32) {
	t.Helper()
	for trunk := p.header.FirstFreelistPg; trunk != 0; {
		require.LessOrEqual(t, len(free), int(p.dbSize.Load()), "the freelist has no end")
		pg, err := p.getPage(trunk)
		require.NoError(t, err)
		free = append(free, trunk)
		for i := range binary.BigEndian.Uint32(pg.data[4:]) {
			free = append(free, binary.BigEndian.Uint32(pg.data[8+4*i:]))
		}
		trunk = binary.BigEndian.Uint32(pg.data)
		p.releasePage(pg)
	}
	return free
}

// The namespace lookup and the list of names go through the master tree, whose
// root is page 1.
func TestGetNamespace_DamagedMasterTree(t *testing.T) {
	name := func(i int) string { return fmt.Sprintf("namespace-%06d", i) }
	path := filepath.Join(t.TempDir(), "master.db")
	db, err := testOpen(t, path, Options{PageSize: treeFilePageSize, NoCommitSync: true})
	require.NoError(t, err)
	names := make([]string, 60)
	for i := range names {
		names[i] = name(i)
	}
	createNamespaces(t, db, names...)
	require.NoError(t, db.Close())
	img, err := os.ReadFile(path)
	require.NoError(t, err)
	require.EqualValues(t, pageTypeIntIdx, img[dbHeaderSize])
	leaf := binary.BigEndian.Uint32(img[binary.BigEndian.Uint16(img[dbHeaderSize+12:]):])
	leafOff := int(leaf-1) * treeFilePageSize
	require.EqualValues(t, pageTypeLeafIdx, img[leafOff])

	for _, damage := range []struct {
		name string
		off  int
		b    []byte
	}{
		{"root of type 7", dbHeaderSize, []byte{7}},
		{"root of type 5", dbHeaderSize, []byte{pageTypeIntTbl}},
		{"root of 65535 cells", dbHeaderSize + 3, []byte{0xff, 0xff}},
		{"leaf of type 7", leafOff, []byte{7}},
		{"leaf without cells", leafOff + 3, []byte{0, 0}},
	} {
		t.Run(damage.name, func(t *testing.T) {
			b := bytes.Clone(img)
			copy(b[damage.off:], damage.b)
			p := filepath.Join(t.TempDir(), "damaged.db")
			require.NoError(t, os.WriteFile(p, b, 0o600))
			db, err := testOpen(t, p, Options{PageSize: treeFilePageSize, NoCommitSync: true})
			require.NoError(t, err)
			defer func() { require.NoError(t, db.Close()) }()

			_, err = db.ListNamespaces()
			require.ErrorIs(t, err, ErrCorrupt, "ListNamespaces")

			rtx, err := db.BeginRead()
			require.NoError(t, err)
			defer func() { require.NoError(t, rtx.Rollback()) }()
			_, err = rtx.GetNamespace(name(0))
			require.ErrorIs(t, err, ErrCorrupt, "ReadTx")

			wtx, err := db.BeginWrite()
			require.NoError(t, err)
			defer func() { require.NoError(t, wtx.Rollback()) }()
			_, err = wtx.GetNamespace(name(0))
			require.ErrorIs(t, err, ErrCorrupt, "WriteTx")
			_, err = wtx.CreateNamespace("a")
			require.ErrorIs(t, err, ErrCorrupt, "CreateNamespace")
		})
	}
}

func TestValidTreePage(t *testing.T) {
	const usable = 512 - 16
	for _, tc := range []struct {
		pgno  uint32
		typ   uint8
		cells int
		valid bool
	}{
		{2, pageTypeLeafIdx, 0, true},
		{2, pageTypeIntIdx, 0, true},
		{2, 0, 0, false},
		{2, pageTypeIntTbl, 1, false},
		{2, pageTypeLeafTbl, 1, false},
		{2, pageTypeIntIdx | pageTypeLeafIdx | 1, 1, false},
		{2, pageTypeLeafIdx, (usable - 8) / 5, true},
		{2, pageTypeLeafIdx, (usable-8)/5 + 1, false},
		{2, pageTypeIntIdx, (usable - 12) / 8, true},
		{2, pageTypeIntIdx, (usable-12)/8 + 1, false},
		{1, pageTypeLeafIdx, (usable - dbHeaderSize - 8) / 5, true},
		{1, pageTypeLeafIdx, (usable-dbHeaderSize-8)/5 + 1, false},
		{1, pageTypeIntIdx, (usable - dbHeaderSize - 12) / 8, true},
		{1, pageTypeIntIdx, (usable-dbHeaderSize-12)/8 + 1, false},
	} {
		pg := &page{pgno: tc.pgno, header: pageHeader{pageType: tc.typ, cellCount: uint16(tc.cells)}}
		require.Equal(t, tc.valid, pg.validTreePage(usable), "page %d, type %d, %d cells", tc.pgno, tc.typ, tc.cells)
	}
}

// requireSoundTree walks the tree under root and requires every page of it to
// pass the checks: each one's type and cell count, and at least one cell on
// every page below the root. It returns the number of pages.
func requireSoundTree(t *testing.T, p *pager, root uint32) int {
	t.Helper()
	pages := 0
	var walk func(pgno uint32)
	walk = func(pgno uint32) {
		pg, err := p.getPage(pgno)
		require.NoError(t, err)
		pages++
		if !pg.validTreePage(p.usableSize()) || pgno != root && pg.header.cellCount == 0 {
			require.FailNow(t, "a page of a sound tree is refused", "page %d, root %d, type %d, %d cells", pgno, root, pg.header.pageType, pg.header.cellCount)
		}
		var children []uint32
		if pg.header.isInterior() {
			for i := range int(pg.header.cellCount) {
				children = append(children, binary.BigEndian.Uint32(pg.data[pg.getCellOffset(i):]))
			}
			children = append(children, pg.header.rightChild)
		}
		p.releasePage(pg)
		for _, child := range children {
			walk(child)
		}
	}
	walk(root)
	return pages
}

// A page that started with a zero byte at the savepoint, as an overflow page does, and
// is a leaf after it, is no page of a tree when it is restored.
func TestValidTreePage_AfterSavepointRollback(t *testing.T) {
	db := tempDBWithPageSize(t, 512)
	tx, err := db.BeginWrite()
	require.NoError(t, err)
	defer func() { require.NoError(t, tx.Rollback()) }()
	p := db.pager
	pg, err := p.allocatePage()
	require.NoError(t, err)
	p.releasePage(pg)
	sp, err := tx.Savepoint()
	require.NoError(t, err)

	leaf, err := p.getWritablePage(pg.pgno)
	require.NoError(t, err)
	writerBtree(tx, &Namespace{}).zeroPage(leaf, pageTypeLeafIdx)
	require.True(t, leaf.validTreePage(p.usableSize()))
	p.releasePage(leaf)
	require.NoError(t, tx.RollbackToSavepoint(sp))

	pg, err = p.getPage(pg.pgno)
	require.NoError(t, err)
	defer p.releasePage(pg)
	require.False(t, pg.validTreePage(p.usableSize()))
}

// The fullest leaf there can be has exactly as many cells as validTreePage
// allows: the smallest rows of the format fill the page to its last byte.
func TestTreePage_FullestPagesPass(t *testing.T) {
	const pageSize = 512
	for _, tc := range []struct {
		page1 bool
		cells int
	}{{false, 101}, {true, 81}} {
		for _, format := range []uint32{5, 6} {
			t.Run(fmt.Sprintf("page 1 %v, format %d", tc.page1, format), func(t *testing.T) {
				freshPageBufferPool(t)
				db, err := Open("", Options{InMemory: true, PageSize: pageSize, SchemaFormat: format})
				require.NoError(t, err)
				defer func() { require.NoError(t, db.Close()) }()
				tx, err := db.BeginWrite()
				require.NoError(t, err)
				defer func() { require.NoError(t, tx.Rollback()) }()
				bt := &btree{pager: db.pager, rootPage: 1, writable: true}
				if !tc.page1 {
					ns, err := tx.CreateNamespace("t")
					require.NoError(t, err)
					bt.rootPage = ns.rootPage
				}
				// the empty key, which is the smallest, and all keys of one byte
				keys := []string{""}
				for i := range 256 {
					keys = append(keys, string([]byte{byte(i)}))
				}
				most := 0
				for _, key := range keys {
					require.NoError(t, bt.Put([]byte(key), nil))
					requireSoundTree(t, db.pager, bt.rootPage)
					pg, err := db.pager.getPage(bt.rootPage)
					require.NoError(t, err)
					if pg.header.isLeaf() {
						most = max(most, int(pg.header.cellCount))
					}
					db.pager.releasePage(pg)
				}
				require.Equal(t, tc.cells, most)
				requireTreeKeys(t, bt, keys)

				pg := &page{pgno: bt.rootPage, header: pageHeader{pageType: pageTypeLeafIdx, cellCount: uint16(most)}}
				require.True(t, pg.validTreePage(pageSize))
				pg.header.cellCount++
				require.False(t, pg.validTreePage(pageSize))
			})
		}
	}
}

// The same for an interior page. The smallest divider has a key of one byte: the
// releases up to v2.7.0 took the first key on the right.
func TestTreePage_FullestInteriorPagesPass(t *testing.T) {
	const usable = 512
	bt := &btree{pager: tempPagerWithPageSize(t, usable), rootPage: 1, writable: true}
	div := []byte{0, 0, 0, 9, 1, 'k'}
	for pgno, cells := range map[uint32]int{1: 50, 2: 62} {
		pg := &page{pgno: pgno, data: make([]byte, usable)}
		pg.header = pageHeader{pageType: pageTypeIntIdx, rightChild: 9}
		refs := slices.Repeat([]cellRef{{0, uint32(len(div))}}, cells+1)
		require.NoError(t, bt.writeCells(pg, div, refs[:cells]))
		require.True(t, pg.validTreePage(usable))
		require.ErrorIs(t, bt.writeCells(pg, div, refs), ErrCorrupt)
		pg.header.cellCount++
		require.False(t, pg.validTreePage(usable))
	}
}

// No write leaves a page the descents refuse. Trees of random rows are grown
// and emptied again, and all their pages looked at on the way.
func TestTreePage_SoundPagesPass(t *testing.T) {
	forEachTree := func(t *testing.T, seeds int, fn func(t *testing.T, rng *rand.Rand, db *DB, tx *WriteTx)) {
		for _, pageSize := range []uint32{512, 1024, 4096, 65536} {
			for seed := range seeds {
				if pageSize == 65536 && seed%5 != 0 {
					continue
				}
				freshPageBufferPool(t)
				opts := Options{InMemory: true, PageSize: pageSize, SchemaFormat: uint32(5 + seed%2)}
				db, err := Open("", opts)
				require.NoError(t, err)
				tx, err := db.BeginWrite()
				require.NoError(t, err)
				fn(t, rand.New(rand.NewSource(int64(seed)*7919+int64(pageSize))), db, tx)
				require.NoError(t, tx.Rollback())
				require.NoError(t, db.Close())
			}
		}
	}
	// pick returns a random element of from.
	pick := func(rng *rand.Rand, from ...int) int { return from[rng.Intn(len(from))] }

	t.Run("namespace", func(t *testing.T) {
		forEachTree(t, 20, func(t *testing.T, rng *rand.Rand, db *DB, tx *WriteTx) {
			ns, err := tx.CreateNamespace("t")
			require.NoError(t, err)
			ps := int(db.PageSize())
			maxKey, maxVal := pick(rng, 2, 40, ps/4, 3*ps), pick(rng, 0, 60, ps/3, 3*ps)
			names := map[string]bool{}
			var keys []string // sorted
			for step := range 1600 {
				growing := step/400%2 == 0
				if len(keys) > 0 && rng.Intn(10) < 2 || !growing && rng.Intn(10) < 9 && len(keys) > 0 {
					i := rng.Intn(len(keys))
					require.NoError(t, tx.Delete(ns, []byte(keys[i])))
					keys = slices.Delete(keys, i, i+1)
				} else {
					key := make([]byte, 1+rng.Intn(maxKey))
					rng.Read(key)
					require.NoError(t, tx.Put(ns, key, make([]byte, rng.Intn(maxVal+1))))
					if i, found := slices.BinarySearch(keys, string(key)); !found {
						keys = slices.Insert(keys, i, string(key))
					}
				}
				if step%5 == 0 { // the master tree
					name := fmt.Sprintf("n%0*d", 3+40*(step%4), rng.Intn(100))
					if names[name] {
						require.NoError(t, tx.DeleteNamespace(name))
					} else {
						_, err := tx.CreateNamespace(name)
						require.NoError(t, err)
					}
					names[name] = !names[name]
				}
				if step%20 == 0 || len(keys) < 3 {
					requireSoundTree(t, db.pager, ns.rootPage)
					requireSoundTree(t, db.pager, 1)
				}
			}
		})
	})

	// The tree on page 1, which has 100 bytes less room: its root may stay an
	// interior page without cells above one child that does not fit it.
	t.Run("page 1", func(t *testing.T) {
		withoutDividers := 0
		forEachTree(t, 15, func(t *testing.T, rng *rand.Rand, db *DB, tx *WriteTx) {
			bt := &btree{pager: db.pager, rootPage: 1, writable: true}
			ps := int(db.PageSize())
			maxKey, maxVal := pick(rng, 12, 60, ps/2, 3*ps), pick(rng, 1, 60, ps/3, 3*ps)
			for range 3 {
				var keys []string
				for range 1 + rng.Intn(120) {
					key := make([]byte, 5+rng.Intn(maxKey))
					rng.Read(key)
					require.NoError(t, bt.Put(key, make([]byte, rng.Intn(maxVal+1))))
					keys = append(keys, string(key))
				}
				slices.Sort(keys)
				keys = slices.Compact(keys)
				for len(keys) > 0 {
					i := rng.Intn(len(keys))
					require.NoError(t, bt.Delete([]byte(keys[i])))
					keys = slices.Delete(keys, i, i+1)
					requireSoundTree(t, db.pager, 1)
					pg, err := db.pager.getPage(1)
					require.NoError(t, err)
					if pg.header.isInterior() && pg.header.cellCount == 0 {
						withoutDividers++
						requireTreeKeys(t, bt, keys)
					}
					db.pager.releasePage(pg)
				}
				requireTreeKeys(t, bt, nil)
			}
		})
		require.Greater(t, withoutDividers, 50, "too few states of page 1 without dividers")
	})
}

// requireTreeKeys requires the scans both ways, the count and the size walk of
// the tree to agree with keys, which are sorted.
func requireTreeKeys(t *testing.T, bt *btree, keys []string) {
	t.Helper()
	c := bt.NewCursor()
	defer c.Close()
	var got []string
	err := c.First()
	for ; err == nil && c.Valid(); err = c.Next() {
		key, kerr := c.Key()
		require.NoError(t, kerr)
		got = append(got, string(key))
	}
	require.NoError(t, err)
	require.True(t, slices.Equal(keys, got), "forward scan: %d keys, want %d", len(got), len(keys))
	got = got[:0]
	for err = c.Last(); err == nil && c.Valid(); err = c.Previous() {
		key, kerr := c.Key()
		require.NoError(t, kerr)
		got = append(got, string(key))
	}
	require.NoError(t, err)
	slices.Reverse(got)
	require.True(t, slices.Equal(keys, got), "backward scan: %d keys, want %d", len(got), len(keys))
	n, err := bt.Count()
	require.NoError(t, err)
	require.Equal(t, len(keys), n)
	var size NamespaceSize
	require.NoError(t, bt.walkSize(bt.rootPage, 0, &size))
	require.Equal(t, len(keys), size.Entries)
}
