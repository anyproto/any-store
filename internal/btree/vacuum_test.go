//go:build !(js && wasm)

package btree

// The copy a vacuum builds: how its trees are filled, and what of the source
// they hold.

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

type row struct{ key, value []byte }

// newImage opens a database with opts and returns the image of a vacuum of it.
func newImage(t testing.TB, opts Options) (main *DB, m *image) {
	t.Helper()
	main, tmp := openTempOf(t, opts)
	return main, beginImage(t, tmp)
}

func beginImage(t testing.TB, tmp *DB) *image {
	t.Helper()
	tx, err := tmp.BeginWrite()
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	return &image{tx: tx}
}

// openImage writes an image to a file, page by page, as a copy back does to a
// database, and opens it.
func openImage(t testing.TB, m *image, opts Options) *DB {
	t.Helper()
	p := m.tx.pager
	require.NoError(t, m.setMeta(&p.header, p.header.SchemaCookie+1, true))
	path := filepath.Join(t.TempDir(), "image.db")
	f, err := os.Create(path)
	require.NoError(t, err)
	sealed := make([]byte, p.pageSize)
	for pgno := uint32(1); pgno <= m.size(); pgno++ {
		pg, err := m.page(pgno)
		require.NoError(t, err)
		data, err := encryptPageWithCodec(p.codec, sealed, pg.data, pgno, &p.codecAEAD, &p.keySalt)
		require.NoError(t, err)
		_, err = f.WriteAt(data, int64(pgno-1)*int64(p.pageSize))
		require.NoError(t, err)
		m.release(pg)
	}
	require.NoError(t, f.Close())
	opts.PageSize = p.pageSize
	db, err := Open(path, opts)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

// commitVersion writes one version of the first n rows of namespace "t" and
// returns them. Version 1 creates the namespace.
func commitVersion(t testing.TB, db *DB, version, n int) (rows []row) {
	t.Helper()
	tx, err := db.BeginWrite()
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	if version == 1 {
		_, err = tx.CreateNamespace("t")
		require.NoError(t, err)
	}
	ns, err := tx.GetNamespace("t")
	require.NoError(t, err)
	for i := range n {
		key, value := tempRow(i, version)
		require.NoError(t, tx.Put(ns, key, value))
		rows = append(rows, row{key, value})
	}
	require.NoError(t, tx.Commit())
	return rows
}

// newNamespace creates an empty tree in an image and names it, and returns a cursor
// at its end.
func newNamespace(t testing.TB, m *image, name string) *appendCursor {
	t.Helper()
	c, err := m.createTree()
	require.NoError(t, err)
	require.NoError(t, m.cursor(1).bt.Put([]byte(name), binary.BigEndian.AppendUint32(nil, c.bt.rootPage)))
	return c
}

// cellOf encodes a row as a cell whose overflow chain is in the image.
func cellOf(t testing.TB, m *image, r row) []byte {
	t.Helper()
	p := m.tx.pager
	lim, total := p.leafLimits(), len(r.key)+len(r.value)
	if total <= lim.maxLocal {
		cell := make([]byte, leafCellSizeWithOverflow(r.key, r.value, lim))
		writeLeafCell(cell, r.key, r.value)
		return cell
	}
	n := localPayloadSize(total, lim)
	inKey := min(n, len(r.key))
	head, err := p.writeOverflowChainMulti(r.key[inKey:], r.value[n-inKey:])
	require.NoError(t, err)
	cell := make([]byte, leafCellSizeWithOverflow(r.key, r.value, lim))
	writeLeafCellOverflow(cell, r.key, r.value, n, head)
	return cell
}

// requireRows requires a namespace to hold rows, which are sorted, and nothing
// else, by a scan and by each key.
func requireRows(t testing.TB, tx *ReadTx, name string, rows []row) {
	t.Helper()
	ns, err := tx.GetNamespace(name)
	require.NoError(t, err)
	cur := tx.NewCursor(ns)
	defer cur.Close()
	require.NoError(t, cur.First())
	for i, r := range rows {
		require.True(t, cur.Valid(), "%s: %d rows of %d", name, i, len(rows))
		key, err := cur.Key()
		require.NoError(t, err)
		value, err := cur.Value()
		require.NoError(t, err)
		if !bytes.Equal(r.key, key) || !bytes.Equal(r.value, value) {
			require.FailNow(t, "a row differs", "%s: row %d", name, i)
		}
		value, err = tx.Get(ns, r.key)
		require.NoError(t, err)
		if !bytes.Equal(r.value, value) {
			require.FailNow(t, "a value differs", "%s: row %d", name, i)
		}
		require.NoError(t, cur.Next())
	}
	require.False(t, cur.Valid(), "%s: more rows than %d", name, len(rows))
}

// requireSamePages requires two images to have the same pages; the headers of
// their databases may differ.
func requireSamePages(t testing.TB, a, b *image) {
	t.Helper()
	require.Equal(t, a.size(), b.size())
	for pgno := uint32(1); pgno <= a.size(); pgno++ {
		pa, err := a.page(pgno)
		require.NoError(t, err)
		pb, err := b.page(pgno)
		require.NoError(t, err)
		from, to := 0, a.tx.pager.usableSize()
		if pgno == 1 {
			from = dbHeaderSize
		}
		require.True(t, bytes.Equal(pa.data[from:to], pb.data[from:to]), "page %d of %d", pgno, a.size())
		a.release(pa)
		b.release(pb)
	}
}

// A row that is appended is the cell a copy of it would be: the same tree comes of
// rows and of cells, page for page, and of both in turn.
func TestImage_AppendRow(t *testing.T) {
	defer resetPageBufferPool()
	tempFilesIn(t)
	for _, format := range []uint32{5, 6} {
		for _, shape := range rowShapes {
			t.Run(fmt.Sprintf("format %d, %s", format, shape.name), func(t *testing.T) {
				var cells *image
				for _, every := range []int{0, 1, 3} { // how many of the rows are no cells
					_, m := newImage(t, Options{PageSize: 512, SchemaFormat: format})
					c := newNamespace(t, m, "t")
					rows := rowsOf(rand.New(rand.NewSource(1)), shape, m.tx.pager.usableSize(), 500)
					for i, r := range rows {
						if every != 0 && i%every == 0 {
							require.NoError(t, m.appendRow(c, r.key, r.value))
						} else {
							require.NoError(t, m.appendCell(c, cellOf(t, m, r)))
						}
					}
					requireCacheUnpinned(t, m.tx.pager.writerCache, "the image")
					if cells == nil {
						cells = m
					}
					requireSamePages(t, cells, m)
					tx := beginRead(t, openImage(t, m, Options{}))
					require.NoError(t, tx.IntegrityCheck())
					requireRows(t, tx, "t", rows)
				}
			})
		}
	}
}

// A row over the record size limit is refused before anything of it is written.
func TestImage_AppendRowTooLarge(t *testing.T) {
	tempFilesIn(t)
	_, m := newImage(t, Options{})
	c := newNamespace(t, m, "t")
	setPayloadLimit(t, 10000)
	require.ErrorIs(t, m.appendRow(c, []byte("k"), make([]byte, 10000)), ErrValueTooLarge)
	require.EqualValues(t, 2, m.size())
	require.NoError(t, m.appendRow(c, []byte("k"), make([]byte, 9999)))
}

// A row that gives the root a level can fail in the child: the divider needs the chain
// of the last key, and here that is cut off. The row is in no leaf then, and appendRow
// says so.
func TestImage_ErrorBelowANewRoot(t *testing.T) {
	tempFilesIn(t)
	_, m := newImage(t, Options{PageSize: 512, SchemaFormat: 5})
	c := newNamespace(t, m, "t")
	add := func(i byte) error { return m.appendRow(c, append(bytes.Repeat([]byte{'x'}, 3000), i), nil) }
	require.NoError(t, add(0))
	leaf, err := m.page(c.leaf)
	require.NoError(t, err)
	size := m.tx.pager.usableSize() - int(leaf.header.cellContentOff) // of a cell
	m.release(leaf)
	rows := (m.tx.pager.usableSize() - 8) / (size + 2) // that the root takes
	for i := 1; i < rows; i++ {
		require.NoError(t, add(byte(i)))
	}
	require.Equal(t, 1, treeDepth(t, &c.bt))

	leaf, err = m.page(c.leaf)
	require.NoError(t, err)
	last, err := leaf.getCellOffsetSafe(rows - 1)
	require.NoError(t, err)
	cell, _, err := parseLeafCellWithSize(leaf.data, int(last), c.bt.leafLimits())
	require.NoError(t, err)
	m.release(leaf)
	chain, err := m.tx.pager.getWritablePage(cell.overflowPg)
	require.NoError(t, err)
	binary.BigEndian.PutUint32(chain.data, 0)
	m.release(chain)

	err = add(byte(rows))
	require.Error(t, err)
	require.NotErrorIs(t, err, ErrCorrupt)
	require.Equal(t, 2, treeDepth(t, &c.bt))
	requireCacheUnpinned(t, m.tx.pager.writerCache, "after the error")
}

// A page of the temporary file can come back with a child pointer that makes the
// way to the last leaf a circle. The next split ends the copy, as deep as a
// cursor goes.
func TestImage_CircleToTheEnd(t *testing.T) {
	defer resetPageBufferPool()
	tempFilesIn(t)
	_, m := newImage(t, Options{PageSize: 512})
	c := newNamespace(t, m, "t")
	n := 0
	add := func() error {
		n++
		return m.appendRow(c, treeFileKey(n), make([]byte, 100))
	}
	for treeDepth(t, &c.bt) < 3 {
		require.NoError(t, add())
	}
	root, err := m.page(c.bt.rootPage)
	require.NoError(t, err)
	root.header.rightChild = root.pgno
	root.header.serialize(root.data)
	m.release(root)
	for err = nil; err == nil; {
		err = add()
		require.Less(t, n, 1000, "no row has split the last leaf")
	}
	require.NotErrorIs(t, err, ErrCorrupt)
	_, _, err = c.seekEnd(nil)
	require.ErrorIs(t, err, ErrCorrupt)
	requireCacheUnpinned(t, m.tx.pager.writerCache, "after the error")
}

// The application may discard its database on ErrCorrupt or ErrPageIntegrity, so
// no method of an image returns one, whatever has happened to the image.
func TestImage_ErrorsAreItsOwn(t *testing.T) {
	tempFilesIn(t)
	for _, tc := range []struct {
		err  error
		same bool
	}{
		{ErrCorrupt, false},
		{fmt.Errorf("btree: page 7: %w", ErrPageIntegrity), false},
		{errPageCutShort, false},
		{errCksumMismatch, false},
		{os.ErrPermission, true},
		{context.Canceled, true},
	} {
		_, m := newImage(t, Options{})
		c := newNamespace(t, m, "t")
		p := m.tx.pager
		p.errCode = tc.err
		p.state.Store(int32(pagerError))
		for name, call := range map[string]func() error{
			"createTree":       func() error { _, err := m.createTree(); return err },
			"allocatePage":     func() error { _, err := m.allocatePage(); return err },
			"page":             func() error { _, err := m.page(2); return err },
			"appendCell":       func() error { return m.appendCell(c, []byte{1, 1, 'k', 'v'}) },
			"appendRow":        func() error { return m.appendRow(c, []byte("k"), []byte("v")) },
			"appendRow, chain": func() error { return m.appendRow(c, []byte("k"), make([]byte, 5000)) },
			"setMeta":          func() error { return m.setMeta(&p.header, 1, true) },
		} {
			err := call()
			require.Error(t, err, name)
			require.NotErrorIs(t, err, ErrCorrupt, name)
			require.NotErrorIs(t, err, ErrPageIntegrity, name)
			require.ErrorContains(t, err, tc.err.Error(), name)
			require.Equal(t, tc.same, errors.Is(err, tc.err), name)
		}
	}
	require.NoError(t, imageErr(nil))
}

// setMeta takes five fields and the cookie, and for a copy in place the change
// counter, and writes them to page 1 as well. What describes the file itself
// stays the image's own, and its size is valid for its own change counter.
func TestImage_SetMeta(t *testing.T) {
	tempFilesIn(t)
	main := dbHeader{
		PageSize: 512, WriteVersion: 9, ReadVersion: 9, ReservedSpace: 9, FileChangeCount: 101, DatabaseSize: 102,
		FirstFreelistPg: 103, TotalFreelistPgs: 104, SchemaCookie: 105, SchemaFormat: 5, DefaultCacheSize: 107,
		TextEncoding: 2, UserVersion: 108, AppID: 109, VersionValidFor: 110,
	}
	for _, inPlace := range []bool{true, false} {
		_, m := newImage(t, Options{SchemaFormat: 6})
		newNamespace(t, m, "t")
		want := m.tx.pager.header
		want.DatabaseSize = 2
		want.SchemaCookie = 1000
		want.DefaultCacheSize, want.TextEncoding, want.UserVersion, want.AppID = 107, 2, 108, 109
		if inPlace {
			want.FileChangeCount, want.VersionValidFor = 101, 110
		} else {
			want.VersionValidFor = want.FileChangeCount
		}
		require.NoError(t, m.setMeta(&main, 1000, inPlace))
		require.Equal(t, want, m.tx.pager.header)
		pg, err := m.page(1)
		require.NoError(t, err)
		var got dbHeader
		require.NoError(t, got.deserialize(pg.data[:dbHeaderSize]))
		m.release(pg)
		require.Equal(t, want, got)
		requireCacheUnpinned(t, m.tx.pager.writerCache, "after setMeta")
	}
}

// treeStats is what a walk over a sound tree finds.
type treeStats struct {
	pages     []uint32 // root and overflow pages included
	leaves    []uint32 // in key order
	leafUsed  float64  // share of the leaves' bytes in use, the last leaf apart
	aboveUsed float64  // the same of the level above the leaves
}

func statsOf(t testing.TB, bt *btree) (st treeStats) {
	t.Helper()
	p := bt.pager
	usable := p.usableSize()
	chain := func(pgno uint32) {
		for pgno != 0 {
			st.pages = append(st.pages, pgno)
			pg, err := bt.getPage(pgno)
			require.NoError(t, err)
			pgno = binary.BigEndian.Uint32(pg.data)
			p.releasePage(pg)
		}
	}
	var leafUsed, aboveUsed []int
	var walk func(pgno uint32)
	walk = func(pgno uint32) {
		pg, err := bt.treePage(pgno)
		require.NoError(t, err)
		st.pages = append(st.pages, pgno)
		top, err := pg.contentAreaOffset(usable)
		require.NoError(t, err)
		used := usable - top + pg.cellPointerOffset() + 2*int(pg.header.cellCount)
		var children []uint32
		for i := range int(pg.header.cellCount) {
			var c cellData
			if pg.header.isLeaf() {
				c, _, err = parseLeafCellWithSize(pg.data, int(pg.getCellOffset(i)), bt.leafLimits())
			} else {
				c, _, err = parseInteriorCell(pg.data, int(pg.getCellOffset(i)), usable)
				children = append(children, c.leftChild)
			}
			require.NoError(t, err)
			chain(c.overflowPg)
		}
		leaf, last := pg.header.isLeaf(), pg.header.rightChild
		p.releasePage(pg)
		if leaf {
			st.leaves = append(st.leaves, pgno)
			leafUsed = append(leafUsed, used)
			return
		}
		leavesBefore := len(st.leaves)
		for _, child := range append(children, last) {
			walk(child)
		}
		if len(st.leaves)-leavesBefore == len(children)+1 {
			aboveUsed = append(aboveUsed, used)
		}
	}
	walk(bt.rootPage)
	share := func(used []int) float64 {
		if len(used) < 2 {
			return 1
		}
		sum := 0
		for _, n := range used[:len(used)-1] {
			sum += n
		}
		return float64(sum) / float64((len(used)-1)*usable)
	}
	st.leafUsed, st.aboveUsed = share(leafUsed), share(aboveUsed)
	return st
}

// rowShape makes the rows of a tree. An interior page holds a key of up to
// limit bytes in full; a longer one is a long key.
type rowShape struct {
	name string
	last bool // the keys differ in their last 8 bytes only
	row  func(rnd *rand.Rand, usable, limit int) (keyLen, valueLen int)
}

var rowShapes = []rowShape{
	{"small keys", false, func(rnd *rand.Rand, _, _ int) (int, int) {
		return 1 + rnd.Intn(8), 0
	}},
	{"small keys and values", false, func(rnd *rand.Rand, usable, _ int) (int, int) {
		return 16, rnd.Intn(usable / 16)
	}},
	{"values to a page", false, func(rnd *rand.Rand, usable, _ int) (int, int) {
		return 8 + rnd.Intn(16), rnd.Intn(usable)
	}},
	// many a key lies partly in the overflow chain, and what is in the cell
	// tells it from its neighbours, or does not
	{"keys to the limit, values to 3 pages", false, func(rnd *rand.Rand, usable, limit int) (int, int) {
		return limit/2 + rnd.Intn(limit-limit/2+1), rnd.Intn(3 * usable)
	}},
	{"like keys to the limit, values to 3 pages", true, func(rnd *rand.Rand, usable, limit int) (int, int) {
		return limit - rnd.Intn(limit/4), rnd.Intn(3 * usable)
	}},
	{"3% long keys", false, func(rnd *rand.Rand, usable, limit int) (int, int) {
		if rnd.Intn(100) < 3 {
			return limit + 1 + rnd.Intn(usable), 1
		}
		return 16, 1
	}},
	{"30% long keys", false, func(rnd *rand.Rand, usable, limit int) (int, int) {
		if rnd.Intn(100) < 30 {
			return limit + 1 + rnd.Intn(usable), rnd.Intn(usable / 2)
		}
		return 16, rnd.Intn(usable / 2)
	}},
	{"keys just too long", false, func(rnd *rand.Rand, _, limit int) (int, int) {
		return limit - 1 + rnd.Intn(4), rnd.Intn(20)
	}},
	{"keys to 10000 bytes", false, func(rnd *rand.Rand, usable, _ int) (int, int) {
		return 4 + rnd.Intn(10000), rnd.Intn(3 * usable)
	}},
}

// rowsOf returns n rows of a shape in key order.
func rowsOf(rnd *rand.Rand, shape rowShape, usable, n int) []row {
	have := make(map[string]bool, n)
	rows := make([]row, 0, n)
	for len(rows) < n {
		keyLen, valueLen := shape.row(rnd, usable, maxLocalPayload(usable))
		r := row{make([]byte, keyLen), make([]byte, valueLen)}
		if shape.last {
			rnd.Read(r.key[keyLen-8:])
		} else {
			rnd.Read(r.key)
		}
		rnd.Read(r.value)
		if !have[string(r.key)] {
			have[string(r.key)] = true
			rows = append(rows, r)
		}
	}
	slices.SortFunc(rows, func(a, b row) int { return bytes.Compare(a.key, b.key) })
	return rows
}

// newTree creates a tree in a new image of a vacuum of main. The caller ends both
// with endImage.
func newTree(t testing.TB, main *DB) (*image, *appendCursor) {
	t.Helper()
	tmp, err := main.openTemp(nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tmp.Close() })
	m := beginImage(t, tmp)
	c := newNamespace(t, m, "t")
	return m, c
}

func endImage(t testing.TB, m *image) {
	t.Helper()
	require.NoError(t, m.tx.Rollback())
	require.NoError(t, m.tx.db.Close())
}

// Trees of every shape, page size and format, appended.
//
// They are sound and hold the rows. No leaf but the last is touched again. Each takes
// all that fits, so no tree of the same rows has fewer: not the one Put grows from them
// in key order. The pages above the leaves can be more in one tree, but not in all trees
// of a shape together.
//
// Dividers have different lengths. When a balance of interior pages puts a shorter one
// into the page above, that page can end up under a third full and be merged with its
// left sibling, as in SQLite in a WITHOUT ROWID table. The page it gives up is free then,
// or the next leaf takes it and is out of the file order.
func TestAppendCell_RowShapes(t *testing.T) {
	defer resetPageBufferPool()
	counts := []int{1, 60, 500, 3000}
	if testing.Short() {
		counts = []int{1, 60, 500}
	}
	appended, put := map[string]int{}, map[string]int{}
	for _, pageSize := range []uint32{512, 1024, 4096, 65536} {
		for _, format := range []uint32{5, 6} {
			t.Run(fmt.Sprintf("%d, format %d", pageSize, format), func(t *testing.T) {
				tempFilesIn(t)
				rnd := rand.New(rand.NewSource(int64(pageSize) + int64(format)))
				main, _ := openTempOf(t, Options{PageSize: pageSize, SchemaFormat: format, CacheSize: 100})
				for _, shape := range rowShapes {
					for _, n := range counts {
						if pageSize == 65536 && n > 500 {
							continue
						}
						rows := rowsOf(rnd, shape, main.pager.usableSize(), n)
						t.Run(fmt.Sprintf("%s, %d rows", shape.name, n), func(t *testing.T) {
							size, sizePut := appendTree(t, main, rows)
							appended[shape.name] += size
							put[shape.name] += sizePut
						})
					}
				}
			})
		}
	}
	for _, shape := range rowShapes {
		require.LessOrEqual(t, appended[shape.name], put[shape.name], shape.name)
	}
}

// appendTree appends a tree of rows, checks it, and returns its size and that of
// the one Put makes of them, in pages.
func appendTree(t *testing.T, main *DB, rows []row) (size, sizePut int) {
	m, c := newTree(t, main)
	p := m.tx.pager
	for _, r := range rows {
		require.NoError(t, m.appendCell(c, cellOf(t, m, r)))
	}
	requireCacheUnpinned(t, p.writerCache, "the image")
	size = int(m.size())
	sizePut, leavesPut := pagesByPut(t, main, rows)
	require.LessOrEqual(t, p.header.TotalFreelistPgs, uint32(1))
	leaves := statsOf(t, &c.bt).leaves
	require.LessOrEqual(t, len(leaves), leavesPut)
	require.LessOrEqual(t, stepsBack(leaves), 1+len(leaves)/100, "of %d leaves", len(leaves))

	db := openImage(t, m, Options{})
	tx := beginRead(t, db)
	require.NoError(t, tx.IntegrityCheck())
	requireRows(t, tx, "t", rows)
	require.NoError(t, tx.Rollback())
	require.NoError(t, db.Close())
	endImage(t, m)
	return size, sizePut
}

// stepsBack counts the pages with a smaller number than the page before.
func stepsBack(pages []uint32) (n int) {
	for i := 1; i < len(pages); i++ {
		if pages[i] < pages[i-1] {
			n++
		}
	}
	return n
}

// pagesByPut returns the pages and the leaves of the tree Put makes of rows.
func pagesByPut(t testing.TB, main *DB, rows []row) (size, leaves int) {
	t.Helper()
	m, c := newTree(t, main)
	defer endImage(t, m)
	for _, r := range rows {
		require.NoError(t, c.bt.Put(r.key, r.value))
	}
	return int(m.size()), len(statsOf(t, &c.bt).leaves)
}

// In a tree of many small rows the leaves are full to the last row that did not
// fit. The pages just above them are as a balance of ordinary writes shares them out.
func TestAppendCell_LargeTree(t *testing.T) {
	defer resetPageBufferPool()
	tempFilesIn(t)
	for _, format := range []uint32{5, 6} {
		main, m := newImage(t, Options{PageSize: 512, SchemaFormat: format, CacheSize: 100})
		c := newNamespace(t, m, "t")
		rows := rowsOf(rand.New(rand.NewSource(1)), rowShapes[1], m.tx.pager.usableSize(), 20000)
		for _, r := range rows {
			require.NoError(t, m.appendCell(c, cellOf(t, m, r)))
		}
		st := statsOf(t, &c.bt)
		require.Greater(t, len(st.leaves), 1000)
		require.GreaterOrEqual(t, st.leafUsed, 0.95)
		require.GreaterOrEqual(t, st.aboveUsed, 0.85)
		sizePut, _ := pagesByPut(t, main, rows)
		require.LessOrEqual(t, int(m.size()), sizePut)
	}
}

// A leaf takes every cell that fits, to its last byte, also in a tree of two
// levels: no leaf has room for the first cell of the next one. Every one is made by
// balance_quick, whether an interior page would hold its key in full or not.
func TestAppendCell_FullLeaves(t *testing.T) {
	defer resetPageBufferPool()
	tempFilesIn(t)
	for _, format := range []uint32{5, 6} {
		_, m := newImage(t, Options{PageSize: 512, SchemaFormat: format})
		p := m.tx.pager
		limit := maxLocalPayload(p.usableSize())
		splits, exact := 0, 0
		for i, keyLen := range []int{0, 0, 0, limit, limit + 1} {
			shape := rowShape{row: func(rnd *rand.Rand, _, limit int) (int, int) {
				if keyLen != 0 {
					return keyLen, 0
				}
				return 4 + rnd.Intn(30), rnd.Intn(60)
			}}
			rows := rowsOf(rand.New(rand.NewSource(int64(i))), shape, p.usableSize(), []int{30, 150, 5000, 200, 200}[i])
			c := newNamespace(t, m, fmt.Sprint(i))
			quick := p.balanceQuickDispatchCount.Load()
			for _, r := range rows {
				require.NoError(t, m.appendCell(c, cellOf(t, m, r)))
			}
			st := statsOf(t, &c.bt)
			require.Greater(t, len(st.leaves), 3)
			require.EqualValues(t, len(st.leaves)-1, p.balanceQuickDispatchCount.Load()-quick)
			splits += len(st.leaves) - 1
			free := 0
			for j, pgno := range st.leaves {
				pg, err := m.page(pgno)
				require.NoError(t, err)
				if j > 0 {
					_, n, err := parseLeafCellWithSize(pg.data, int(pg.getCellOffset(0)), p.leafLimits())
					require.NoError(t, err)
					require.Less(t, free, n+2, "leaf %d of tree %d", j, i)
				}
				top, err := pg.contentAreaOffset(p.usableSize())
				require.NoError(t, err)
				if free = top - pg.cellPointerOffset() - 2*int(pg.header.cellCount); free == 0 {
					exact++
				}
				m.release(pg)
			}
		}
		require.Greater(t, splits, 500)
		require.Greater(t, exact, 5)
	}
}

// divided is a divider of a tree and the two keys it stands between: the last one
// of a leaf and the first one of the next.
type divided struct{ left, divider, right []byte }

// wrong says what is wrong with a divider of a vacuum's copy. It is the key to its left
// and a zero byte, if that needs no overflow page. Otherwise it is the start of the key
// to its right and greater than the one to its left. In its page it takes the room the
// whole key would take, and it has no overflow page that it can do without.
//
// The one exception: it needs more bytes than its page would hold of the whole key,
// which has a chain, but not so many that it needs a chain itself. Then it has these.
func (d divided) wrong(usable int) string {
	if len(d.left) < maxLocalPayload(usable) {
		if !bytes.Equal(d.divider, append(slices.Clone(d.left), 0)) {
			return "is not the key to its left and a zero byte"
		}
		return ""
	}
	perPage := overflowPageUsable(usable)
	cell := func(key []byte) (local, pages int) {
		local = interiorLocalPayloadSize(len(key), usable)
		return local, (len(key) - local + perPage - 1) / perPage
	}
	local, pages := cell(d.divider)
	wholeLocal, _ := cell(d.right)
	needed := commonPrefix(d.left, d.right) + 1
	switch {
	case !bytes.HasPrefix(d.right, d.divider):
		return "is not the start of the key to its right"
	case bytes.Compare(d.left, d.divider) >= 0:
		return "is not greater than the key to its left"
	case needed > wholeLocal && needed <= maxLocalPayload(usable):
		if len(d.divider) != needed {
			return fmt.Sprintf("is not of the %d bytes it needs", needed)
		}
	case local != wholeLocal:
		return fmt.Sprintf("has %d bytes in its page, the whole key would have %d", local, wholeLocal)
	case pages != (max(needed, wholeLocal)-wholeLocal+perPage-1)/perPage:
		return fmt.Sprintf("has %d overflow pages, but needs only %d bytes", pages, needed)
	}
	return ""
}

// The divider in the copy of a vacuum is the last key on the left and a zero byte, or, if that
// needs a chain, the first key on the right without the overflow pages that the divider
// can do without. No chain is read that is not needed: with damaged ones it is the same
// divider or an error.
func TestDividerKey_Cut(t *testing.T) {
	defer resetPageBufferPool()
	tempFilesIn(t)
	for _, opts := range []Options{
		{PageSize: 512, SchemaFormat: 5},
		{PageSize: 512, SchemaFormat: 6, Checksum: true},
		{PageSize: 512, SchemaFormat: 6, Key: make([]byte, KeyLen)},
		{PageSize: 4096, SchemaFormat: 6},
	} {
		_, m := newImage(t, opts)
		bt := &newNamespace(t, m, "t").bt
		usable := bt.usablePageSize()
		lim, perPage := bt.leafLimits(), overflowPageUsable(usable)
		dividerOf := func(left, right []byte) ([]byte, error) {
			key, tail, err := bt.dividerKey(left, right)
			return slices.Concat(key, tail), err
		}
		// The part of its key that a cell holds, and whether it is all of it.
		inCell := func(cell []byte) (local []byte, whole bool) {
			local, size, err := leafLocalKey(cell, 0, lim)
			require.NoError(t, err)
			return local, size == len(local)
		}
		// An interior page holds a key of up to limit bytes whole, and of a longer
		// one least bytes or, if the rest fills overflow pages, up to limit.
		limit, least := maxLocalPayload(usable), minLocalPayload(usable)
		sizes := []int{least, limit - 1, limit, limit + 1, limit + perPage/2}
		for _, n := range []int{1, 2} {
			sizes = append(sizes, least+n*perPage-1, least+n*perPage, least+n*perPage+30, limit+n*perPage, limit+n*perPage+1)
		}
		// By how the divider is made: from a short key on the left (0), a long one and
		// a short one on the right (1), two long ones (2).
		var fromCells, fromChains [3]int
		long := make([]byte, 4*perPage)
		rand.New(rand.NewSource(1)).Read(long)
		for _, common := range slices.Concat([]int{0, least - 2, lim.maxLocal - 1, lim.maxLocal}, sizes) {
			for _, more := range []int{0, 1, 2 * perPage} { // of the last key
				for _, size := range slices.Concat(sizes, []int{common + 1, common + 2, common + perPage}) { // of the new one
					if size <= common {
						continue
					}
					for _, value := range []int{0, 100, perPage - 100, perPage} {
						last := slices.Concat(long[:common], make([]byte, more))
						key := slices.Concat(long[:common], []byte{1}, make([]byte, size-common-1))
						a, b := cellOf(t, m, row{last, make([]byte, value)}), cellOf(t, m, row{key, make([]byte, value)})
						what := fmt.Sprintf("%d bytes alike, then %d, a new key of %d, values of %d", common, more, size, value)
						divider, err := dividerOf(a, b)
						require.NoError(t, err, what)
						require.Empty(t, divided{last, divider, key}.wrong(usable), "%s: a divider of %d", what, len(divider))

						localA, wholeA := inCell(a)
						localB, wholeB := inCell(b)
						kind, inCells := 0, wholeA
						if len(last) >= limit {
							kind, inCells = 1, len(divider) <= len(localB)
							if size > limit {
								kind, inCells = 2, inCells && common < len(localB) && (common < len(localA) || wholeA)
							}
						}
						for _, cell := range []struct {
							b     []byte
							whole bool
						}{{a, wholeA}, {b, wholeB}} {
							if !cell.whole {
								clear(cell.b[len(cell.b)-overflowPtrSize:])
							}
						}
						got, err := dividerOf(a, b)
						if inCells {
							fromCells[kind]++
							require.NoError(t, err, what)
							require.True(t, bytes.Equal(divider, got), what)
						} else {
							fromChains[kind]++
							require.ErrorIs(t, err, ErrCorrupt, what)
						}
					}
				}
			}
		}
		for kind := range fromCells {
			require.Greater(t, fromCells[kind], 20, "%d", kind)
			require.Greater(t, fromChains[kind], 5, "%d", kind)
		}
	}
}

// Rows that a damaged source has out of order are copied as they were read. The
// copy does not hide it: its IntegrityCheck fails.
func TestAppendCell_RowsOutOfOrder(t *testing.T) {
	defer resetPageBufferPool()
	tempFilesIn(t)
	const n = 200
	long := make([]byte, 2000)
	for name, key := range map[string]func(i int) []byte{
		"descending":                 func(i int) []byte { return treeFileKey(n - i) },
		"descending in the chain":    func(i int) []byte { return append(slices.Clone(long), treeFileKey(n-i)...) },
		"one key":                    func(int) []byte { return []byte("key") },
		"one long key":               func(int) []byte { return long },
		"each begins as the last":    func(i int) []byte { return long[:n-i] },
		"each begins as a long last": func(i int) []byte { return long[:10*(n-i)] },
		"two halves":                 func(i int) []byte { return treeFileKey((i + n/2) % n) },
	} {
		for _, format := range []uint32{5, 6} {
			t.Run(fmt.Sprintf("%s, format %d", name, format), func(t *testing.T) {
				_, m := newImage(t, Options{PageSize: 512, SchemaFormat: format})
				c := newNamespace(t, m, "t")
				for i := range n {
					require.NoError(t, m.appendCell(c, cellOf(t, m, row{key(i), fmt.Append(nil, i)})))
				}
				tx := beginRead(t, openImage(t, m, Options{}))
				require.Error(t, tx.IntegrityCheck())
				ns, err := tx.GetNamespace("t")
				require.NoError(t, err)
				require.Greater(t, len(statsOf(t, treeOf(tx, ns)).leaves), 3)
				cur := tx.NewCursor(ns)
				defer cur.Close()
				require.NoError(t, cur.First())
				for i := range n {
					require.True(t, cur.Valid())
					got, err := cur.Key()
					require.NoError(t, err)
					require.True(t, bytes.Equal(key(i), got), "row %d", i)
					value, err := cur.Value()
					require.NoError(t, err)
					require.Equal(t, fmt.Sprint(i), string(value))
					require.NoError(t, cur.Next())
				}
				require.False(t, cur.Valid())
			})
		}
	}
}

// checksumFile makes a database file with checksums, of n rows in namespace
// "t", and returns its path. Every page is in the file, none in the log.
func checksumFile(t testing.TB, n int) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "main.db")
	db, err := testOpen(t, path, Options{Checksum: true})
	require.NoError(t, err)
	tx, err := db.BeginWrite()
	require.NoError(t, err)
	ns, err := tx.CreateNamespace("t")
	require.NoError(t, err)
	for i := range n {
		require.NoError(t, tx.Put(ns, treeFileKey(i), make([]byte, 40)))
	}
	require.NoError(t, tx.Commit())
	require.NoError(t, db.Close())
	return path
}

// A page with a wrong checksum, in the file or in the log, which every other read
// serves with verification off, the caches that hold it already included, is refused
// by a source view of a read and of a write transaction, and reported: page 1 as any
// other, and also when the view's cache is full.
func TestSourceView_VerifiesEveryPage(t *testing.T) {
	for _, inLog := range []bool{false, true} {
		t.Run(fmt.Sprintf("in the log %v", inLog), func(t *testing.T) {
			path := checksumFile(t, 10)
			reported := 0
			db, err := Open(path, Options{Checksum: true, OnIntegrityError: func(uint32, error) { reported++ }})
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, db.Close()) })
			db.CksumCodec().SetVerify(false)
			// in the free space of page 1, the names' root, and of page 2, the root of "t"
			file, first, next, n := path, 2000, 4096, 2
			if inLog { // or of every page there
				tx := beginWrite(t, db)
				ns, err := tx.GetNamespace("t")
				require.NoError(t, err)
				require.NoError(t, tx.Put(ns, treeFileKey(10), make([]byte, 40)))
				_, err = tx.CreateNamespace("u") // writes page 1
				require.NoError(t, err)
				require.NoError(t, tx.Commit())
				file, first, next = path+"-wal", walHeaderSize+walFrameSize+2000, walFrameSize+4096
				n = int(db.pager.wal.nFrame.Load())
			}
			for i := range n {
				overwrite(t, file, int64(first+i*next), 1)
			}

			rtx := beginRead(t, db)
			wtx := beginWrite(t, db)
			for _, tx := range []*ReadTx{rtx, &wtx.ReadTx} {
				for _, full := range []bool{false, true} {
					ns, err := tx.GetNamespace("t")
					require.NoError(t, err)
					_, err = tx.Get(ns, treeFileKey(1))
					require.NoError(t, err)

					reported = 0
					view, release := tx.sourceView()
					if full {
						view.cache.maxPages = 0
					}
					_, err = view.GetNamespace("t")
					require.ErrorIs(t, err, ErrPageIntegrity)
					_, err = view.Get(ns, treeFileKey(1))
					require.ErrorIs(t, err, ErrPageIntegrity)
					require.Equal(t, 2, reported)
					requireCacheUnpinned(t, view.cache, "the view")
					release()
					release()

					_, err = tx.Get(ns, treeFileKey(1))
					require.NoError(t, err)
				}
			}
		})
	}
}

func noPoll() error { return nil }

// A row whose cell or overflow chain is damaged is not copied, nor is one that
// declares more than the whole database. A chain that runs in a circle is no such
// row: the length of the payload says how much of it is read, for the copy as for
// every read of the row.
func TestRowTransfer_CorruptSource(t *testing.T) {
	tempFilesIn(t)
	db, tmp := openTempOf(t, Options{PageSize: 512, Checksum: true})
	t.Cleanup(resetPageBufferPool)
	tx, err := db.BeginWrite()
	require.NoError(t, err)
	ns, err := tx.CreateNamespace("t")
	require.NoError(t, err)
	long := bytes.Repeat([]byte("0123456789"), 200) // four overflow pages
	require.NoError(t, tx.Put(ns, []byte("a"), []byte("the cell at the end of the page")))
	require.NoError(t, tx.Put(ns, []byte("b"), long))
	require.NoError(t, tx.Put(ns, bytes.Repeat([]byte("c"), 2000), nil))
	require.NoError(t, tx.Commit())
	rtx := beginRead(t, db)
	usable, lim := db.pager.usableSize(), db.pager.leafLimits()
	inFile := int(db.pager.dbSize.Load()) * 512
	const inValue, inKey = 1, 2 // the rows with a chain, in which part of them

	// the number of the last page of the chain, whose own next page is not read
	next := func(pgno uint32) func(pages []*page) {
		return func(pages []*page) { binary.BigEndian.PutUint32(pages[3].data, pgno) }
	}
	// A circle of the row's overflow pages, and a payload that goes round it until
	// it is as long as the database is large, or one page longer. The local part
	// of the cell stays as it is.
	circle := func(row int, over bool) func(pages []*page) {
		return func(pages []*page) {
			root := pages[0]
			off := int(root.getCellOffset(row))
			keyLen, n := getVarint(root.data[off:])
			valueLen, _ := getVarint(root.data[off+n:])
			declared := keyLen
			if row == inValue {
				declared, off = valueLen, off+n
			}
			perPage := overflowPageUsable(usable)
			rounds := (inFile - int(keyLen+valueLen)) / perPage
			if over {
				rounds++
			}
			require.Equal(t, 2, putVarint(root.data[off:], declared+uint64(rounds*perPage)))
			binary.BigEndian.PutUint32(pages[4].data, pages[1].pgno)
		}
	}
	for _, tc := range []struct {
		name   string
		row    int
		damage func(pages []*page) // the root and the row's overflow pages
		ok     bool
	}{
		{"sound value", inValue, func([]*page) {}, true},
		{"sound key", inKey, func([]*page) {}, true},
		{"chain ends early", inValue, next(0), false},
		{"next page is page 1", inValue, next(1), false},
		{"next page out of range", inValue, next(1 << 20), false},
		{"next page just out of range", inValue, next(db.pager.dbSize.Load() + 1), false},
		{"last pages in a circle", inValue, func(pages []*page) { next(pages[1].pgno)(pages) }, true},
		{"value as large as the database", inValue, circle(inValue, false), true},
		{"value larger than the database", inValue, circle(inValue, true), false},
		{"key as large as the database", inKey, circle(inKey, false), true},
		{"key larger than the database", inKey, circle(inKey, true), false},
		{"first page out of range", inValue, func(pages []*page) {
			root := pages[0]
			c, n, err := parseLeafCellWithSize(root.data, int(root.getCellOffset(inValue)), lim)
			require.NoError(t, err)
			require.Equal(t, pages[1].pgno, c.overflowPg)
			binary.BigEndian.PutUint32(root.data[int(root.getCellOffset(inValue))+n-4:], 1<<20)
		}, false},
		{"cell into the reserved bytes", 0, func(pages []*page) {
			root := pages[0]
			off := int(root.getCellOffset(0))
			root.data[off+1]++ // the length of the value
			// Without limits the parser takes the cell to the end of the page.
			_, n, err := parseLeafCellWithSize(root.data, off, payloadLimits{})
			require.NoError(t, err)
			require.Equal(t, usable+1, off+n)
		}, false},
		{"cell offset past the page", 0, func(pages []*page) {
			binary.BigEndian.PutUint16(pages[0].data[pages[0].cellPointerOffset():], 600)
		}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := beginImage(t, tmp)
			defer func() { require.NoError(t, m.tx.Rollback()) }()
			end := newNamespace(t, m, "t")
			size := m.size()

			view, release := rtx.sourceView()
			defer release()
			// the pages of the view's own cache, which take the damage
			root, err := view.txGetPage(ns.rootPage)
			require.NoError(t, err)
			pages := []*page{root}
			c, _, err := parseLeafCellWithSize(root.data, int(root.getCellOffset(tc.row)), lim)
			require.NoError(t, err)
			for pgno := c.overflowPg; pgno != 0; {
				pg, err := db.pager.getPageReader(pgno, view.walMaxFrame, view.cache)
				require.NoError(t, err)
				pages = append(pages, pg)
				pgno = binary.BigEndian.Uint32(pg.data)
			}
			if tc.row != 0 {
				require.Len(t, pages, 5)
			}
			tc.damage(pages)
			for _, pg := range pages {
				db.pager.releasePage(pg)
			}

			cur := view.NewCursor(ns)
			defer cur.Close()
			require.NoError(t, cur.First())
			cur.stack[0].cellIdx = tc.row
			tr := rowTransfer{m: m, poll: noPoll, cell: []byte("what an earlier row left")}
			cell, err := tr.row(cur)
			requireCacheUnpinned(t, tmp.pager.writerCache, "the image")
			if !tc.ok {
				require.ErrorIs(t, err, ErrCorrupt)
				if strings.HasSuffix(tc.name, "larger than the database") {
					require.Equal(t, size, m.size(), "pages were allocated")
				}
				return
			}
			require.NoError(t, err)
			require.NoError(t, m.appendCell(end, cell))
			got := m.tx.NewCursor(&Namespace{rootPage: end.bt.rootPage})
			defer got.Close()
			require.NoError(t, got.First())
			for name, read := range map[string]func(*Cursor) ([]byte, error){"key": (*Cursor).Key, "value": (*Cursor).Value} {
				w, err := read(cur)
				require.NoError(t, err)
				g, err := read(got)
				require.NoError(t, err)
				require.True(t, bytes.Equal(w, g), name)
			}
		})
	}
}

// Another process can have committed pages that this handle has not taken in yet
// and a reader's snapshot has. Its source view is as large as the snapshot.
func TestSourceView_KeepsTheSnapshotsSize(t *testing.T) {
	db, err := testOpen(t, checksumFile(t, 1000), Options{Checksum: true})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	tx := beginRead(t, db)
	size, err := tx.DatabaseSize()
	require.NoError(t, err)
	defer db.pager.dbSize.Store(db.pager.dbSize.Swap(2))

	view, release := tx.sourceView()
	defer release()
	got, err := view.DatabaseSize()
	require.NoError(t, err)
	require.Equal(t, size, got)
	ns, err := view.GetNamespace("t")
	require.NoError(t, err)
	n, err := view.Count(ns)
	require.NoError(t, err)
	require.Equal(t, 1000, n)
}

// The size that bounds a row is the snapshot's too. After another process's vacuum
// the live one can be smaller than a row a reader still has.
func TestRowTransfer_LargerThanTheLiveSize(t *testing.T) {
	tempFilesIn(t)
	want := []row{{key: []byte("a"), value: bytes.Repeat([]byte("v"), 20000)}}
	db := treesFile(t, Options{DisableAutoCheckpoint: true}, []string{"t"}, [][]row{want})
	tx := beginRead(t, db)
	defer db.pager.dbSize.Store(db.pager.dbSize.Swap(2))
	m, err := buildOf(t, tx, nil, noTempPoll)
	require.NoError(t, err)
	requireRows(t, &m.tx.ReadTx, "t", want)
}

// What is committed between the begin of a read and its source view, or while the
// view is used, is not in the view: it ends in the log where the transaction does.
func TestSourceView_KeepsTheSnapshotsEnd(t *testing.T) {
	db, err := testOpen(t, filepath.Join(t.TempDir(), "main.db"), Options{DisableAutoCheckpoint: true})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	want := commitVersion(t, db, 1, 500)
	tx := beginRead(t, db)
	size := db.pager.dbSize.Load()
	commitVersion(t, db, 2, 1000)
	view, release := tx.sourceView()
	defer release()
	requireRows(t, view, "t", want)
	commitVersion(t, db, 3, 2000)
	got, err := view.DatabaseSize()
	require.NoError(t, err)
	require.Equal(t, size, got)
	m, err := buildOf(t, tx, nil, noTempPoll)
	require.NoError(t, err)
	requireRows(t, &m.tx.ReadTx, "t", want)
}
