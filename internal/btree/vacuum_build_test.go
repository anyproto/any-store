//go:build !(js && wasm)

package btree

// The image a vacuum builds of a whole database: which trees it has and where,
// and what becomes of damage in the source, in the temporary file and of a build
// that stops.

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// buildOf builds an image of tx's snapshot in a new temporary database, which
// the test closes, as a vacuum does.
func buildOf(t testing.TB, tx *ReadTx, rec *VacuumRecord, poll func(tmp *DB) error) (*image, error) {
	t.Helper()
	tmp, err := tx.db.openTemp(nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tmp.Close() })
	m := beginImage(t, tmp)
	view, release := tx.sourceView()
	defer release()
	err = buildImage(m, view, rec, func() error { return poll(tmp) })
	requireCacheUnpinned(t, view.cache, "the source view")
	requireCacheUnpinned(t, tmp.pager.writerCache, "the image")
	return m, err
}

func noTempPoll(*DB) error { return nil }

// treesFile makes a database of the given trees, whose rows are put in random
// order and in turn, so that their pages are mixed.
func treesFile(t testing.TB, opts Options, names []string, trees [][]row) *DB {
	t.Helper()
	db, err := testOpen(t, filepath.Join(t.TempDir(), "main.db"), opts)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	tx, err := db.BeginWrite()
	require.NoError(t, err)
	type put struct {
		ns *Namespace
		r  row
	}
	var puts []put
	for i, name := range names {
		ns, err := tx.CreateNamespace(name)
		require.NoError(t, err)
		for _, r := range trees[i] {
			puts = append(puts, put{ns, r})
		}
	}
	rnd := rand.New(rand.NewSource(1))
	rnd.Shuffle(len(puts), func(i, j int) { puts[i], puts[j] = puts[j], puts[i] })
	for _, p := range puts {
		require.NoError(t, tx.Put(p.ns, p.r.key, p.r.value))
	}
	require.NoError(t, tx.Commit())
	return db
}

func shapeNamed(t testing.TB, name string) rowShape {
	t.Helper()
	i := slices.IndexFunc(rowShapes, func(s rowShape) bool { return s.name == name })
	require.GreaterOrEqual(t, i, 0, name)
	return rowShapes[i]
}

// The roots come first. Apart from its root a tree is one run of pages behind the
// trees before it, its overflow pages among them, with the leaves in key order. A
// balance can free a page of some trees with long keys, though of none here
// (TestAppendCell_RowShapes).
func TestBuildImage_Layout(t *testing.T) {
	defer resetPageBufferPool()
	tempFilesIn(t)
	for _, opts := range []Options{
		{PageSize: 1024, SchemaFormat: 5, CacheSize: 100},
		{PageSize: 1024, SchemaFormat: 6, CacheSize: 100, Checksum: true},
		{PageSize: 4096, SchemaFormat: 6, CacheSize: 100},
	} {
		t.Run(fmt.Sprintf("%d-byte pages, format %d", opts.PageSize, opts.SchemaFormat), func(t *testing.T) {
			usable := int(opts.PageSize)
			if opts.Checksum {
				usable -= cksumOverhead
			}
			rnd := rand.New(rand.NewSource(1))
			shapes := []rowShape{
				shapeNamed(t, "keys to 10000 bytes"),
				shapeNamed(t, "small keys"),
				shapeNamed(t, "30% long keys"),
				shapeNamed(t, "values to a page"),
				shapeNamed(t, "like keys to the limit, values to 3 pages"),
			}
			var names []string
			var trees [][]row
			for i, shape := range shapes {
				names = append(names, string(rune('e'-i)))
				trees = append(trees, rowsOf(rnd, shape, usable, 700))
			}
			db := treesFile(t, opts, names, trees)
			m, err := buildOf(t, beginRead(t, db), nil, noTempPoll)
			require.NoError(t, err)
			require.Less(t, m.size(), db.pager.dbSize.Load())

			out := openImage(t, m, Options{Checksum: opts.Checksum})
			tx := beginRead(t, out)
			require.NoError(t, tx.IntegrityCheck())
			for i, name := range names {
				requireRows(t, tx, name, trees[i])
			}
			requireInOnePiece(t, tx, names)
		})
	}
}

// requireInOnePiece requires the roots of the trees names, in this order, to be
// the first pages of the snapshot, and the rest of each tree one run of pages, one
// behind the other to the end of the database, with the leaves in key order.
func requireInOnePiece(t testing.TB, tx *ReadTx, names []string) {
	t.Helper()
	last := uint32(len(names) + 1) // page of the trees before
	for i, name := range names {
		ns, err := tx.GetNamespace(name)
		require.NoError(t, err)
		require.EqualValues(t, i+2, ns.rootPage)
		st := statsOf(t, treeOf(tx, ns))
		require.True(t, slices.IsSorted(st.leaves), "%s: the leaves are not in file order", name)
		pages := slices.DeleteFunc(st.pages, func(pgno uint32) bool { return pgno == ns.rootPage })
		slices.Sort(pages)
		for _, pgno := range pages {
			last++
			require.Equal(t, last, pgno, name)
		}
	}
	size, err := tx.DatabaseSize()
	require.NoError(t, err)
	require.Equal(t, size, last, "pages behind the last tree")
}

// A full leaf of the copy stays as it is, so the chains of its rows and dividers stay
// too. In these trees a balance of leaves would free some of them, and a second tree
// would have its first pages there. The interior pages of these free none either.
func TestBuildImage_NoFreePages(t *testing.T) {
	defer resetPageBufferPool()
	tempFilesIn(t)
	for _, tc := range []struct {
		pageSize, format uint32
		shape            string
		rows             int
		seed             int64
	}{
		{512, 5, "keys to 10000 bytes", 200, 2},
		{512, 6, "keys to 10000 bytes", 500, 0},
		{4096, 5, "keys just too long", 60, 3},
	} {
		for _, names := range [][]string{{"long"}, {"long", "short"}} {
			t.Run(fmt.Sprintf("%s, %d-byte pages, format %d, %d trees", tc.shape, tc.pageSize, tc.format, len(names)), func(t *testing.T) {
				resetPageBufferPool()
				long := rowsOf(rand.New(rand.NewSource(tc.seed)), shapeNamed(t, tc.shape), int(tc.pageSize), tc.rows)
				short := rowsOf(rand.New(rand.NewSource(1)), shapeNamed(t, "small keys and values"), int(tc.pageSize), 1000)
				trees := [][]row{long, short}[:len(names)]
				db := treesFile(t, Options{PageSize: tc.pageSize, SchemaFormat: tc.format}, names, trees)
				m, err := buildOf(t, beginRead(t, db), nil, noTempPoll)
				require.NoError(t, err)
				require.Zero(t, m.tx.pager.header.TotalFreelistPgs)
				tx := beginRead(t, openImage(t, m, Options{}))
				require.NoError(t, tx.IntegrityCheck())
				for i, name := range names {
					requireRows(t, tx, name, trees[i])
				}
				requireInOnePiece(t, tx, names)
			})
		}
	}
}

// neighbourKeys make n keys of a tree, by what tells a key from the one before
// it. usable is that of a page; the longest keys take a few.
var neighbourKeys = []struct {
	name string
	keys func(rnd *rand.Rand, usable, n int) [][]byte
}{
	{"the part on the page", func(rnd *rand.Rand, _, n int) (keys [][]byte) {
		for range n {
			keys = append(keys, randomBytes(rnd, 8+rnd.Intn(40)))
		}
		return keys
	}},
	{"the overflow chain only", func(rnd *rand.Rand, usable, n int) (keys [][]byte) {
		start := randomBytes(rnd, usable+50)
		for range n {
			keys = append(keys, slices.Concat(start, randomBytes(rnd, 8+rnd.Intn(100))))
		}
		return keys
	}},
	{"the last byte only", func(rnd *rand.Rand, usable, n int) (keys [][]byte) {
		var start []byte
		for i := range n {
			if i%20 == 0 {
				start = randomBytes(rnd, 8+rnd.Intn(2*usable))
			}
			keys = append(keys, slices.Concat(start, []byte{byte(i % 20)}))
		}
		return keys
	}},
	{"more bytes at the end", func(rnd *rand.Rand, usable, n int) (keys [][]byte) {
		long, size := randomBytes(rnd, 10*usable+n), 0
		for range n {
			size += 1 + rnd.Intn(10*usable/n)
			keys = append(keys, long[:size])
		}
		return keys
	}},
	{"any byte", func(rnd *rand.Rand, usable, n int) (keys [][]byte) {
		key := make([]byte, 2*usable)
		for range n {
			at := rnd.Intn(len(key))
			for at > 0 && key[at] == 255 {
				at--
			}
			key[at]++
			clear(key[at+1:])
			keys = append(keys, slices.Clone(key[:max(at+1, 8)+rnd.Intn(8)]))
		}
		return keys
	}},
}

// The planner's estimate of a range takes the children of an interior page for
// equally large (Cursor.keyRank). Here one key of eleven begins like the others of
// its group, and the range asked for is that group. If its dividers took more room
// than the rest, or less, there would be fewer or more of them on a page, and the
// estimate would be wrong again at every level.
func TestBuildImage_RangeFraction(t *testing.T) {
	defer resetPageBufferPool()
	tempFilesIn(t)
	for _, tc := range []struct {
		pageSize           uint32
		size, alike, other int // of the group's keys, and the size of the rest
		rows               int
		bound              float64
	}{
		// 512-byte pages hold 102 bytes of a key without a chain, and 39 to 102 of one
		// with a chain: 92 of 600 bytes
		{512, 30, 20, 30, 5500, 0.02},
		{512, 95, 85, 95, 5500, 0.02},
		{512, 90, 80, 600, 5500, 0.04}, // with keys of two sizes the source is off by 0.06
		{512, 150, 130, 150, 5500, 0.02},
		{512, 700, 600, 700, 5500, 0.02}, // the start that is alike would have another share in its page
		{4096, 950, 900, 950, 11000, 0.02},
	} {
		t.Run(fmt.Sprintf("%d-byte pages, keys of %d bytes, %d alike, beside keys of %d", tc.pageSize, tc.size, tc.alike, tc.other), func(t *testing.T) {
			rnd := rand.New(rand.NewSource(1))
			start := slices.Concat([]byte("a"), randomBytes(rnd, tc.alike-1))
			rows := make([]row, tc.rows)
			for i := range rows {
				if i%11 == 0 {
					rows[i].key = slices.Concat(start, randomBytes(rnd, tc.size-tc.alike))
				} else {
					rows[i].key = slices.Concat([]byte("b"), randomBytes(rnd, tc.other-1))
				}
			}
			db := treesFile(t, Options{PageSize: tc.pageSize}, []string{"t"}, [][]row{rows})
			m, err := buildOf(t, beginRead(t, db), nil, noTempPoll)
			require.NoError(t, err)
			tx := beginRead(t, openImage(t, m, Options{}))
			ns, err := tx.GetNamespace("t")
			require.NoError(t, err)
			cur := tx.NewCursor(ns)
			defer cur.Close()
			got, err := cur.RangeFraction([]byte("a"), []byte("b"))
			require.NoError(t, err)
			t.Logf("%.3f", got)
			require.InDelta(t, 1./11, got, tc.bound)
		})
	}
}

// The newest rows of a tree are not taken for many times what they are, as they would be
// if the last interior page of a level had one child beside full pages.
func TestBuildImage_NewestRows(t *testing.T) {
	defer resetPageBufferPool()
	tempFilesIn(t)
	for _, size := range []int{24, 150, 300} {
		t.Run(fmt.Sprintf("keys of %d bytes", size), func(t *testing.T) {
			var highest float64
			for n := 5000; n < 47000; n += 3500 {
				rnd := rand.New(rand.NewSource(int64(n)))
				main, m := newImage(t, Options{InMemory: true})
				c := newNamespace(t, m, "t")
				keys := make([][]byte, n)
				for i := range keys {
					keys[i] = slices.Concat(treeFileKey(i), randomBytes(rnd, size))[:size]
					require.NoError(t, m.appendRow(c, keys[i], nil))
				}
				cur := m.tx.NewCursor(&Namespace{rootPage: c.bt.rootPage})
				got, err := cur.RangeFraction(keys[n-n/100], nil)
				require.NoError(t, err)
				highest = max(highest, got*100)
				cur.Close()
				endImage(t, m)
				require.NoError(t, main.Close())
			}
			t.Logf("at the most %.1f times what is true", highest)
			require.Less(t, highest, 3.)
		})
	}
}

func randomBytes(rnd *rand.Rand, n int) []byte {
	b := make([]byte, n)
	rnd.Read(b)
	return b
}

// dividersOf returns the dividers of all levels of a tree, in key order.
func dividersOf(t testing.TB, bt *btree) (dividers []divided) {
	t.Helper()
	p := bt.pager
	var last []byte // key of the leaves so far
	var walk func(pgno uint32)
	walk = func(pgno uint32) {
		pg, err := bt.treePage(pgno)
		require.NoError(t, err)
		defer p.releasePage(pg)
		n := int(pg.header.cellCount)
		if pg.header.isLeaf() {
			key := func(i int) []byte {
				key, err := leafFullKey(pg.data, int(pg.getCellOffset(i)), bt.leafLimits(), p, bt.walMaxFrame, bt.cache)
				require.NoError(t, err)
				return bytes.Clone(key)
			}
			if len(dividers) > 0 {
				dividers[len(dividers)-1].right = key(0)
			}
			last = key(n - 1)
			return
		}
		for i := range n {
			key, child, err := bt.interiorCellFullKey(pg.data, int(pg.getCellOffset(i)), bt.usablePageSize())
			require.NoError(t, err)
			walk(child)
			dividers = append(dividers, divided{left: last, divider: bytes.Clone(key)})
		}
		walk(pg.header.rightChild)
	}
	walk(bt.rootPage)
	return dividers
}

// A divider of the copy is the last key on its left and a zero byte, as in any tree.
// Where that needs an overflow chain it is the first key on its right, without the
// pages of its chain that it can do without. The copy can be written on like any other
// tree.
func TestBuildImage_Dividers(t *testing.T) {
	defer resetPageBufferPool()
	tempFilesIn(t)
	for _, opts := range []Options{
		{PageSize: 512, SchemaFormat: 5},
		{PageSize: 512, SchemaFormat: 5, Checksum: true},
		{PageSize: 512, SchemaFormat: 6},
		{PageSize: 512, SchemaFormat: 6, Checksum: true, CacheSize: 10}, // most keys are read back from the file
		{PageSize: 4096, SchemaFormat: 5},
		{PageSize: 4096, SchemaFormat: 5, Checksum: true},
		{PageSize: 4096, SchemaFormat: 6},
		{PageSize: 4096, SchemaFormat: 6, Checksum: true},
		{PageSize: 65536, SchemaFormat: 5},
		{PageSize: 65536, SchemaFormat: 5, Checksum: true},
		{PageSize: 65536, SchemaFormat: 6},
		{PageSize: 65536, SchemaFormat: 6, Checksum: true},
	} {
		t.Run(fmt.Sprintf("%d, format %d, checksum %v", opts.PageSize, opts.SchemaFormat, opts.Checksum), func(t *testing.T) {
			resetPageBufferPool()
			rnd := rand.New(rand.NewSource(1))
			usable, n := int(opts.PageSize), 400
			if opts.PageSize == 65536 {
				n = 100
			}
			value := func() []byte { return randomBytes(rnd, rnd.Intn(usable/4)) }
			// Every other row is in the source, the rest is written later.
			var names []string
			var all, trees [][]row
			for _, tree := range neighbourKeys {
				rows, in := []row(nil), []row(nil)
				for _, key := range tree.keys(rnd, usable, n) {
					rows = append(rows, row{key, value()})
				}
				slices.SortFunc(rows, func(a, b row) int { return bytes.Compare(a.key, b.key) })
				for i := 0; i < n; i += 2 {
					in = append(in, rows[i])
				}
				names, all, trees = append(names, tree.name), append(all, rows), append(trees, in)
			}
			db := treesFile(t, opts, names, trees)
			m, err := buildOf(t, beginRead(t, db), nil, noTempPoll)
			require.NoError(t, err)
			require.Zero(t, m.tx.pager.header.TotalFreelistPgs)
			if opts.CacheSize != 0 {
				require.NotNil(t, m.tx.pager.temp.file, "no page was spilled")
			}
			out := openImage(t, m, Options{Checksum: opts.Checksum})
			require.NoError(t, m.tx.Rollback())
			tx := beginRead(t, out)
			require.NoError(t, tx.IntegrityCheck())
			requireInOnePiece(t, tx, names)
			cut := 0 // dividers that are not whole keys
			for i, name := range names {
				requireRows(t, tx, name, trees[i])
				ns, err := tx.GetNamespace(name)
				require.NoError(t, err)
				dividers := dividersOf(t, treeOf(tx, ns))
				require.Greater(t, len(dividers), 2, name)
				for j, d := range dividers {
					require.Empty(t, d.wrong(out.pager.usableSize()), "%s: divider %d of %d bytes, between keys of %d and %d",
						name, j, len(d.divider), len(d.left), len(d.right))
					if len(d.divider) < len(d.right) {
						cut++
					}
				}
			}
			require.NotZero(t, cut)
			require.NoError(t, tx.Rollback())

			held := make([][]bool, len(names))
			for i := range names {
				held[i] = make([]bool, n)
				for j := 0; j < n; j += 2 {
					held[i][j] = true
				}
			}
			for range 3 {
				wtx := beginWrite(t, out)
				for i, name := range names {
					ns, err := wtx.GetNamespace(name)
					require.NoError(t, err)
					for _, j := range rnd.Perm(n) {
						switch r := &all[i][j]; rnd.Intn(3) {
						case 0:
							if held[i][j] {
								require.NoError(t, wtx.Delete(ns, r.key))
							}
							held[i][j] = false
						case 1:
							r.value = value()
							require.NoError(t, wtx.Put(ns, r.key, r.value))
							held[i][j] = true
						}
					}
				}
				require.NoError(t, wtx.Commit())
				tx := beginRead(t, out)
				require.NoError(t, tx.IntegrityCheck())
				for i, name := range names {
					var rows []row
					for j, r := range all[i] {
						if held[i][j] {
							rows = append(rows, r)
						}
					}
					requireRows(t, tx, name, rows)
				}
				require.NoError(t, tx.Rollback())
			}
		})
	}
}

// The roots keep the order they had, whatever the names and wherever a dropped
// namespace has left a hole; the first is on page 2. A second build changes
// nothing.
func TestBuildImage_RootOrder(t *testing.T) {
	defer resetPageBufferPool()
	tempFilesIn(t)
	db, err := testOpen(t, filepath.Join(t.TempDir(), "main.db"), Options{PageSize: 512})
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	tx, err := db.BeginWrite()
	require.NoError(t, err)
	names := make([]string, 500)
	for i := range names {
		names[i] = fmt.Sprintf("name %d", i)
	}
	rnd := rand.New(rand.NewSource(1))
	rnd.Shuffle(len(names), func(i, j int) { names[i], names[j] = names[j], names[i] })
	for i, name := range names {
		ns, err := tx.CreateNamespace(name)
		require.NoError(t, err)
		require.NoError(t, tx.Put(ns, []byte("k"), []byte(name)))
		if i == 0 {
			require.EqualValues(t, 2, ns.rootPage)
		} else if i%7 == 0 {
			require.NoError(t, tx.DeleteNamespace(names[i-1]))
			names[i-1] = ""
		}
	}
	require.NoError(t, tx.Commit())
	names = slices.DeleteFunc(names, func(name string) bool { return name == "" })

	rootsOf := func(tx *ReadTx) map[string]uint32 {
		roots := map[string]uint32{}
		for _, name := range names {
			ns, err := tx.GetNamespace(name)
			require.NoError(t, err)
			value, err := tx.Get(ns, []byte("k"))
			require.NoError(t, err)
			require.Equal(t, name, string(value))
			roots[name] = ns.rootPage
		}
		return roots
	}
	source := beginRead(t, db)
	old := rootsOf(source)
	slices.SortFunc(names, func(a, b string) int { return int(old[a]) - int(old[b]) })
	var before map[string]uint32
	for range 2 {
		m, err := buildOf(t, source, nil, noTempPoll)
		require.NoError(t, err)
		source = beginRead(t, openImage(t, m, Options{}))
		require.NoError(t, source.IntegrityCheck())
		roots := rootsOf(source)
		require.EqualValues(t, 2, roots[names[0]])
		for i := 1; i < len(names); i++ {
			require.Greater(t, roots[names[i]], roots[names[i-1]])
		}
		list, err := source.db.ListNamespaces()
		require.NoError(t, err)
		require.Len(t, list, len(names))
		if before != nil {
			require.Equal(t, before, roots)
		}
		before = roots
	}
}

// namedTrees makes a database of n trees with names of 5 to longest bytes, made in
// random order. Some were dropped and made again, or replaced by others, so that the
// order of the roots is not that of their creation. One tree in ten has a few rows. It
// returns the names in the order of the roots.
func namedTrees(t testing.TB, opts Options, n, longest int) (*DB, []string) {
	t.Helper()
	opts.NoCommitSync = true
	db := treesFile(t, opts, nil, nil)
	tx := beginWrite(t, db)
	rnd := rand.New(rand.NewSource(int64(n + longest)))
	roots := map[string]uint32{}
	create := func(name string) {
		ns, err := tx.CreateNamespace(name)
		require.NoError(t, err)
		roots[name] = ns.rootPage
		if rnd.Intn(10) == 0 {
			for i := range 1 + rnd.Intn(5) {
				require.NoError(t, tx.Put(ns, treeFileKey(i), randomBytes(rnd, rnd.Intn(300))))
			}
		}
	}
	name := func() string { return string(randomBytes(rnd, 5+rnd.Intn(longest-4))) }
	for len(roots) < n {
		create(name())
	}
	for _, old := range slices.Sorted(maps.Keys(roots))[:n/3] {
		require.NoError(t, tx.DeleteNamespace(old))
		delete(roots, old)
		if rnd.Intn(2) == 0 {
			old = name()
		}
		create(old)
	}
	require.NoError(t, tx.Commit())
	names := slices.Collect(maps.Keys(roots))
	slices.SortFunc(names, func(a, b string) int { return cmp.Compare(roots[a], roots[b]) })
	return db, names
}

// The roots of a copy are its first pages, in the order of the old ones, whatever
// the names are. The names are behind them in one piece, and the trees behind that.
// So a copy of the copy is the same, to the byte, and so is the one after it. With
// long names a few leaves can be out of the file order.
func TestBuildImage_Again(t *testing.T) {
	defer resetPageBufferPool()
	tempFilesIn(t)
	for _, tc := range []struct {
		pageSize, format uint32
		trees, longest   int // names of up to so many bytes
		levels           int // of the tree of the names
	}{
		{512, 5, 300, 255, 3},
		{512, 6, 300, 255, 4},
		{512, 6, 1000, 60, 3},
		{512, 6, 1000, 1500, 5},
		{4096, 5, 2000, 255, 3},
		{4096, 6, 2000, 255, 3},
		{4096, 6, 2000, 30, 2},
		{4096, 6, 300, 1500, 4},
		{4096, 6, 1000, 1500, 4},
	} {
		t.Run(fmt.Sprintf("%d-byte pages, format %d, %d names to %d bytes", tc.pageSize, tc.format, tc.trees, tc.longest), func(t *testing.T) {
			resetPageBufferPool()
			db, names := namedTrees(t, Options{PageSize: tc.pageSize, SchemaFormat: tc.format}, tc.trees, tc.longest)
			source := beginRead(t, db)
			rows := map[string][]row{}
			for _, name := range names {
				rows[name] = scanned(t, source, name)
			}
			var before *image
			for i := range 3 {
				m, err := buildOf(t, source, nil, noTempPoll)
				require.NoError(t, err)
				source = beginRead(t, openImage(t, m, Options{}))
				require.NoError(t, source.IntegrityCheck())
				require.Zero(t, m.tx.pager.header.TotalFreelistPgs, "copy %d", i)
				list, err := source.db.ListNamespaces()
				require.NoError(t, err)
				require.Equal(t, slices.Sorted(slices.Values(names)), list)
				for j, name := range names {
					ns, err := source.GetNamespace(name)
					require.NoError(t, err)
					require.EqualValues(t, j+2, ns.rootPage, "copy %d, tree %d", i, j)
				}
				if before != nil {
					requireSamePages(t, before, m)
				}
				before = m
			}
			for _, name := range names {
				requireRows(t, source, name, rows[name])
			}
			master := &btree{pager: source.pager, cache: source.cache, rootPage: 1, walMaxFrame: source.walMaxFrame}
			require.Equal(t, tc.levels, levelsOf(t, master))
			st := statsOf(t, master)
			require.LessOrEqual(t, stepsBack(st.leaves), 2+len(st.leaves)/100, "the names are not in file order")
			slices.Sort(st.pages)
			require.EqualValues(t, 1, st.pages[0])
			for i, pgno := range st.pages[1:] {
				require.EqualValues(t, len(names)+2+i, pgno, "the pages of the names are not in one piece")
			}
		})
	}
}

// Page 1 has 100 bytes less for the names than the page below it, by the header of the
// database. The names that fill it to the last byte stay there. A byte more, and they
// are all in the page below, which has the room: one name alone too, which no page 1
// can hold. With a byte more than that page holds there are two.
func TestBuildImage_NamesOnPageOne(t *testing.T) {
	defer resetPageBufferPool()
	tempFilesIn(t)
	for _, pageSize := range []uint32{512, 4096, 65536} {
		for _, tc := range []struct {
			name           string
			format         uint32
			alone          bool // one name, else many short ones
			more           int  // bytes that page 1 has no room for
			levels, leaves int
		}{
			{"full", 5, false, 0, 1, 1},
			{"a byte too much", 5, false, 1, 2, 1},
			{"the page below is full", 5, false, dbHeaderSize, 2, 1},
			{"a byte too much for the page below", 5, false, dbHeaderSize + 1, 2, 2},
			{"one name", 6, true, 0, 1, 1},
			{"one name, a byte too long", 6, true, 1, 2, 1},
		} {
			t.Run(fmt.Sprintf("%d-byte pages, %s", pageSize, tc.name), func(t *testing.T) {
				resetPageBufferPool()
				room := int(pageSize) - dbHeaderSize - 8 + tc.more // for the cells and their two-byte pointers
				cellOf := func(name int) int {
					return leafCellSizeWithOverflow(make([]byte, name), make([]byte, 4), tableLeafLimits(int(pageSize))) + 2
				}
				left, short := room, max(32, int(pageSize)/100)
				var names []string
				for ; !tc.alone && left > 2*cellOf(short); left -= cellOf(short) {
					names = append(names, fmt.Sprintf("%0*d", short, len(names)))
				}
				last := left
				for cellOf(last) > left {
					last--
				}
				names = append(names, strings.Repeat("x", last))
				db := treesFile(t, Options{PageSize: pageSize, SchemaFormat: tc.format}, names, make([][]row, len(names)))
				m, err := buildOf(t, beginRead(t, db), nil, noTempPoll)
				require.NoError(t, err)
				master := &m.cursor(1).bt
				require.Equal(t, tc.levels, levelsOf(t, master))
				st := statsOf(t, master)
				require.Len(t, st.leaves, tc.leaves)
				require.EqualValues(t, len(names)+len(st.pages), m.size())
				if tc.leaves == 1 {
					pg, err := m.page(st.leaves[0])
					require.NoError(t, err)
					require.Equal(t, room, int(pageSize)-int(pg.header.cellContentOff)+2*int(pg.header.cellCount))
					m.release(pg)
				}
				tx := beginRead(t, openImage(t, m, Options{}))
				require.NoError(t, tx.IntegrityCheck())
				list, err := tx.db.ListNamespaces()
				require.NoError(t, err)
				require.Equal(t, names, list)
				again, err := buildOf(t, tx, nil, noTempPoll)
				require.NoError(t, err)
				requireSamePages(t, m, again)
			})
		}
	}
}

// scanned returns the rows of a namespace.
func scanned(t testing.TB, tx *ReadTx, name string) (rows []row) {
	t.Helper()
	ns, err := tx.GetNamespace(name)
	require.NoError(t, err)
	require.NoError(t, eachRow(tx, ns.rootPage, noPoll, func(cur *Cursor) error {
		key, err := cur.Key()
		require.NoError(t, err)
		value, err := cur.Value()
		require.NoError(t, err)
		rows = append(rows, row{bytes.Clone(key), bytes.Clone(value)})
		return nil
	}))
	return rows
}

// levelsOf returns the number of levels of a tree, 1 for a root alone.
func levelsOf(t testing.TB, bt *btree) (levels int) {
	t.Helper()
	pg, err := bt.treePage(bt.rootPage)
	require.NoError(t, err)
	for levels = 1; pg.header.isInterior(); levels++ {
		child := pg.header.rightChild
		bt.pager.releasePage(pg)
		pg, err = bt.descendChild(child)
		require.NoError(t, err)
	}
	bt.pager.releasePage(pg)
	return levels
}

// The record is in the image with its new value, whatever the size of either
// value; one the source does not hold is not added.
func TestBuildImage_Record(t *testing.T) {
	tempFilesIn(t)
	rows := rowsOf(rand.New(rand.NewSource(1)), shapeNamed(t, "values to a page"), 4096, 300)
	db := treesFile(t, Options{}, []string{"a", "b"}, [][]row{rows, rows})
	for _, i := range []int{0, 150, 299} {
		for _, n := range []int{0, 1, 20000} {
			t.Run(fmt.Sprintf("row %d, %d bytes", i, n), func(t *testing.T) {
				changed := slices.Clone(rows)
				changed[i].value = make([]byte, n)
				m, err := buildOf(t, beginRead(t, db), &VacuumRecord{Namespace: "b", Key: rows[i].key, Value: changed[i].value}, noTempPoll)
				require.NoError(t, err)
				got := beginRead(t, openImage(t, m, Options{}))
				require.NoError(t, got.IntegrityCheck())
				requireRows(t, got, "a", rows)
				requireRows(t, got, "b", changed)
			})
		}
	}
	for name, rec := range map[string]VacuumRecord{
		"no such key":       {Namespace: "b", Key: []byte("a key it does not hold"), Value: []byte("v")},
		"no such namespace": {Namespace: "a namespace it does not hold", Key: rows[0].key, Value: []byte("v")},
	} {
		t.Run(name, func(t *testing.T) {
			m, err := buildOf(t, beginRead(t, db), &rec, noTempPoll)
			require.NoError(t, err)
			got := beginRead(t, openImage(t, m, Options{}))
			requireRows(t, got, "a", rows)
			requireRows(t, got, "b", rows)
			list, err := got.db.ListNamespaces()
			require.NoError(t, err)
			require.Equal(t, []string{"a", "b"}, list)
		})
	}
}

// Damage of a tree page ends the build with ErrCorrupt, in a namespace and in
// the master tree, wherever a scan would refuse it.
func TestBuildImage_DamagedTree(t *testing.T) {
	tempFilesIn(t)
	for name, f := range map[string]*treeFile{"namespace": newTreeFile(t), "master": newMasterTreeFile(t)} {
		db := f.open(t)
		t.Cleanup(func() { require.NoError(t, db.Close()) })
		_, err := buildOf(t, beginRead(t, db), nil, noTempPoll)
		require.NoError(t, err)
		for _, damage := range f.damages() {
			t.Run(name+"/"+damage.name, func(t *testing.T) {
				db := f.damaged(t, damage.pgno, damage.off, damage.b).open(t)
				t.Cleanup(func() { require.NoError(t, db.Close()) })
				_, err := buildOf(t, beginRead(t, db), nil, noTempPoll)
				require.ErrorIs(t, err, ErrCorrupt)
			})
		}
	}
}

// An empty key is the smallest of all, so only the first row of a tree can have it.
// Another one is damage of the source: a copy could have pages with more cells than a
// sound one has, or a divider without a key.
func TestBuildImage_DamagedEmptyKeys(t *testing.T) {
	tempFilesIn(t)
	short := func(i int) []byte { return fmt.Appendf(nil, "k%03d", i) }
	for _, tc := range []struct {
		name  string
		rows  int
		key   func(i int) []byte
		empty func(i int) bool // the rows that lose their key
	}{
		{"no row", 200, short, func(int) bool { return false }},
		{"the first row", 200, short, func(i int) bool { return i == 0 }},
		{"the first two", 200, short, func(i int) bool { return i < 2 }},
		{"the last row", 200, short, func(i int) bool { return i == 199 }},
		{"every row", 200, short, func(int) bool { return true }},
		// One of them and five long keys fill a leaf, so each leaf begins with one
		// behind a long key, and the divider between the two would be empty.
		{"the first row of each leaf", 480, func(i int) []byte {
			if i%6 > 0 {
				return append(short(i), make([]byte, 595)...)
			}
			return short(i)
		}, func(i int) bool { return i%6 == 0 }},
	} {
		for _, format := range []uint32{5, 6} {
			t.Run(fmt.Sprintf("%s, format %d", tc.name, format), func(t *testing.T) {
				var rows []row
				for i := range tc.rows {
					rows = append(rows, row{key: tc.key(i)})
				}
				opts := Options{PageSize: 512, SchemaFormat: format}
				db := treesFile(t, opts, []string{"t"}, [][]row{rows})
				path := db.Path()
				require.NoError(t, db.Close())
				data, err := os.ReadFile(path)
				require.NoError(t, err)
				refused := false
				for i, r := range rows {
					if !tc.empty(i) {
						continue
					}
					refused = refused || i > 0
					// A cell begins with the lengths of its key and its value. Free
					// bytes of a page can hold it too.
					cell := append([]byte{byte(len(r.key)), 0}, r.key...)
					require.Contains(t, string(data), string(cell))
					data = bytes.ReplaceAll(data, cell, append([]byte{0}, cell[1:]...))
				}
				require.NoError(t, os.WriteFile(path, data, 0o600))
				db, err = testOpen(t, path, opts)
				require.NoError(t, err)
				t.Cleanup(func() { require.NoError(t, db.Close()) })
				_, err = buildOf(t, beginRead(t, db), nil, noTempPoll)
				if refused {
					require.ErrorIs(t, err, ErrCorrupt)
				} else {
					require.NoError(t, err)
				}
			})
		}
	}
}

// Rows of the master tree that only damage leaves are refused before anything
// is built of them.
func TestBuildImage_DamagedMasterRows(t *testing.T) {
	tempFilesIn(t)
	pgno := func(n uint32) []byte { return binary.BigEndian.AppendUint32(nil, n) }
	for _, tc := range []struct {
		name string
		put  func(tx *WriteTx, master *btree, roots []uint32) error
		old  string // in the file, replaced by new
		new  string
	}{
		{name: "one root for two names", put: func(_ *WriteTx, master *btree, roots []uint32) error {
			return master.Put([]byte("name 3"), pgno(roots[0]))
		}},
		{name: "root 0", put: func(_ *WriteTx, master *btree, _ []uint32) error {
			return master.Put([]byte("name 1"), pgno(0))
		}},
		{name: "root 1", put: func(_ *WriteTx, master *btree, _ []uint32) error {
			return master.Put([]byte("name 1"), pgno(1))
		}},
		{name: "root behind the last page", put: func(tx *WriteTx, master *btree, _ []uint32) error {
			return master.Put([]byte("name 1"), pgno(tx.pager.dbSize.Load()+1))
		}},
		{name: "root of 3 bytes", put: func(_ *WriteTx, master *btree, _ []uint32) error {
			return master.Put([]byte("name 1"), []byte{0, 0, 2})
		}},
		{name: "root of 5 bytes", put: func(_ *WriteTx, master *btree, roots []uint32) error {
			return master.Put([]byte("name 1"), append(pgno(roots[0]), 0))
		}},
		{name: "a name twice", old: "name 2", new: "name 1"},
		{name: "names that descend", old: "name 2", new: "name 0"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "main.db")
			db, err := testOpen(t, path, Options{})
			require.NoError(t, err)
			tx, err := db.BeginWrite()
			require.NoError(t, err)
			var roots []uint32
			for i := 1; i <= 3; i++ {
				ns, err := tx.CreateNamespace(fmt.Sprintf("name %d", i))
				require.NoError(t, err)
				roots = append(roots, ns.rootPage)
			}
			if tc.put != nil {
				require.NoError(t, tc.put(tx, &btree{pager: tx.pager, rootPage: 1, writable: true}, roots))
			}
			require.NoError(t, tx.Commit())
			require.NoError(t, db.Close())
			if tc.old != "" {
				data, err := os.ReadFile(path)
				require.NoError(t, err)
				at := slices.Index(data, tc.old[5])
				for ; string(data[at-5:at+1]) != tc.old; at++ {
				}
				copy(data[at-5:], tc.new)
				require.NoError(t, os.WriteFile(path, data, 0o600))
			}
			db, err = Open(path, Options{})
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, db.Close()) })
			m, err := buildOf(t, beginRead(t, db), nil, noTempPoll)
			require.ErrorIs(t, err, ErrCorrupt)
			require.EqualValues(t, 1, m.size())
		})
	}
}

// overwrite writes one byte into a file that a database has open.
func overwrite(t testing.TB, path string, off int64, b byte) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	require.NoError(t, err)
	var old [1]byte
	_, err = f.ReadAt(old[:], off)
	require.NoError(t, err)
	require.NotEqual(t, old[0], b)
	_, err = f.WriteAt([]byte{b}, off)
	require.NoError(t, err)
	require.NoError(t, f.Close())
}

// A page with a wrong checksum ends the build, also with verification off and
// with the page in the cache of the reader already, wherever the page is; what
// finds the damage before finds it after. Nothing is wrong with a free page.
func TestBuildImage_VerifiesSource(t *testing.T) {
	tempFilesIn(t)
	for _, inLog := range []bool{false, true} {
		for _, kind := range []string{"leaf", "interior page", "overflow page", "free page"} {
			t.Run(fmt.Sprintf("%s, in the log %v", kind, inLog), func(t *testing.T) {
				path := filepath.Join(t.TempDir(), "main.db")
				reported := 0
				db, err := testOpen(t, path, Options{
					Checksum: true, DisableAutoCheckpoint: true,
					OnIntegrityError: func(uint32, error) { reported++ },
				})
				require.NoError(t, err)
				t.Cleanup(func() { require.NoError(t, db.Close()) })
				tx, err := db.BeginWrite()
				require.NoError(t, err)
				ns, err := tx.CreateNamespace("t")
				require.NoError(t, err)
				for i := range 1000 {
					require.NoError(t, tx.Put(ns, treeFileKey(i), make([]byte, 40)))
				}
				require.NoError(t, tx.Put(ns, []byte("long"), make([]byte, 20000)))
				require.NoError(t, tx.Put(ns, []byte("m"), make([]byte, 4000)))
				require.NoError(t, tx.Delete(ns, []byte("m"))) // its overflow page is free now
				st := statsOf(t, treeOf(&tx.ReadTx, ns))
				free := tx.pager.header.FirstFreelistPg
				require.NoError(t, tx.Commit())
				require.NotZero(t, free)
				var pgno uint32
				switch kind {
				case "leaf":
					pgno = st.leaves[3]
				case "interior page":
					pgno = ns.rootPage
				case "overflow page":
					i := slices.IndexFunc(st.pages, func(pgno uint32) bool {
						return pgno != ns.rootPage && !slices.Contains(st.leaves, pgno)
					})
					pgno = st.pages[i]
				case "free page":
					pgno = free
				}
				// the last byte of a cell or of the content of the page
				off := int64(db.pager.usableSize() - 1)
				if inLog {
					frame, err := db.pager.wal.index.get(pgno, db.pager.wal.nFrame.Load(), 1)
					require.NoError(t, err)
					require.NotZero(t, frame)
					off += walHeaderSize + int64(frame)*(walFrameSize+4096) - 4096
					path += "-wal"
				} else {
					require.NoError(t, db.Checkpoint(CheckpointTruncate))
					off += int64(pgno-1) * 4096
				}
				overwrite(t, path, off, 0xa5)

				db.CksumCodec().SetVerify(false)
				rtx := beginRead(t, db)
				cur := rtx.NewCursor(ns)
				n := 0
				for err = cur.First(); err == nil && cur.Valid(); err = cur.Next() {
					_, verr := cur.Value()
					require.NoError(t, verr)
					n++
				}
				cur.Close()
				require.NoError(t, err)
				require.Equal(t, 1001, n)

				wtx, err := db.BeginWrite()
				require.NoError(t, err)
				t.Cleanup(func() { _ = wtx.Rollback() })
				for _, tx := range []*ReadTx{rtx, &wtx.ReadTx} {
					reported = 0
					_, err = buildOf(t, tx, nil, noTempPoll)
					if kind == "free page" {
						require.NoError(t, err)
						require.Zero(t, reported)
						continue
					}
					require.ErrorIs(t, err, ErrPageIntegrity)
					require.Equal(t, 1, reported)
				}
				require.NoError(t, wtx.Rollback())
				require.NoError(t, rtx.Rollback())
				report, err := db.VerifyIntegrity(t.Context())
				require.NoError(t, err)
				require.Len(t, report.Errors, 1)
				require.Equal(t, pgno, report.Errors[0].PageNo)
			})
		}
	}
}

// A read transaction that began with the whole log copied to the file does not
// keep a writer from starting the log over. The build reads its snapshot from
// the file, not the new frames that have the numbers of the old ones.
func TestBuildImage_SnapshotBounds(t *testing.T) {
	tempFilesIn(t)
	db, err := testOpen(t, filepath.Join(t.TempDir(), "main.db"), Options{DisableAutoCheckpoint: true, CacheSize: 100})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	const rows = 3000
	want := commitVersion(t, db, 1, rows)
	require.NoError(t, db.Checkpoint(CheckpointPassive))
	frames := db.pager.wal.nFrame.Load()
	tx := beginRead(t, db)
	require.Greater(t, tx.cache.minFrame, tx.walMaxFrame, "the reader has frames of the log")

	polls := 0
	m, err := buildOf(t, tx, nil, func(*DB) error {
		if polls++; polls == 10 {
			commitVersion(t, db, 2, rows/4)
			require.Less(t, db.pager.wal.nFrame.Load(), frames, "the log was not started over")
			commitVersion(t, db, 3, 2*rows)
		}
		return nil
	})
	require.NoError(t, err)
	require.Greater(t, polls, 100)
	got := beginRead(t, openImage(t, m, Options{}))
	require.NoError(t, got.IntegrityCheck())
	requireRows(t, got, "t", want)
}

// slabPages makes databases with UsePageSlab take their page buffers from n new
// ones, and returns a function that counts the ones in use.
func slabPages(t *testing.T, n int) (inUse func() int) {
	t.Helper()
	globalPageSlab.Reset()
	globalPageSlab.Init(4096, n)
	t.Cleanup(globalPageSlab.Reset)
	return func() int {
		globalPageSlab.mu.Lock()
		defer globalPageSlab.mu.Unlock()
		return n - len(globalPageSlab.freeList)
	}
}

// The source view and the image each hold as many pages as the database's cache
// size allows, in buffers from where the database has its own.
func TestBuildImage_Caches(t *testing.T) {
	const cache = 50
	tempFilesIn(t)
	inUse := slabPages(t, 2000)
	rows := rowsOf(rand.New(rand.NewSource(1)), shapeNamed(t, "values to a page"), 4096, 2000)
	db := treesFile(t, Options{CacheSize: cache, UsePageSlab: true}, []string{"t"}, [][]row{rows})
	tx := beginRead(t, db)
	require.Greater(t, db.pager.dbSize.Load(), uint32(10*cache))
	before := inUse()
	tmp, err := db.openTemp(nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tmp.Close() })
	m := beginImage(t, tmp)
	view, release := tx.sourceView()
	defer release()
	inView, inImage := 0, 0
	require.NoError(t, buildImage(m, view, nil, func() error {
		inView, inImage = max(inView, view.cache.nPage), max(inImage, tmp.pager.writerCache.nPage)
		require.Equal(t, view.cache.nPage+tmp.pager.writerCache.nPage, inUse()-before)
		return nil
	}))
	for _, pages := range []int{inView, inImage} {
		require.GreaterOrEqual(t, pages, cache)
		require.LessOrEqual(t, pages, cache+20)
	}
}

// poll is called for every root and every name, also of a namespace without rows: the
// image grows by a page from one call to the next, or by two where page 1 is full.
func TestBuildImage_PollsEmptyNamespaces(t *testing.T) {
	tempFilesIn(t)
	names := make([]string, 200)
	for i := range names {
		names[i] = fmt.Sprintf("%0200d", i) // 19 to a leaf
	}
	db := treesFile(t, Options{}, names, make([][]row, len(names)))
	size := uint32(1)
	grows := func(now uint32) {
		require.LessOrEqual(t, now, size+2)
		size = now
	}
	m, err := buildOf(t, beginRead(t, db), nil, func(tmp *DB) error {
		grows(tmp.pager.dbSize.Load())
		return nil
	})
	require.NoError(t, err)
	grows(m.size())
	require.EqualValues(t, 1+len(names)+12, size) // no full leaves below page 1: a balance shares the names out
}

// A build that ends early, with an error or a panic of poll, at any page: the
// error is poll's, and every page buffer, the pins and the file are given back.
func TestBuildImage_StopsAnywhere(t *testing.T) {
	dir := tempFilesIn(t)
	inUse := slabPages(t, 2000)
	errStop := errors.New("stop")

	rnd := rand.New(rand.NewSource(1))
	names, rows := []string{"a", "b"}, [][]row{
		rowsOf(rnd, shapeNamed(t, "keys to 10000 bytes"), 4096, 60),
		rowsOf(rnd, shapeNamed(t, "like keys to the limit, values to 3 pages"), 4096, 60),
	}
	for i := range 20 {
		names, rows = append(names, fmt.Sprintf("%05000d", i)), append(rows, nil)
	}
	db := treesFile(t, Options{CacheSize: 20, UsePageSlab: true}, names, rows)
	tx := beginRead(t, db)
	require.NoError(t, tx.IntegrityCheck())
	buffers := inUse()

	build := func(stop int, panics bool) (polls int, err error) {
		tmp, err := db.openTemp(nil)
		require.NoError(t, err)
		defer func() {
			require.NoError(t, tmp.Close())
			require.Nil(t, tmp.pager.temp.file)
		}()
		wtx, err := tmp.BeginWrite()
		require.NoError(t, err)
		defer func() { require.NoError(t, wtx.Rollback()) }()
		view, release := tx.sourceView()
		defer release()
		defer func() {
			if r := recover(); r != nil {
				require.Equal(t, errStop, r)
				err = errStop
			}
			requireCacheUnpinned(t, view.cache, "the source view, stop %d", stop)
			requireCacheUnpinned(t, tmp.pager.writerCache, "the image, stop %d", stop)
		}()
		err = buildImage(&image{tx: wtx}, view, nil, func() error {
			if polls++; polls != stop {
				return nil
			}
			if panics {
				panic(errStop)
			}
			return errStop
		})
		return polls, err
	}
	all, err := build(0, false)
	require.NoError(t, err)
	require.Greater(t, all, 200)
	require.Equal(t, buffers, inUse())
	for stop := 1; stop <= all; stop += 1 + stop/40 {
		for _, panics := range []bool{false, true} {
			polls, err := build(stop, panics)
			require.Equal(t, errStop, err)
			require.Equal(t, stop, polls)
			require.Equal(t, buffers, inUse(), "stop %d", stop)
			require.Empty(t, fileNames(t, dir))
		}
	}
}

// Whatever happens to the temporary file, no error says that the database the
// vacuum is of is damaged, and its application is not told of a damaged page.
func TestTempDB_Damage(t *testing.T) {
	defer resetPageBufferPool()
	tempFilesIn(t)
	for _, tc := range tempCodecs {
		t.Run(tc.name, func(t *testing.T) {
			opts := tc.opts
			opts.PageSize, opts.CacheSize = 1024, 10
			opts.OnIntegrityError = func(pgno uint32, err error) {
				assert.NoError(t, err, "the application was told of page %d", pgno)
			}
			rnd := rand.New(rand.NewSource(1))
			var trees [][]row
			for _, name := range []string{"small keys and values", "30% long keys", "keys to 10000 bytes"} {
				trees = append(trees, rowsOf(rnd, shapeNamed(t, name), 1000, 100))
			}
			db := treesFile(t, opts, []string{"a", "b", "c"}, trees)
			if opts.Checksum {
				db.CksumCodec().SetVerify(false) // the temporary file's are checked all the same
			}
			tx := beginRead(t, db)
			failed := 0
			runs := 100
			if opts.Key != nil { // what a checksum finds, a tag does
				runs = 10
			}
			for run := range runs {
				zero := run%2 == 0
				polls := 0
				damage := func(tmp *DB) error {
					polls++
					f := tmp.pager.temp.file
					if f == nil || rnd.Intn(5) != 0 { // often: a build reads few pages again
						return nil
					}
					b := make([]byte, 1+rnd.Intn(40))
					if !zero {
						rnd.Read(b)
					}
					// at the start of a page, where its header is, or anywhere
					off := int64(1+rnd.Intn(int(tmp.pager.dbSize.Load())-1)) * 1024
					if rnd.Intn(2) == 0 {
						off += int64(rnd.Intn(1000))
					}
					_, err := f.WriteAt(b, off)
					require.NoError(t, err)
					return nil
				}
				m, err := buildOf(t, tx, nil, damage)
				if err == nil {
					wtx := beginWrite(t, db)
					err = wtx.copyFrom(m, func() error { return damage(m.tx.db) })
					require.NoError(t, wtx.Rollback())
				}
				if err != nil {
					failed++
					require.NotErrorIs(t, err, ErrCorrupt)
					require.NotErrorIs(t, err, ErrPageIntegrity)
				}
				require.NoError(t, m.tx.Rollback())
				require.NoError(t, m.tx.db.Close())
			}
			t.Logf("%d of %d builds failed", failed, runs)
			if opts.Checksum || opts.Key != nil {
				require.Equal(t, runs, failed)
			} else {
				require.Greater(t, 10*failed, runs)
			}
		})
	}
}

// The image has the rows of its source with every codec, of a database in a file
// and in memory, taken inside a read and inside a write transaction.
func TestBuildImage_EveryKindOfDatabase(t *testing.T) {
	rnd := rand.New(rand.NewSource(1))
	names, trees := []string{"a", "b", "empty"}, [][]row{nil, nil, nil}
	for i, name := range []string{"values to a page", "30% long keys"} {
		trees[i] = rowsOf(rnd, shapeNamed(t, name), 4000, 400)
	}
	for _, tc := range tempCodecs {
		for _, inMemory := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, in memory %v", tc.name, inMemory), func(t *testing.T) {
				dir := tempFilesIn(t)
				opts := tc.opts
				opts.InMemory, opts.CacheSize = inMemory, 50
				db := treesFile(t, opts, names, trees)
				wtx, err := db.BeginWrite()
				require.NoError(t, err)
				t.Cleanup(func() { _ = wtx.Rollback() })
				for _, tx := range []*ReadTx{beginRead(t, db), &wtx.ReadTx} {
					m, err := buildOf(t, tx, nil, noTempPoll)
					require.NoError(t, err)
					for i, name := range names {
						requireRows(t, &m.tx.ReadTx, name, trees[i])
					}
					if inMemory {
						require.Nil(t, m.tx.pager.temp)
					} else {
						require.NotNil(t, m.tx.pager.temp.file, "no page was spilled")
					}
				}
				if inMemory {
					require.Empty(t, fileNames(t, dir))
				}
			})
		}
	}
}
