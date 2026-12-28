package btree

// Trees that take the balancer to states a history of random entries hardly
// reaches: full pages of short dividers on several levels when long ones arrive,
// so that three or four cells wait for an interior page and as many for the one
// above it; nearly empty pages side by side; page 1 with one child or two.
// MODEL_SEEDS makes the tests longer, MODEL_FROM is the first seed.

import (
	"encoding/binary"
	"maps"
	"math/rand"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

// layout is a model of a tree that is laid out page by page. One leaf is in
// focus: the pages on the way to it and their siblings are filled in many ways,
// the others hardly.
type layout struct {
	*model
	t     testing.TB
	db    *DB
	tx    *WriteTx
	bt    *btree
	names bool // the tree is that of the namespaces, whose root is page 1
	mode  int
	level [6]struct {
		keys int    // see keyLen
		fill [3]int // of each kind of page, see room
	}
	pool  []uint32 // pages for the tree
	place uint64   // of the last key
	from  int      // the first key of the leaf in focus
	to    int      // the first one after it
}

const (
	anyMode   = iota
	longMode  // full pages, at which long keys arrive
	shortMode // full pages of small entries, at which large ones arrive
)

const (
	pageFar     = iota
	pageSibling // near a page on the way to the leaf in focus
	pageFocus   // on that way
)

// placeKey returns a key of n bytes, but at least eight. They are its place among
// the others.
func placeKey(place uint64, n int) []byte {
	k := binary.BigEndian.AppendUint64(nil, place)
	for i := 8; i < n; i++ {
		k = append(k, byte('a'+i%26))
	}
	return k
}

// nextKey returns a key after all others.
func (w *layout) nextKey(n int) []byte {
	w.place += 1 << 32
	return placeKey(w.place, n)
}

// keyLen returns the length of a key: mostly short (0), mostly long (1), any (2)
// or with a chain and little of it on the page (3).
func (w *layout) keyLen(style int) int {
	r, maxLocal := w.r, maxLocalPayload(w.u)
	if style == 2 || r.Intn(8) == 0 {
		style = r.Intn(2)
	}
	switch style {
	case 0:
		return 8 + r.Intn(maxLocal/4)
	case 3:
		return maxLocal + 1 + r.Intn(w.u/3)
	}
	switch r.Intn(4) {
	case 0: // a divider with a chain
		return maxLocal + 1 + r.Intn(w.u)
	case 1: // the largest dividers
		return maxLocal + r.Intn(2)*(w.u-4) - r.Intn(3)
	default:
		return maxLocal - r.Intn(maxLocal/3)
	}
}

// newPage returns a page for the tree. The page numbers are not in order.
func (w *layout) newPage() *page {
	if len(w.pool) == 0 {
		for range 1 + w.r.Intn(8) {
			pg, err := w.db.pager.allocatePage()
			require.NoError(w.t, err)
			w.pool = append(w.pool, pg.pgno)
			w.db.pager.releasePage(pg)
		}
		w.r.Shuffle(len(w.pool), func(i, j int) { w.pool[i], w.pool[j] = w.pool[j], w.pool[i] })
	}
	n := len(w.pool) - 1
	pg, err := w.db.pager.getWritablePage(w.pool[n])
	require.NoError(w.t, err)
	w.pool = w.pool[:n]
	return pg
}

// draw decides about the keys and the fill of the pages on each level.
func (w *layout) draw() {
	r := w.r
	w.mode = []int{anyMode, anyMode, anyMode, longMode, longMode, shortMode}[r.Intn(6)]
	all := r.Intn(4)
	for i := range w.level {
		l := &w.level[i]
		l.keys = r.Intn(4)
		for kind := range l.fill {
			if l.fill[kind] = all; all == 0 {
				l.fill[kind] = 1 + r.Intn(3)
			}
		}
		if w.mode == anyMode {
			continue
		}
		l.fill[pageFocus] = 1
		if r.Intn(2) == 0 || i == 0 {
			l.fill[pageSibling] = 1
		}
		if l.keys = []int{0, 0, 2, 2, 3}[r.Intn(5)]; w.mode == shortMode {
			l.keys = 0
		}
	}
	if w.mode == longMode {
		w.level[0].keys = 1 + r.Intn(2)
	}
}

// room returns how much of a page to fill, and whether to the last byte.
func (w *layout) room(level, kind, room int) (int, bool) {
	if kind == pageFar {
		return room / 3, false
	}
	switch w.level[level].fill[kind] {
	case 1: // full
		return room - w.r.Intn(3), w.r.Intn(2) == 0
	case 2: // nearly empty
		return room/5 + w.r.Intn(room/4), false
	default:
		return room/3 + w.r.Intn(room*2/3), false
	}
}

// build fills pg and the pages below it, level levels.
func (w *layout) build(pg *page, level, kind int) {
	if level == 0 {
		w.buildLeaf(pg, kind)
		return
	}
	r := w.r
	left, exact := w.room(level, kind, w.u-12-pg.hdrOffset())
	style := w.level[level].keys
	if kind == pageFar {
		style = 1
	}
	var lens []int
	for {
		n := w.keyLen(style)
		size := func() int { return interiorCellSizeWithOverflow(make([]byte, n), w.u) + 2 }
		if exact && size() > left && left >= 16 {
			for n = left - 7; size() > left; n-- {
			}
		}
		if len(lens) > 0 && size() > left {
			break
		}
		left -= size()
		lens = append(lens, n)
	}
	if pg.pgno == 1 && r.Intn(6) == 0 {
		lens = lens[:0]
	} else if kind == pageFocus && r.Intn(5) == 0 {
		lens = lens[:min(len(lens), 1+r.Intn(2))]
	}
	focus := r.Intn(len(lens) + 1)
	if r.Intn(4) == 0 {
		focus = r.Intn(2) * len(lens)
	}
	cells, right := make([]cellData, len(lens)), uint32(0)
	for i := range len(lens) + 1 {
		k := pageFar
		if kind == pageFocus && i == focus {
			k = pageFocus
		} else if kind == pageFocus && i >= focus-2 && i <= focus+2 {
			k = pageSibling
		}
		child := w.newPage()
		w.build(child, level-1, k)
		w.db.pager.releasePage(child)
		if i < len(lens) {
			cells[i] = cellData{leftChild: child.pgno, key: w.nextKey(lens[i])}
		} else {
			right = child.pgno
		}
	}
	require.NoError(w.t, w.bt.rebuildInteriorPage(pg, cells, right))
}

// entry returns the lengths of a key and a value that are together small (0), a
// part of a page (1, 2), a whole page (3) or any (4). See keyLen for keys.
func (w *layout) entry(keys, size int) (int, int) {
	r, k, n := w.r, w.keyLen(keys), 0
	switch size {
	case 0:
		n = k + r.Intn(w.u/20)
	case 1:
		n = w.u/6 + r.Intn(w.u/6)
	case 2:
		n = w.u/2 + r.Intn(w.u/4)
	case 3:
		n = w.lim.maxLocal - r.Intn(3)
	case 4:
		n = r.Intn(2 * w.u)
	}
	if w.names { // the value is the number of the root page
		return max(k, n-4), 4
	}
	return k, max(n-k, 0)
}

func (w *layout) value(n int) []byte {
	v := make([]byte, n)
	if w.names {
		pg := w.newPage()
		defer w.db.pager.releasePage(pg)
		w.bt.zeroPage(pg, pageTypeLeafIdx)
		binary.BigEndian.PutUint32(v, pg.pgno)
	} else {
		w.r.Read(v)
	}
	return v
}

func (w *layout) buildLeaf(pg *page, kind int) {
	r := w.r
	left, exact := w.room(0, kind, w.u-8-pg.hdrOffset())
	keys, sizes := w.level[0].keys, r.Intn(6)
	if kind == pageFar {
		keys, sizes = 0, 1
	} else if w.mode == longMode {
		sizes = r.Intn(2)
	} else if w.mode == shortMode {
		sizes = 0
	}
	from := len(w.keys)
	var cells []cellData
	for {
		size := sizes
		if size == 5 {
			size = r.Intn(5)
		}
		k, v := w.entry(keys, size)
		cell := func() int { return leafCellSizeWithOverflow(make([]byte, k), make([]byte, v), w.lim) + 2 }
		for pg.pgno == 1 && cell() > w.u-108 { // page 1 has less room than an entry can take
			k--
		}
		if exact && cell() > left && left >= 20 && left <= w.lim.maxLocal {
			v = min(v, 4)
			for k = left - 4 - v; cell() > left; k-- {
			}
		}
		if len(cells) > 0 && cell() > left {
			break
		}
		left -= cell()
		cells = append(cells, cellData{key: w.nextKey(k), value: w.value(v)})
		w.set(cells[len(cells)-1].key, cells[len(cells)-1].value)
	}
	if kind == pageFocus {
		w.from, w.to = from, len(w.keys)
	}
	require.NoError(w.t, w.bt.rebuildLeafPage(pg, cells))
}

func (w *layout) put(k []byte, n int) {
	was := siblingBalances(w.db.pager)
	var v []byte
	if w.names {
		_, err := w.tx.CreateNamespace(string(k))
		require.NoError(w.t, err)
	} else {
		v = w.value(n)
		require.NoError(w.t, w.tx.Put(w.ns, k, v))
	}
	requireBalanced(w.t, w.bt, k, siblingBalances(w.db.pager)-was, false)
	if i, ok := slices.BinarySearch(w.keys, string(k)); !ok {
		w.keys = slices.Insert(w.keys, i, string(k))
	}
	w.ref[string(k)] = v
}

// del deletes the i-th entry and returns the number of pages balanced.
func (w *layout) del(i int) int {
	k, was := w.keys[i], siblingBalances(w.db.pager)
	if w.names {
		require.NoError(w.t, w.tx.DeleteNamespace(k))
	} else {
		require.NoError(w.t, w.tx.Delete(w.ns, []byte(k)))
	}
	n := siblingBalances(w.db.pager) - was
	requireBalanced(w.t, w.bt, []byte(k), n, true)
	delete(w.ref, k)
	w.keys = slices.Delete(w.keys, i, i+1)
	return n
}

func (w *layout) placeOf(i int) uint64 {
	return binary.BigEndian.Uint64([]byte(w.keys[i]))
}

// between returns a place right before the i-th key.
func (w *layout) between(i int) uint64 {
	lo, hi := uint64(1), w.place+1<<32
	if i > 0 {
		lo = w.placeOf(i - 1)
	}
	if i < len(w.keys) {
		hi = w.placeOf(i)
	}
	return lo + (hi-lo)/2
}

// change writes to the leaf in focus.
func (w *layout) change() {
	r := w.r
	i := min(w.from+r.Intn(w.to-w.from+1), len(w.keys))
	switch op := r.Intn(8); {
	case op < 4: // a new entry
		place := w.between(i)
		k, v := w.entry(r.Intn(3), r.Intn(5))
		if op == 0 {
			k, v = w.fit(placeKey(place, 8))
		} else if w.mode == longMode {
			k, v = w.entry(1, 3)
		} else if w.mode == shortMode {
			k, v = w.entry(0, 3)
		}
		w.put(placeKey(place, k), v)
	case op == 4 && !w.names && i < len(w.keys): // another value
		w.put([]byte(w.keys[i]), max(0, w.lim.maxLocal-len(w.keys[i])-r.Intn(w.u/2)))
	default: // deletes until the leaf is balanced
		for i := w.from; i < len(w.keys) && w.del(i) == 0; {
		}
	}
}

// fit returns the lengths of an entry that just fits the leaf of key, or just
// doesn't. On page 1 it can be one that fits only a child.
func (w *layout) fit(key []byte) (int, int) {
	leaf, path, err := w.bt.descendPath(key, nil)
	require.NoError(w.t, err)
	defer w.bt.releasePath(leaf, path)
	free, err := leaf.nFree(w.u)
	require.NoError(w.t, err)
	n := min(max(16, free-6+w.r.Intn(5)), w.lim.maxLocal)
	if w.names {
		return n - 4 + w.r.Intn(2)*w.r.Intn(100), 4
	}
	k := min(n, w.keyLen(2))
	return k, n - k
}

func (w *layout) begin() {
	tx, err := w.db.BeginWrite()
	require.NoError(w.t, err)
	w.tx, w.bt = tx, writerBtree(tx, w.ns)
}

// requireCells checks what the integrity check does not look at. A page has
// cells, unless it is a root leaf or page 1 with one child, and an interior page
// has no free bytes outside the gap.
func (w *layout) requireCells(pgno uint32) {
	pg, err := w.bt.getPage(pgno)
	require.NoError(w.t, err)
	defer w.db.pager.releasePage(pg)
	n := int(pg.header.cellCount)
	if pg.header.isLeaf() {
		require.True(w.t, n > 0 || pgno == w.ns.rootPage, "leaf %d is empty", pgno)
		return
	}
	require.True(w.t, n > 0 || pgno == 1, "interior page %d has no cell", pgno)
	left, err := pg.contentAreaOffset(w.u)
	require.NoError(w.t, err)
	for i := range n + 1 {
		if i < n {
			c, err := pg.cellAt(i, w.lim)
			require.NoError(w.t, err)
			left += int(c.size)
		}
		child, err := pg.childAt(i, len(pg.data))
		require.NoError(w.t, err)
		w.requireCells(child)
	}
	require.Equal(w.t, w.u, left, "free bytes between the cells of page %d", pgno)
}

func (w *layout) commit() {
	w.requireCells(w.ns.rootPage)
	requireNoPins(w.t, w.db.pager)
	require.NoError(w.t, w.tx.Commit())
	require.NoError(w.t, w.db.IntegrityCheck())
}

func openLayout(t testing.TB, opts Options, names bool, seed int64) *layout {
	opts.InMemory = true
	db, err := Open("layout", opts)
	require.NoError(t, err)
	w := &layout{t: t, db: db, names: names}
	w.model = &model{
		r: rand.New(rand.NewSource(seed)), ns: &Namespace{rootPage: 1}, ref: map[string][]byte{},
		u: db.pager.usableSize(), lim: db.pager.leafLimits(),
	}
	if !names {
		createNamespaces(t, db, "t")
		w.ns, err = db.getNamespaceLocked("t")
		require.NoError(t, err)
	}
	w.begin()
	return w
}

// close compares the tree with the model.
func (w *layout) close() {
	w.commit()
	if w.names {
		names, err := w.db.ListNamespaces()
		require.NoError(w.t, err)
		require.ElementsMatch(w.t, w.keys, names)
	} else {
		rtx, err := w.db.BeginRead()
		require.NoError(w.t, err)
		requireModel(w.t, rtx, w.ns, w.ref)
		require.NoError(w.t, rtx.Rollback())
	}
	require.NoError(w.t, w.db.Close())
}

// runLayout builds a tree, changes it at the leaf in focus, and sometimes drains
// it.
func runLayout(w *layout) {
	r := w.r
	w.draw()
	root, err := w.db.pager.getWritablePage(w.ns.rootPage)
	require.NoError(w.t, err)
	levels := []int{0, 1, 1, 1, 1, 2, 2, 2, 2, 2, 2, 3, 3, 3, 4, 5}[r.Intn(16)]
	if w.u > 1<<15 { // such a tree is large enough with two
		levels = min(levels, 2)
	}
	w.build(root, levels, pageFocus)
	w.db.pager.releasePage(root)
	for _, pgno := range w.pool { // a few pages for the freelist
		require.NoError(w.t, w.db.pager.freePage(pgno))
	}
	if r.Intn(4) == 0 {
		w.commit()
		w.begin()
	}
	for range 1 + r.Intn(4) {
		if r.Intn(4) == 0 { // changes that are rolled back
			sp, err := w.tx.Savepoint()
			require.NoError(w.t, err)
			ref, keys := maps.Clone(w.ref), slices.Clone(w.keys)
			for range 1 + r.Intn(3) {
				w.change()
			}
			require.NoError(w.t, w.tx.RollbackToSavepoint(sp))
			w.ref, w.keys = ref, keys
		}
		w.change()
	}
	if r.Intn(20) == 0 {
		for n := r.Intn(len(w.keys) + 1); len(w.keys) > n; {
			w.del(r.Intn(len(w.keys)))
		}
	}
}

// runKeys makes such a tree the ordinary way. Entries with short keys, appended
// one by one, leave full pages. Then runs of them get long keys, with a new entry
// as large as a page among them, or short keys again, or they go.
func runKeys(w *layout) {
	r := w.r
	size := w.u/6 + r.Intn(w.u/6)
	for range 1000 + r.Intn(1000) {
		w.put(w.nextKey(w.keyLen(0)), size)
	}
	for i := range 100 {
		keys := []int{1, 3}[r.Intn(2)]
		if i > 60 {
			keys = 0
		}
		n := 1 + r.Intn(16)
		from := r.Intn(max(1, len(w.keys)-n))
		if len(w.keys) > 200 && r.Intn(4) == 0 {
			w.delRun(from, n*(1+r.Intn(10)))
		} else {
			for j := from; j < min(from+n, len(w.keys)); j++ {
				k := placeKey(w.placeOf(j), w.keyLen(keys))
				w.del(j)
				w.put(k, max(0, size-len(k)))
			}
			k, v := w.entry(keys, 3)
			w.put(placeKey(w.between(min(from+n/2, len(w.keys))), k), v)
		}
		w.commit()
		w.begin()
	}
	for len(w.keys) > 0 {
		w.delRun(r.Intn(len(w.keys)), 1+r.Intn(40))
	}
}

func (w *layout) delRun(from, n int) {
	for ; n > 0 && from < len(w.keys); n-- {
		w.del(from)
	}
}

// testLayouts runs n trees of 512-byte pages and fewer of the other kinds.
func testLayouts(t *testing.T, n int, run func(w *layout)) {
	for _, tc := range []struct {
		name  string
		opts  Options
		names bool
		part  int
	}{
		{"512", Options{PageSize: 512}, false, 1},
		{"512 names", Options{PageSize: 512}, true, 2},
		{"512 reserved", Options{PageSize: 512, Checksum: true}, false, 6},
		{"512 legacy", Options{PageSize: 512}, false, 10},
		{"1024", Options{PageSize: 1024}, false, 6},
		{"1024 names reserved", Options{PageSize: 1024, Checksum: true}, true, 6},
		{"4096", Options{PageSize: 4096}, false, 12},
		{"65536 reserved", Options{PageSize: 65536, Checksum: true}, false, 60},
		{"65536 names", Options{PageSize: 65536}, true, 60},
	} {
		n := int64(n) * modelSeeds() / int64(tc.part)
		if n == 0 {
			continue
		}
		t.Run(tc.name, func(t *testing.T) {
			if useCurrentFormat(t); tc.name == "512 legacy" {
				useLegacyFormat(t)
			}
			freshPageBufferPool(t)
			seed := int64(modelEnv("MODEL_FROM", 0))
			end := seed + n
			defer func() {
				if seed < end { // a panic too
					t.Logf("MODEL_FROM=%d", seed)
				}
			}()
			for ; seed < end; seed++ {
				w := openLayout(t, tc.opts, tc.names, seed)
				run(w)
				w.close()
			}
		})
	}
}

// TestBalance_Layouts makes a few changes at the leaf in focus of many trees.
// Savepoints around some of them are rolled back.
func TestBalance_Layouts(t *testing.T) { testLayouts(t, 600, runLayout) }

// TestBalance_KeyRuns changes the lengths of neighbouring keys in a few trees
// until the dividers of the lower levels have changed too, and drains them.
func TestBalance_KeyRuns(t *testing.T) { testLayouts(t, 6, runKeys) }
