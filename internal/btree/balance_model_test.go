package btree

// Randomized tests of the balancer against a map. They hold for any balancer
// that keeps the tree right; the shapes it builds are tested elsewhere.
// MODEL_OPS and MODEL_SEEDS make them longer.

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"math/rand"
	"os"
	"path/filepath"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func modelEnv(name string, def int) int {
	if n, _ := strconv.Atoi(os.Getenv(name)); n > 0 {
		return n
	}
	return def
}

func modelOps() int { return modelEnv("MODEL_OPS", 1000) }

func modelSeeds() int64 { return int64(modelEnv("MODEL_SEEDS", 1)) }

var modelKinds = []string{"short", "maxlocal", "maxdiv", "chain", "mixed"}

// modelKey returns a random key whose divider is of the given kind.
func modelKey(r *rand.Rand, kind string, u int) []byte {
	maxLocal := maxLocalPayload(u)
	var n int
	switch kind {
	case "short":
		n = 4 + r.Intn(12)
	case "maxlocal": // the largest divider without a chain, and around it
		n = maxLocal - r.Intn(3)
	case "maxdiv": // dividers whose local part is as large as it gets
		n = maxLocal - 1 + r.Intn(6)
		if r.Intn(3) == 0 {
			n = maxLocal + (u-4)*(1+r.Intn(2)) - r.Intn(3)
		}
	case "chain":
		n = 1 + r.Intn(3*u)
	case "mixed", "names":
		switch r.Intn(4) {
		case 0:
			n = maxLocal - r.Intn(3)
		case 1:
			n = 1 + r.Intn(2*u)
		default:
			n = 4 + r.Intn(maxLocal)
		}
	}
	k := make([]byte, max(n, 4))
	r.Read(k[:4])
	for i := 4; i < len(k); i++ {
		k[i] = byte('a' + i%26)
	}
	return k
}

func modelValue(r *rand.Rand, keyLen, u int, lim payloadLimits) []byte {
	var n int
	switch r.Intn(6) {
	case 0: // the leaf cell fills a page
		n = lim.maxLocal - keyLen - r.Intn(3)
	case 1: // half a page
		n = u/2 - keyLen - 8 + r.Intn(8)
	case 2:
		n = r.Intn(2 * u)
	case 3:
		n = 0
	default:
		n = r.Intn(u / 6)
	}
	v := make([]byte, max(n, 0))
	r.Read(v)
	return v
}

// model is a tree and what it should hold.
type model struct {
	r    *rand.Rand
	kind string
	u    int
	lim  payloadLimits
	ns   *Namespace
	ref  map[string][]byte
	keys []string
}

func newModel(t testing.TB, db *DB, kind string, seed int64) *model {
	createNamespaces(t, db, "t")
	ns, err := db.getNamespaceLocked("t")
	require.NoError(t, err)
	return &model{
		r: rand.New(rand.NewSource(seed)), kind: kind, ns: ns, ref: map[string][]byte{},
		u: db.pager.usableSize(), lim: db.pager.leafLimits(),
	}
}

func (m *model) set(k, v []byte) {
	if _, ok := m.ref[string(k)]; !ok {
		m.keys = append(m.keys, string(k))
	}
	m.ref[string(k)] = v
}

func (m *model) unset(k []byte) {
	delete(m.ref, string(k))
	i := slices.Index(m.keys, string(k))
	m.keys = slices.Delete(m.keys, i, i+1)
}

// step makes one random change. The tree grows to about 200 entries and stays
// there.
func (m *model) step(t testing.TB, tx *WriteTx) {
	r := m.r
	bt := writerBtree(tx, m.ns)
	was := siblingBalances(bt.pager)
	grow := (len(m.keys) < 40 || r.Intn(1000) > 2*len(m.keys)) == (r.Intn(5) > 0)
	switch p := r.Intn(10); {
	case len(m.keys) == 0 || grow && p < 7:
		k := modelKey(r, m.kind, m.u)
		v := modelValue(r, len(k), m.u, m.lim)
		require.NoError(t, tx.Put(m.ns, k, v))
		requireBalanced(t, bt, k, siblingBalances(bt.pager)-was, false)
		m.set(k, v)
	case p < 3 || grow:
		k := []byte(m.keys[r.Intn(len(m.keys))])
		v := modelValue(r, len(k), m.u, m.lim)
		require.NoError(t, tx.Put(m.ns, k, v))
		requireBalanced(t, bt, k, siblingBalances(bt.pager)-was, false)
		m.set(k, v)
	default:
		k := []byte(m.keys[r.Intn(len(m.keys))])
		require.NoError(t, tx.Delete(m.ns, k))
		requireBalanced(t, bt, k, siblingBalances(bt.pager)-was, true)
		m.unset(k)
	}
}

// siblingBalances counts the pages balanced with their siblings so far, a page
// split off by balance_quick included.
func siblingBalances(p *pager) int {
	return int(p.balanceNonrootDispatchCount.Load() + p.balanceQuickDispatchCount.Load())
}

// requireBalanced checks where the balance after a write of key ended. It goes
// up one level with every page it balances, so n of them end at the page n
// levels above the leaf. That page is the root, or it is at least a third full
// (btree.c:9128). A page below it can be emptier when its siblings have cells too
// large to share. A put that balances nothing doesn't look at the leaf, which a
// smaller value can leave too empty (btree.c:9665).
func requireBalanced(t testing.TB, bt *btree, key []byte, n int, del bool) {
	leaf, path, err := bt.descendPath(key, nil)
	require.NoError(t, err)
	defer bt.releasePath(leaf, path)
	if n >= len(path) || n == 0 && !del {
		return
	}
	pg := leaf
	if n > 0 {
		pg = path[len(path)-n].pg
	}
	u := bt.usablePageSize()
	free, err := pg.nFree(u)
	require.NoError(t, err)
	require.LessOrEqual(t, free*3, u*2, "page %d, %d above the leaf, is too empty", pg.pgno, n)
}

// requireModel reads the whole tree and compares it with ref.
func requireModel(t testing.TB, rtx *ReadTx, ns *Namespace, ref map[string][]byte) {
	keys := slices.Sorted(maps.Keys(ref))
	cur := rtx.NewCursor(ns)
	defer cur.Close()
	i := 0
	for err := cur.First(); cur.Valid() || err != nil; err = cur.Next() {
		require.NoError(t, err)
		k, err := cur.Key()
		require.NoError(t, err)
		require.Less(t, i, len(keys))
		require.True(t, string(k) == keys[i], "key %d", i)
		v, err := cur.Value()
		require.NoError(t, err)
		require.True(t, bytes.Equal(v, ref[keys[i]]), "value %d", i)
		i++
	}
	require.Equal(t, len(keys), i)
}

// treeDepth is the number of pages from the root to a leaf.
func treeDepth(t testing.TB, bt *btree) int {
	for pgno, d := bt.rootPage, 1; ; d++ {
		pg, err := bt.getPage(pgno)
		require.NoError(t, err)
		leaf, right := pg.header.isLeaf(), pg.header.rightChild
		bt.pager.releasePage(pg)
		if leaf {
			return d
		}
		pgno = right
	}
}

func openModelDB(t testing.TB, opts Options) *DB {
	freshPageBufferPool(t)
	opts.NoCommitSync = true
	db, err := Open(filepath.Join(t.TempDir(), "test.db"), opts)
	require.NoError(t, err)
	t.Cleanup(func() {
		if !t.Failed() { // a failure can leave a transaction open
			require.NoError(t, db.Close())
		}
	})
	return db
}

func runModel(t *testing.T, opts Options, kind string, ops int, seed int64) {
	db := openModelDB(t, opts)
	m := newModel(t, db, kind, seed)
	var oldTx *ReadTx
	var oldRef map[string][]byte
	defer func() {
		if oldTx != nil {
			_ = oldTx.Rollback()
		}
	}()
	depth := 0
	for i := 0; i < ops; {
		tx, err := db.BeginWrite()
		require.NoError(t, err)
		defer func() { _ = tx.Rollback() }()
		for n := m.r.Intn(4); n >= 0; n-- {
			if m.r.Intn(5) == 0 { // a savepoint that is rolled back
				ref, keys := maps.Clone(m.ref), slices.Clone(m.keys)
				sp, err := tx.Savepoint()
				require.NoError(t, err)
				for k := m.r.Intn(8); k >= 0; k-- {
					m.step(t, tx)
				}
				require.NoError(t, tx.RollbackToSavepoint(sp))
				m.ref, m.keys = ref, keys
			}
			m.step(t, tx)
			i++
		}
		depth = max(depth, treeDepth(t, writerBtree(tx, m.ns)))
		requireNoPins(t, db.pager)
		require.NoError(t, tx.Commit())
		require.NoError(t, db.IntegrityCheck(), "after op %d", i)
		if i%50 < 4 {
			rtx, err := db.BeginRead()
			require.NoError(t, err)
			requireModel(t, rtx, m.ns, m.ref)
			if oldTx != nil {
				requireModel(t, oldTx, m.ns, oldRef)
				require.NoError(t, oldTx.Rollback())
			}
			oldTx, oldRef = rtx, maps.Clone(m.ref)
		}
	}
	t.Logf("%d keys left, depth up to %d", len(m.ref), depth)
	if kind != "short" && opts.PageSize <= 4096 && ops >= 1000 {
		require.GreaterOrEqual(t, depth, 3, "there was no interior page beside the root")
	}
}

// TestBalance_RandomModel puts, updates and deletes random entries and rolls
// savepoints back. IntegrityCheck, which reports leaked pages too, runs after
// every commit, and a reader keeps an older snapshot meanwhile.
func TestBalance_RandomModel(t *testing.T) {
	aes, err := NewAESCodec(append(make([]byte, 31), 1))
	require.NoError(t, err)
	for _, legacy := range []bool{false, true} {
		run := func(name string, opts Options, kind string) {
			for seed := int64(1); seed <= modelSeeds(); seed++ {
				t.Run(fmt.Sprintf("legacy=%v/%s/%d/%s/%d", legacy, name, opts.PageSize, kind, seed), func(t *testing.T) {
					if legacy {
						useLegacyFormat(t)
					} else {
						useCurrentFormat(t)
					}
					ops := modelOps()
					if opts.PageSize == 65536 {
						ops /= 5
					}
					runModel(t, opts, kind, ops, seed)
				})
			}
		}
		for _, kind := range modelKinds {
			for _, ps := range []uint32{512, 1024, 4096, 65536} {
				run("plain", Options{PageSize: ps}, kind)
			}
		}
		for _, ps := range []uint32{512, 4096} {
			run("codec", Options{PageSize: ps, Codec: aes}, "mixed") // reserves bytes on every page
			run("cache of 10", Options{PageSize: ps, CacheSize: 10}, "mixed")
		}
	}
}

// TestBalance_Page1Model grows and drains the namespace tree, whose root is
// page 1: 100 bytes smaller than its children, excluded from balance_quick,
// and left with no cells when its only child does not fit back. For that it
// first keeps short names at about the number that page 1 holds. A cursor goes
// through such a page to the first and the last name.
func TestBalance_Page1Model(t *testing.T) {
	for _, ps := range []uint32{512, 1024, 4096} {
		for seed := int64(1); seed <= modelSeeds(); seed++ {
			t.Run(fmt.Sprintf("%d/%d", ps, seed), func(t *testing.T) {
				db := openModelDB(t, Options{PageSize: ps})
				r := rand.New(rand.NewSource(seed))
				var names []string
				noCells, depth := 0, 0
				interior, empty := false, false // page 1 after the last commit
				for i := range 1100 {
					tx, err := db.BeginWrite()
					require.NoError(t, err)
					defer func() { _ = tx.Rollback() }()
					drop, longs := 2, []int{0, 20, maxLocalPayload(int(ps)) - 8, int(ps) / 2}
					switch {
					case i < 200:
						longs = []int{int(ps) / 40, int(ps) / 20}
						if interior {
							drop = 8
						}
					case i >= 500 && i < 800:
						drop = 9
					}
					for range 1 + r.Intn(3) {
						if len(names) > 0 && r.Intn(10) < drop {
							k := r.Intn(len(names))
							require.NoError(t, tx.DeleteNamespace(names[k]))
							names = slices.Delete(names, k, k+1)
							continue
						}
						name := fmt.Sprintf("%08x", r.Uint32()) + strings.Repeat("n", longs[r.Intn(len(longs))])
						_, err := tx.CreateNamespace(name)
						require.NoError(t, err)
						names = append(names, name)
					}
					depth = max(depth, treeDepth(t, writerBtree(tx, &Namespace{rootPage: 1})))
					pg, err := db.pager.getPage(1)
					require.NoError(t, err)
					was := empty
					interior = pg.header.isInterior()
					empty = interior && pg.header.cellCount == 0
					if empty && !was {
						noCells++
					}
					db.pager.releasePage(pg)
					if empty {
						cur := tx.NewCursor(&Namespace{rootPage: 1})
						require.NoError(t, cur.First())
						k, err := cur.Key()
						require.NoError(t, err)
						require.Equal(t, slices.Min(names), string(k))
						require.NoError(t, cur.Last())
						k, err = cur.Key()
						require.NoError(t, err)
						require.Equal(t, slices.Max(names), string(k))
						cur.Close()
					}
					requireNoPins(t, db.pager)
					require.NoError(t, tx.Commit())
					require.NoError(t, db.IntegrityCheck(), "step %d", i)
				}
				got, err := db.ListNamespaces()
				require.NoError(t, err)
				slices.Sort(names)
				slices.Sort(got)
				require.Equal(t, names, got)
				t.Logf("%d names left, depth up to %d, page 1 lost its last cell %d times", len(names), depth, noCells)
				require.Positive(t, noCells, "page 1 never lost its last cell")
			})
		}
	}
}

var errSweep = errors.New("injected")

// requireFreeCount fails if the header does not count the pages on the freelist.
func requireFreeCount(t testing.TB, p *pager) {
	n := 0
	for pgno := p.header.FirstFreelistPg; pgno != 0; {
		pg, err := p.getPage(pgno)
		require.NoError(t, err)
		n += 1 + int(binary.BigEndian.Uint32(pg.data[4:]))
		pgno = binary.BigEndian.Uint32(pg.data)
		p.releasePage(pg)
	}
	require.EqualValues(t, n, p.header.TotalFreelistPgs)
}

// TestBalance_FaultSweep repeats each operation on the same state, failing
// its n-th page read, rebuild or allocation for n = 1, 2, ... until it
// succeeds. After each failure nothing stays pinned, the header counts the pages
// that the freelist has, and the savepoint brings the tree back. The operations
// are inserts, updates and deletes. The tree of "names" is that of the
// namespaces, whose root is page 1; it has no updates.
func TestBalance_FaultSweep(t *testing.T) {
	clearHooks := func() {
		setWalReadFrameFaultHook(nil)
		setRebuildPageFaultHook(nil)
		setAllocPageFaultHook(nil)
	}
	t.Cleanup(clearHooks)
	for _, kind := range []string{"short", "maxlocal", "maxdiv", "mixed", "names"} {
		t.Run(kind, func(t *testing.T) {
			db := openModelDB(t, Options{PageSize: 512, DisableAutoCheckpoint: true})
			m := newModel(t, db, kind, 5)
			put := func(tx *WriteTx, k, v []byte) error { return tx.Put(m.ns, k, v) }
			remove := func(tx *WriteTx, k []byte) error { return tx.Delete(m.ns, k) }
			if kind == "names" {
				put = func(tx *WriteTx, k, _ []byte) error { _, err := tx.CreateNamespace(string(k)); return err }
				remove = func(tx *WriteTx, k []byte) error { return tx.DeleteNamespace(string(k)) }
			}
			r, ops := m.r, modelOps()/3
			failures := map[string]int{}
			for i := range ops {
				var k, v []byte
				del := len(m.keys) > 60 && r.Intn(100) < 55 || len(m.keys) > 0 && i > ops*2/3 && r.Intn(3) > 0
				if del {
					k = []byte(m.keys[r.Intn(len(m.keys))])
				} else {
					k = modelKey(r, kind, m.u)
					if kind != "names" && len(m.keys) > 0 && r.Intn(3) == 0 {
						k = []byte(m.keys[r.Intn(len(m.keys))])
					}
					v = modelValue(r, len(k), m.u, m.lim)
				}
				tx, err := db.BeginWrite()
				require.NoError(t, err)
				defer func() { _ = tx.Rollback() }()
				for n := 1; ; n++ {
					for pgno := uint32(2); pgno <= db.pager.dbSize.Load(); pgno++ {
						if pg := db.pager.writerCache.hashFind(pgno); pg != nil && !pg.dirty && pg.pinCount == 0 {
							db.pager.writerCache.discard(pgno)
						}
					}
					sp, err := tx.Savepoint()
					require.NoError(t, err)
					left := n
					fail := func(what string) error {
						if left--; left == 0 {
							failures[what]++
							return errSweep
						}
						return nil
					}
					setWalReadFrameFaultHook(func(uint32) error { return fail("read") })
					setRebuildPageFaultHook(func(*page) error { return fail("rebuild") })
					setAllocPageFaultHook(func() error { return fail("allocation") })
					if del {
						err = remove(tx, k)
					} else {
						err = put(tx, k, v)
					}
					clearHooks()
					requireNoPins(t, db.pager)
					if err == nil {
						require.Positive(t, left, "a failure was swallowed")
						require.NoError(t, tx.ReleaseSavepoint(sp))
						break
					}
					require.ErrorIs(t, err, errSweep)
					requireFreeCount(t, db.pager)
					require.NoError(t, tx.RollbackToSavepoint(sp))
				}
				require.NoError(t, tx.Commit())
				require.NoError(t, db.IntegrityCheck(), "op %d", i)
				if del {
					m.unset(k)
				} else {
					m.set(k, v)
				}
			}
			rtx, err := db.BeginRead()
			require.NoError(t, err)
			defer func() { _ = rtx.Rollback() }()
			if kind == "names" {
				names, err := db.ListNamespaces()
				require.NoError(t, err)
				require.ElementsMatch(t, append(m.keys, "t"), names)
			} else {
				requireModel(t, rtx, m.ns, m.ref)
			}
			t.Logf("failures %v", failures)
		})
	}
}

// TestBalance_CorruptPages writes random damage into the interior pages and the
// leaves of a small file and runs inserts, updates and deletes on it. Any error
// is fine; a panic, a hang or a page left pinned is not.
func TestBalance_CorruptPages(t *testing.T) {
	const ps = 512
	dir := t.TempDir()
	path := filepath.Join(dir, "seed.db")
	freshPageBufferPool(t)
	db, err := Open(path, Options{PageSize: ps, NoCommitSync: true})
	require.NoError(t, err)
	m := newModel(t, db, "mixed", 1)
	r := m.r
	tx, err := db.BeginWrite()
	require.NoError(t, err)
	for range 500 {
		k := modelKey(r, []string{"short", "mixed"}[r.Intn(2)], m.u)
		v := modelValue(r, len(k), m.u, m.lim)
		require.NoError(t, tx.Put(m.ns, k, v))
		m.set(k, v)
	}
	require.NoError(t, tx.Commit())
	require.NoError(t, db.Close())
	image, err := os.ReadFile(path)
	require.NoError(t, err)
	var interior, leaves []int
	for off := ps; off < len(image); off += ps {
		switch image[off] {
		case pageTypeIntIdx:
			interior = append(interior, off)
		case pageTypeLeafIdx:
			leaves = append(leaves, off)
		}
	}
	require.Greater(t, len(interior), 5)

	damage := func() []byte {
		img := slices.Clone(image)
		for range 1 + r.Intn(3) {
			pages, hdr := interior, 12
			if r.Intn(2) == 0 {
				pages, hdr = leaves, 8
			}
			pg := img[pages[r.Intn(len(pages))]:][:ps]
			cells := min(max(int(binary.BigEndian.Uint16(pg[3:])), 1), ps/8) // may be damaged already
			ptr := pg[hdr+2*r.Intn(cells):]
			anyPage := uint32(1 + r.Intn(len(img)/ps)) // maybe an ancestor or a sibling's child
			switch r.Intn(5) {
			case 0:
				binary.BigEndian.PutUint16(ptr, uint16(r.Intn(ps)))
			case 1:
				if c := int(binary.BigEndian.Uint16(ptr)); c+4 <= ps {
					binary.BigEndian.PutUint32(pg[c:], anyPage)
				}
			case 2:
				binary.BigEndian.PutUint32(pg[8:], anyPage)
			case 3:
				pg[r.Intn(hdr)] = byte(r.Intn(256))
			case 4:
				pg[r.Intn(ps)] = byte(r.Intn(256))
			}
		}
		return img
	}
	use := func(p string) (errs int) {
		db, err := Open(p, Options{PageSize: ps, NoCommitSync: true})
		if err != nil {
			return 1
		}
		defer func() { _ = db.Close() }()
		ns, err := db.getNamespaceLocked("t")
		if err != nil {
			return 1
		}
		tx, err := db.BeginWrite()
		require.NoError(t, err)
		defer func() { _ = tx.Rollback() }()
		for range 60 {
			if r.Intn(2) == 0 {
				err = tx.Delete(ns, []byte(m.keys[r.Intn(len(m.keys))]))
			} else {
				k := modelKey(r, "mixed", m.u)
				if r.Intn(3) == 0 {
					k = []byte(m.keys[r.Intn(len(m.keys))])
				}
				err = tx.Put(ns, k, modelValue(r, len(k), m.u, m.lim))
			}
			if err != nil && !errors.Is(err, ErrKeyNotFound) {
				errs++
			}
			requireNoPins(t, db.pager)
		}
		return errs
	}

	files, errs := modelOps(), 0
	for i := range files {
		p := filepath.Join(dir, fmt.Sprintf("c%d.db", i))
		require.NoError(t, os.WriteFile(p, damage(), 0o600))
		start := time.Now()
		func() {
			defer func() {
				if v := recover(); v != nil {
					t.Fatalf("file %d: panic: %v\n%s", i, v, debug.Stack())
				}
			}()
			errs += use(p)
		}()
		require.Less(t, time.Since(start), 10*time.Second, "file %d", i)
		for _, suffix := range []string{"", "-wal", "-shm", ".lock"} {
			_ = os.Remove(p + suffix)
		}
	}
	require.Positive(t, errs)
	t.Logf("%d files, %d errors", files, errs)
}

// modelCursor is an open cursor and where it should stand: on key, or right
// before (side 1) or after it (side -1), when a read found the entry gone and
// went to its neighbour. Without a position it is not on.
type modelCursor struct {
	c    *Cursor
	key  string
	side int
	on   bool
}

func (c *modelCursor) seek(t testing.TB, key string) {
	require.NoError(t, c.c.Seek([]byte(key)))
	c.key, c.side, c.on = key, 0, true
}

// from is the index of the first of the sorted keys that is not before the
// cursor, and whether the cursor stands on it.
func (c *modelCursor) from(sorted []string) (at int, found bool) {
	at, found = slices.BinarySearch(sorted, c.key)
	if found && c.side < 0 {
		at++
	}
	return at, found && c.side == 0
}

// use does something with the cursor and compares it with the sorted keys of
// the model.
func (c *modelCursor) use(t testing.TB, m *model, sorted []string) {
	at, found := c.from(sorted)
	switch p := m.r.Intn(8); {
	case !c.on:
		if len(sorted) > 0 {
			c.seek(t, sorted[m.r.Intn(len(sorted))])
			c.requireOn(t, m)
		}
	case p < 3:
		if found {
			at++
		}
		require.NoError(t, c.c.Next())
		c.stepped(t, m, sorted, at)
	case p < 6:
		require.NoError(t, c.c.Previous())
		c.stepped(t, m, sorted, at-1)
	case p < 7:
		c.read(t, m, sorted)
	default: // it ends without a position, on the first key after the end
		if len(sorted) == 0 {
			return
		}
		end := m.r.Intn(len(sorted))
		n, err := c.c.CountUntil([]byte(sorted[end]), true)
		require.NoError(t, err)
		require.Equal(t, max(end+1-at, 0), n)
		require.False(t, c.c.Valid())
		c.on = false
	}
}

// stepped checks a cursor that should have moved to the key of index at.
func (c *modelCursor) stepped(t testing.TB, m *model, sorted []string, at int) {
	c.on, c.side = at >= 0 && at < len(sorted), 0
	require.Equal(t, c.on, c.c.Valid())
	if c.on {
		c.key = sorted[at]
		c.requireOn(t, m)
	}
}

func (c *modelCursor) requireOn(t testing.TB, m *model) {
	k, err := c.c.Key()
	require.NoError(t, err)
	require.True(t, string(k) == c.key)
	v, err := c.c.Value()
	require.NoError(t, err)
	require.True(t, bytes.Equal(v, m.ref[c.key]))
}

// read reads the entry the cursor stands on. When it is gone, the cursor goes
// to the one after it, or to the last one.
func (c *modelCursor) read(t testing.TB, m *model, sorted []string) {
	if _, found := c.from(sorted); found {
		c.requireOn(t, m)
		return
	}
	_, err := c.c.Key()
	require.ErrorIs(t, err, ErrKeyNotFound)
	if at, found := slices.BinarySearch(sorted, c.key); found {
		return
	} else if at < len(sorted) {
		c.key, c.side = sorted[at], 1
	} else if at > 0 {
		c.key, c.side = sorted[at-1], -1
	} else {
		c.on = false
	}
}

// TestCursor_AcrossBalances keeps up to six cursors of the write transaction
// open on the tree it changes. Every move yields the neighbour of the key the
// cursor stood on, be that key still there or not. Some writes take their key
// from a cursor, as a slice of the page it pins. A write lets go of the pages of
// all cursors, whatever their state, and so does the end of the transaction.
// The rollback of a savepoint leaves the cursors where they stood, also when
// the tree was dropped meanwhile.
func TestCursor_AcrossBalances(t *testing.T) {
	for _, ps := range []uint32{512, 1024, 4096} {
		for _, kind := range modelKinds {
			for seed := int64(1); seed <= modelSeeds(); seed++ {
				t.Run(fmt.Sprintf("%d/%s/%d", ps, kind, seed), func(t *testing.T) {
					db := openModelDB(t, Options{PageSize: ps})
					m := newModel(t, db, kind, seed)
					r := m.r
					var curs []*modelCursor
					tx, err := db.BeginWrite()
					require.NoError(t, err)
					defer func() { _ = tx.Rollback() }()
					ref, keys := map[string][]byte{}, []string{} // as the transaction began
					for i := range modelOps() {
						if r.Intn(20) == 0 {
							ref, keys := maps.Clone(m.ref), slices.Clone(m.keys)
							sp, err := tx.Savepoint()
							require.NoError(t, err)
							for range r.Intn(3) {
								m.step(t, tx)
							}
							if r.Intn(2) == 0 {
								require.NoError(t, tx.DeleteNamespace("t"))
								requireNoPins(t, db.pager)
								for _, c := range curs {
									require.ErrorIs(t, c.c.Next(), ErrNamespaceNotFound)
								}
							}
							require.NoError(t, tx.RollbackToSavepoint(sp))
							require.NoError(t, tx.ReleaseSavepoint(sp))
							m.ref, m.keys = ref, keys
						} else if own := i % 7; own < 2 && len(curs) > 0 && curs[0].c.state == cursorValid {
							k, err := curs[0].c.Key()
							require.NoError(t, err)
							if key := bytes.Clone(k); own == 0 {
								v := modelValue(r, len(k), m.u, m.lim)
								require.NoError(t, tx.Put(m.ns, k, v))
								m.set(key, v)
							} else {
								require.NoError(t, tx.Delete(m.ns, k))
								m.unset(key)
							}
						} else {
							m.step(t, tx)
						}
						requireNoPins(t, db.pager)
						sorted := slices.Sorted(maps.Keys(m.ref))
						if len(curs) < 6 && r.Intn(4) == 0 && len(sorted) > 0 {
							c := &modelCursor{c: tx.NewCursor(m.ns)}
							c.seek(t, sorted[r.Intn(len(sorted))])
							curs = append(curs, c)
						}
						r.Shuffle(len(curs), func(a, b int) { curs[a], curs[b] = curs[b], curs[a] })
						curs = slices.DeleteFunc(curs, func(c *modelCursor) bool {
							if r.Intn(3) == 0 {
								c.use(t, m, sorted)
							}
							if r.Intn(40) == 0 {
								c.c.Close()
								return true
							}
							return false
						})
						if r.Intn(40) > 0 {
							continue
						}
						for _, c := range curs { // some are left open on a neighbour
							if c.on {
								c.read(t, m, sorted)
							}
						}
						if r.Intn(4) > 0 {
							require.NoError(t, tx.Commit())
							ref, keys = maps.Clone(m.ref), slices.Clone(m.keys)
						} else {
							require.NoError(t, tx.Rollback())
							m.ref, m.keys = maps.Clone(ref), slices.Clone(keys)
						}
						requireNoPins(t, db.pager)
						require.NoError(t, db.IntegrityCheck())
						tx, err = db.BeginWrite()
						require.NoError(t, err)
						for _, c := range curs {
							require.ErrorIs(t, c.c.Next(), ErrTxClosed)
							c.c.Close()
						}
						curs = curs[:0]
					}
					for _, c := range curs {
						c.c.Close()
					}
					requireModel(t, &tx.ReadTx, m.ns, m.ref)
				})
			}
		}
	}
}

// Readers walk their snapshots while a writer with a small cache balances trees
// of three levels, spills and checkpoints. In slab mode a page that is given
// back too early is overwritten at once, and -race sees it.
func TestBalance_BesideReaders(t *testing.T) {
	globalPageSlab.Reset()
	globalPageSlab.Init(4096, 256)
	t.Cleanup(globalPageSlab.Reset) // after the database is closed
	db, err := testOpen(t, filepath.Join(t.TempDir(), "t.db"), Options{CacheSize: 20, UsePageSlab: true, NoCommitSync: true})
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	createNamespaces(t, db, "t", "count")
	ns, err := db.getNamespaceLocked("t")
	require.NoError(t, err)
	count, err := db.getNamespaceLocked("count")
	require.NoError(t, err)
	key := func(i int) []byte {
		return append(binary.BigEndian.AppendUint32(nil, uint32(i)), bytes.Repeat([]byte{byte(i)}, 300+i%600)...)
	}

	var done atomic.Bool
	walk := func() error {
		rtx, err := db.BeginRead()
		if err != nil {
			return err
		}
		defer func() { _ = rtx.Rollback() }()
		want, err := rtx.Get(count, []byte("n"))
		if err != nil {
			return err
		}
		c := rtx.NewCursor(ns)
		defer c.Close()
		n := 0
		for err = c.First(); err == nil && c.Valid(); err = c.Next() {
			k, err := c.Key()
			if err != nil {
				return err
			}
			if i := int(binary.BigEndian.Uint32(k)); !bytes.Equal(k, key(i)) {
				return fmt.Errorf("key %d is damaged", i)
			}
			n++
		}
		if err == nil && n != int(binary.BigEndian.Uint32(want)) {
			err = fmt.Errorf("%d entries, want %d", n, binary.BigEndian.Uint32(want))
		}
		return err
	}
	commit := func(tx *WriteTx, n int) {
		require.NoError(t, tx.Put(count, []byte("n"), binary.BigEndian.AppendUint32(nil, uint32(n))))
		require.NoError(t, tx.Commit())
	}
	tx, err := db.BeginWrite()
	require.NoError(t, err)
	commit(tx, 0)
	readers := make(chan error, 3)
	var wg sync.WaitGroup
	defer func() {
		done.Store(true)
		wg.Wait()
	}()
	for range cap(readers) {
		wg.Go(func() {
			var err error
			for err == nil && !done.Load() {
				err = walk()
			}
			readers <- err
		})
	}

	r := rand.New(rand.NewSource(1))
	live := map[int]bool{}
	depth := 0
	for round := range 300 {
		tx, err := db.BeginWrite()
		require.NoError(t, err)
		from := r.Intn(4000)
		for i := from; i < from+60; i++ { // grow for a while, then shrink
			if k := key(i); round%20 < 13 {
				require.NoError(t, tx.Put(ns, k, []byte("v")))
				live[i] = true
			} else if live[i] {
				require.NoError(t, tx.Delete(ns, k))
				delete(live, i)
			}
		}
		depth = max(depth, treeDepth(t, writerBtree(tx, ns)))
		commit(tx, len(live))
		if round%5 == 4 {
			if err := db.Checkpoint(CheckpointPassive); err != nil {
				require.ErrorIs(t, err, ErrBusy)
			}
		}
	}
	done.Store(true)
	for range cap(readers) {
		require.NoError(t, <-readers)
	}
	require.GreaterOrEqual(t, depth, 3)
	require.NoError(t, walk())
	require.NoError(t, db.IntegrityCheck())
}
