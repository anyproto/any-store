package btree

import (
	"encoding/binary"
	"fmt"
	"math/rand"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// k encodes n as a 4-byte big-endian key (byte order == numeric order).
func k(n uint32) []byte { return binary.BigEndian.AppendUint32(nil, n) }

// TestRangeFraction_Interpolation checks that B-tree page interpolation estimates
// range fractions within a usable tolerance for the planner. A small page size
// forces a multi-level tree so the interior-node interpolation path is exercised.
func TestRangeFraction_Interpolation(t *testing.T) {
	db := tempDBWithPageSize(t, 512)

	const N = 2000
	tx, err := db.BeginWrite()
	require.NoError(t, err)
	ns, err := tx.CreateNamespace("t")
	require.NoError(t, err)
	for i := uint32(1); i <= N; i++ {
		require.NoError(t, tx.Put(ns, k(i), []byte{0}))
	}
	require.NoError(t, tx.Commit())

	rtx, err := db.BeginRead()
	require.NoError(t, err)
	defer func() { _ = rtx.Rollback() }()
	ns, err = db.getNamespaceLocked("t")
	require.NoError(t, err)
	cur := rtx.NewCursor(ns)
	defer cur.Close()

	// Sanity: the tree is multi-level (otherwise interpolation is trivial).
	// (512-byte pages with 2000 keys gives at least 2 levels.)

	cases := []struct {
		name      string
		low, high []byte
		want      float64
		tol       float64
	}{
		{"full unbounded", nil, nil, 1.0, 0.0},
		{"lower half", nil, k(N / 2), 0.5, 0.08},
		{"upper half (one-sided $gt)", k(N / 2), nil, 0.5, 0.08},
		{"middle 50%", k(N / 4), k(3 * N / 4), 0.5, 0.10},
		{"first decile", nil, k(N / 10), 0.1, 0.06},
		{"last decile ($gt)", k(9 * N / 10), nil, 0.1, 0.06},
		{"narrow 1%", k(N/2 - 10), k(N/2 + 10), 0.01, 0.05},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f, err := cur.RangeFraction(tc.low, tc.high)
			require.NoError(t, err)
			assert.InDelta(t, tc.want, f, tc.tol,
				"RangeFraction(%v..%v) = %v, want ~%v", tc.low, tc.high, f, tc.want)
		})
	}

	// Inverted / empty range clamps to 0 (never negative).
	f, err := cur.RangeFraction(k(3*N/4), k(N/4))
	require.NoError(t, err)
	assert.Equal(t, 0.0, f, "inverted range must clamp to 0")

	// Monotonic ranks: keyRank is non-decreasing in the key.
	prev := -1.0
	for i := uint32(0); i <= 10; i++ {
		r, err := cur.keyRank(k(i * (N / 10)))
		require.NoError(t, err)
		assert.GreaterOrEqual(t, r, prev-1e-9, "keyRank must be monotonic")
		prev = r
	}
}

// TestRangeFraction_Skew validates the central design claim: page interpolation
// measures the physical KEY space (where the balanced tree spends its pages), not
// the numeric VALUE domain, so a tight cluster of keys is reported by its share of
// entries — not its tiny share of the value range. A value-domain min/max
// interpolation would call the cluster ~0% here; interpolation must call it ~90%.
func TestRangeFraction_Skew(t *testing.T) {
	db := tempDBWithPageSize(t, 512)

	tx, err := db.BeginWrite()
	require.NoError(t, err)
	ns, err := tx.CreateNamespace("t")
	require.NoError(t, err)
	// 1800 keys densely clustered in [1_000_000, 1_001_800]; 200 keys sparsely
	// spread across the rest of the uint32 domain. The cluster is ~90% of entries
	// but a vanishing fraction of the value range.
	for i := uint32(0); i < 1800; i++ {
		require.NoError(t, tx.Put(ns, k(1_000_000+i), []byte{0}))
	}
	for i := uint32(0); i < 200; i++ {
		require.NoError(t, tx.Put(ns, k(i*20_000_000+1), []byte{0}))
	}
	require.NoError(t, tx.Commit())

	rtx, err := db.BeginRead()
	require.NoError(t, err)
	defer func() { _ = rtx.Rollback() }()
	ns, err = db.getNamespaceLocked("t")
	require.NoError(t, err)
	cur := rtx.NewCursor(ns)
	defer cur.Close()

	f, err := cur.RangeFraction(k(1_000_000), k(1_001_800))
	require.NoError(t, err)
	assert.InDelta(t, 0.9, f, 0.1,
		"cluster holding ~90%% of entries must estimate ~0.9, got %v", f)
}

// TestRangeFraction_EmptyTree returns 0 for any bounded range and a clean 1.0 for
// the fully-unbounded range on an empty namespace.
func TestRangeFraction_EmptyTree(t *testing.T) {
	db := tempDB(t)
	tx, err := db.BeginWrite()
	require.NoError(t, err)
	_, err = tx.CreateNamespace("t")
	require.NoError(t, err)
	require.NoError(t, tx.Commit())

	rtx, err := db.BeginRead()
	require.NoError(t, err)
	defer func() { _ = rtx.Rollback() }()
	ns, err := db.getNamespaceLocked("t")
	require.NoError(t, err)
	cur := rtx.NewCursor(ns)
	defer cur.Close()

	f, err := cur.RangeFraction(k(1), k(100))
	require.NoError(t, err)
	assert.Equal(t, 0.0, f)

	f, err = cur.RangeFraction(nil, nil)
	require.NoError(t, err)
	assert.Equal(t, 1.0, f)
}

// rangeRows is the number of rows RangeFraction gives for [low, high) of n.
func rangeRows(t *testing.T, cur *Cursor, low, high []byte, n int) float64 {
	t.Helper()
	f, err := cur.RangeFraction(low, high)
	require.NoError(t, err)
	return f * float64(n)
}

// Appends fill a leaf before they start the next one, so the last leaf can hold
// one entry. A range over the newest entries must not be taken for a share of a
// full leaf: with 512-byte pages one holds 40 entries here.
func TestRangeFraction_NewestOfAscending(t *testing.T) {
	db := tempDBWithPageSize(t, 512)
	createNamespaces(t, db, "t")
	ns, err := db.getNamespaceLocked("t")
	require.NoError(t, err)
	tx, err := db.BeginWrite()
	require.NoError(t, err)
	defer func() { require.NoError(t, tx.Rollback()) }()
	cur := tx.NewCursor(ns)
	defer cur.Close()

	for n := 1; n <= 6000; n++ {
		require.NoError(t, tx.Put(ns, k(uint32(n)), nil))
		if n < 3 {
			continue
		}
		newest := rangeRows(t, cur, k(uint32(n-2)), nil, n)
		require.LessOrEqual(t, newest, 9.0, "n=%d", n)
		require.GreaterOrEqual(t, newest, 1.0, "n=%d", n)
		last := rangeRows(t, cur, k(uint32(n)), nil, n)
		require.Greater(t, last, 0.0, "n=%d", n)
		require.LessOrEqual(t, last, newest, "n=%d", n)
	}
}

// The ranks keep the order of the keys on every shape of tree, from 0 at the
// first key to 1 after the last.
func TestKeyRank_Shapes(t *testing.T) {
	perm := func(n int) []int { return rand.New(rand.NewSource(1)).Perm(n) }
	seq := func(n int, f func(int) int) []int {
		s := make([]int, n)
		for i := range s {
			s[i] = f(i)
		}
		return s
	}
	for _, sh := range []struct {
		name string
		put  func(n int) []int
		keep func(i, n int) bool // nil: no deletes
	}{
		{"ascending", func(n int) []int { return seq(n, func(i int) int { return i }) }, nil},
		{"descending", func(n int) []int { return seq(n, func(i int) int { return n - 1 - i }) }, nil},
		{"random", perm, nil},
		{"newest deleted", func(n int) []int { return seq(n, func(i int) int { return i }) }, func(i, n int) bool { return i < n*2/3 }},
		{"oldest deleted", func(n int) []int { return seq(n, func(i int) int { return i }) }, func(i, n int) bool { return i >= n/3 }},
		{"thinned", perm, func(i, _ int) bool { return i%5 == 0 }},
	} {
		t.Run(sh.name, func(t *testing.T) {
			for _, n := range []int{1, 2, 3, 30, 40, 41, 42, 80, 81, 82, 120, 121, 700, 1641, 2000, 5000} {
				db := tempDBWithPageSize(t, 512)
				createNamespaces(t, db, "t")
				ns, err := db.getNamespaceLocked("t")
				require.NoError(t, err)
				tx, err := db.BeginWrite()
				require.NoError(t, err)
				for _, i := range sh.put(n) {
					require.NoError(t, tx.Put(ns, k(uint32(2*i+1)), nil))
				}
				var keys []uint32
				for i := range n {
					if sh.keep != nil && !sh.keep(i, n) {
						require.NoError(t, tx.Delete(ns, k(uint32(2*i+1))))
						continue
					}
					keys = append(keys, uint32(2*i+1))
				}
				if len(keys) == 0 {
					require.NoError(t, tx.Rollback())
					continue
				}

				cur := tx.NewCursor(ns)
				prev := 0.0
				for i, key := range keys {
					r, err := cur.keyRank(k(key))
					require.NoError(t, err)
					if i > 0 {
						require.Greater(t, r, prev, "n=%d key %d", n, i)
					}
					require.Less(t, r, 1.0, "n=%d key %d", n, i)
					between, err := cur.keyRank(k(key - 1))
					require.NoError(t, err)
					require.InDelta(t, r, between, 1e-12, "no entry between them")
					prev = r
				}
				first, err := cur.keyRank(k(keys[0]))
				require.NoError(t, err)
				require.Zero(t, first)
				require.Zero(t, rangeRows(t, cur, nil, k(0), n))
				end, err := cur.keyRank(k(uint32(2*n + 1)))
				require.NoError(t, err)
				require.InDelta(t, 1.0, end, 1e-12)
				require.InDelta(t, 0, rangeRows(t, cur, k(uint32(2*n+1)), nil, n), 1e-6)
				cur.Close()
				require.NoError(t, tx.Rollback())
			}
		})
	}
}

// The last two leaves count as much as they hold, whichever of them is the
// fuller one. A damaged file whose last two leaves are empty is refused.
func TestKeyRank_LastTwoLeaves(t *testing.T) {
	db := tempDBWithPageSize(t, 512)
	createNamespaces(t, db, "t")
	ns, err := db.getNamespaceLocked("t")
	require.NoError(t, err)
	tx, err := db.BeginWrite()
	require.NoError(t, err)
	defer func() { require.NoError(t, tx.Rollback()) }()
	leaves := func() (counts []int) {
		root, err := db.pager.getPage(ns.rootPage)
		require.NoError(t, err)
		defer db.pager.releasePage(root)
		for i := 0; root.header.isInterior() && i <= int(root.header.cellCount); i++ {
			c, err := root.childAt(i, len(root.data))
			require.NoError(t, err)
			pg, err := db.pager.getPage(c)
			require.NoError(t, err)
			require.True(t, pg.header.isLeaf())
			counts = append(counts, int(pg.header.cellCount))
			db.pager.releasePage(pg)
		}
		return counts
	}
	total := func() (n int) {
		for _, c := range leaves() {
			n += c
		}
		return n
	}
	// four full leaves, then the third loses half of its entries
	n := uint32(0)
	for len(leaves()) < 5 {
		n++
		require.NoError(t, tx.Put(ns, k(n), nil))
	}
	require.NoError(t, tx.Delete(ns, k(n)))
	for len(leaves()) > 4 {
		n--
		require.NoError(t, tx.Delete(ns, k(n)))
	}
	third := uint32(leaves()[0] + leaves()[1])
	gone := leaves()[2] / 2
	for i := range gone {
		require.NoError(t, tx.Delete(ns, k(third+1+uint32(i))))
	}
	require.Len(t, leaves(), 4)
	cur := tx.NewCursor(ns)
	defer cur.Close()

	// when, then
	for _, at := range []struct {
		key  uint32
		rank int
	}{{third + 1, int(third)}, {n - 5, total() - 6}, {n, total() - 1}} {
		r, err := cur.keyRank(k(at.key))
		require.NoError(t, err)
		require.InDelta(t, float64(at.rank)/float64(total()), r, 0.05, "leaves %v key %d", leaves(), at.key)
	}

	root, err := db.pager.getPage(ns.rootPage)
	require.NoError(t, err)
	for i := range 2 {
		c, err := root.childAt(int(root.header.cellCount)-1+i, len(root.data))
		require.NoError(t, err)
		pg, err := db.pager.getWritablePage(c)
		require.NoError(t, err)
		pg.header.cellCount = 0
		pg.header.serialize(pg.data)
		db.pager.releasePage(pg)
	}
	root.header.cellCount = 1 // the two empty leaves are all there is
	copy(root.data[root.cellPointerOffset():], root.data[root.cellPointerOffset()+4:][:2])
	db.pager.releasePage(root)
	// Only a root may be without cells (btree.c:5459-5464): the tree is damaged,
	// and no rank is computed from it.
	_, err = cur.RangeFraction(k(5), nil)
	require.ErrorIs(t, err, ErrCorrupt)
	requireNoPins(t, db.pager)
}

// The leaves before the last two weigh one each, those two as much as they hold
// against the fuller one.
func TestLastLeavesRank(t *testing.T) {
	for _, tc := range []struct {
		slot, n int
		within  float64
		cnt     [2]int
		want    float64
	}{
		{0, 1, 0, [2]int{40, 1}, 0},
		{0, 1, 0.5, [2]int{40, 1}, 20. / 41},
		{1, 1, 0, [2]int{40, 1}, 40. / 41},
		{1, 1, 1, [2]int{40, 1}, 1},
		{0, 3, 0.5, [2]int{20, 40}, 0.5 / 3.5},
		{1, 3, 1, [2]int{20, 40}, 2 / 3.5},
		{2, 3, 0, [2]int{20, 40}, 2 / 3.5},
		{2, 3, 0.5, [2]int{20, 40}, 2.25 / 3.5},
		{3, 3, 0.5, [2]int{20, 40}, 3 / 3.5},
		{3, 3, 0, [2]int{20, 0}, 1},
	} {
		require.InDelta(t, tc.want, lastLeavesRank(tc.slot, tc.n, tc.within, tc.cnt), 1e-12, "%+v", tc)
	}
}

// A rank reads the page of each level, and the last two leaves only under the
// last parent of leaves: for every key in a tree of two levels.
func TestKeyRank_PagesRead(t *testing.T) {
	for _, tc := range []struct {
		levels, n         int
		first, tenth, end int // pages read for the first key, one in the first tenth and one after the last
	}{
		{levels: 2, n: 500, first: 4, tenth: 4, end: 3},
		{levels: 3, n: 5000, first: 3, tenth: 3, end: 4},
	} {
		t.Run(fmt.Sprintf("%d levels", tc.levels), func(t *testing.T) {
			db := tempDBWithPageSize(t, 512)
			createNamespaces(t, db, "t")
			ns, err := db.getNamespaceLocked("t")
			require.NoError(t, err)
			tx, err := db.BeginWrite()
			require.NoError(t, err)
			for i := range uint32(tc.n) {
				require.NoError(t, tx.Put(ns, k(i), nil))
			}
			require.NoError(t, tx.Commit())
			tx, err = db.BeginWrite()
			require.NoError(t, err)
			defer func() { require.NoError(t, tx.Rollback()) }()
			cur := tx.NewCursor(ns)
			defer cur.Close()
			defer setWalReadFrameFaultHook(nil)
			read := func(key int) (pages int) {
				db.pager.writerCache.clear()
				setWalReadFrameFaultHook(func(uint32) error { pages++; return nil })
				_, err := cur.keyRank(k(uint32(key)))
				require.NoError(t, err)
				return pages
			}

			require.Equal(t, tc.first, read(0))
			require.Equal(t, tc.tenth, read(tc.n/10))
			require.Equal(t, tc.end, read(tc.n))
			requireNoPins(t, db.pager)
		})
	}
}
