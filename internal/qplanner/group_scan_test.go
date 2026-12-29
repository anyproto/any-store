package qplanner

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-store/v2/internal/btree"
	"github.com/anyproto/any-store/v2/query"
)

// The sort of n rows in groups of g costs as many small sorts, and holds one
// group: far below one sort of n, and equal to it for a single group but for
// the rows held.
func TestGroupSortCost(t *testing.T) {
	const n = 20000.0
	assert.InDelta(t, 1.0, groupSortCost(n, 1, 0), 1e-9, "groups of one row sort nothing")
	assert.InDelta(t, n/5*sortCost(5)+5, groupSortCost(n, 5, 0), 1e-6)
	assert.InDelta(t, inMemorySortCost(n, 0), groupSortCost(n, n, 0), 1e-6, "one group is the whole sort")
	assert.InDelta(t, inMemorySortCost(n, 50), groupSortCost(n, 2*n, 50), 1e-6, "a group is no larger than the rows")
	assert.Less(t, groupSortCost(n, 1000, 0), inMemorySortCost(n, 0))
	assert.InDelta(t, n/1000*boundedSortCost(1000, 50)+50, groupSortCost(n, 1000, 50), 1e-6, "the LIMIT's heap bounds each group")
}

// groupScan sizes the groups from what is exact, then from the sketch, then
// from SQLite's defaults, and under a LIMIT reads to the end of the group
// that holds the last needed row, plus the row that ends it.
func TestGroupScan(t *testing.T) {
	const pop = 20000.0
	params := &PlanParams{}
	partial := func(info *IndexInfo, sk *IndexSketch, matched uint8) *CBOIndex {
		return &CBOIndex{Info: info, Sketch: sk, PartialSort: true, GroupFields: matched}
	}
	single := &IndexInfo{Name: "m", FieldNames: []string{"m"}}

	t.Run("sketch", func(t *testing.T) {
		idx := partial(single, groupSketch(20000, 5, 0), 1)
		rows, group, _ := groupScan(params, idx, 50, pop)
		assert.InEpsilon(t, 5, group, 0.2)
		assert.InDelta(t, 51, rows, 6)
	})
	t.Run("groups larger than the need", func(t *testing.T) {
		rows, group, _ := groupScan(params, partial(single, groupSketch(20000, 1000, 0), 1), 50, pop)
		assert.InEpsilon(t, 1000, group, 0.2)
		assert.InDelta(t, group+1, rows, 1e-6)
	})
	t.Run("one value", func(t *testing.T) {
		rows, group, _ := groupScan(params, partial(single, groupSketch(0, 1, 20000), 1), 50, pop)
		assert.Equal(t, pop, group)
		assert.Equal(t, pop, rows, "the limit's rows cost the whole group")
	})
	t.Run("a narrower range caps the group", func(t *testing.T) {
		rows, group, _ := groupScan(params, partial(single, groupSketch(20000, 1000, 0), 1), 50, 300)
		assert.Equal(t, 300.0, group)
		assert.Equal(t, 300.0, rows)
	})
	t.Run("unique full key", func(t *testing.T) {
		unique := &IndexInfo{Name: "u", FieldNames: []string{"u"}, Unique: true}
		rows, group, _ := groupScan(params, partial(unique, mockSketch(900), 1), 50, pop)
		assert.Equal(t, 1.0, group)
		assert.Equal(t, 51.0, rows)
		// A prefix of a unique compound key is no key.
		uab := &IndexInfo{Name: "uab", FieldNames: []string{"a", "b"}, Unique: true}
		_, group, _ = groupScan(params, partial(uab, nil, 1), 50, pop)
		assert.Equal(t, 10.0, group)
	})
	t.Run("no statistics", func(t *testing.T) {
		for groupEnd, want := range map[uint8]float64{1: 10, 2: 9, 5: 6, 6: 5, 9: 5} {
			wide := &IndexInfo{Name: "w", FieldNames: make([]string, 9)}
			_, group, _ := groupScan(params, partial(wide, nil, groupEnd), 50, pop)
			assert.Equal(t, want, group, "fields=%d", groupEnd)
			// A sketch with no entry count is no statistics either.
			_, group, _ = groupScan(params, partial(wide, mockSketch(7), groupEnd), 50, pop)
			assert.Equal(t, want, group, "fields=%d", groupEnd)
		}
		rows, _, _ := groupScan(params, partial(single, nil, 1), 50, pop)
		assert.Equal(t, 51.0, rows)
		rows, _, _ = groupScan(params, partial(single, nil, 1), 55, pop)
		assert.Equal(t, 61.0, rows)
	})
}

// groupScanOn prices the group-wise scan of a single-field index tree for
// a need, over the bounds cond gives it.
func groupScanOn(rtx *btree.ReadTx, ns *btree.Namespace, sk *IndexSketch, info *IndexInfo, sort, cond string, need, pop float64) (rows, group float64) {
	params := &PlanParams{Tx: rtx, Sorter: query.MustParseSort(sort, "name")}
	idx := &CBOIndex{Info: info, Reverse: info.Reverse, Sketch: sk, Ns: ns, PartialSort: true, GroupFields: 1, ScalarProven: true}
	if cond != "" {
		idx.Bounds, idx.BoundFields = ComputeSingleFieldBounds(info, mustParseBounds(info.FieldNames[0], cond)), 1
	}
	rows, group, _ = groupScan(params, idx, need, pop)
	return rows, group
}

// probeOn is a probe of the tree with leaves to read.
func probeOn(t *testing.T, rtx *btree.ReadTx, ns *btree.Namespace, leaves int) *groupProbe {
	t.Helper()
	p := &groupProbe{budget: probeBudget{Context: context.Background(), left: leaves * leafBytes}}
	p.src = CursorSource{Ctx: &p.budget, Tx: rtx, Ns: ns}
	p.cur = p.src.NewCursor()
	t.Cleanup(p.cur.Close)
	return p
}

// Under a LIMIT groupScan locates the limit's last row on the tree: the
// heavy value when the scan starts there, the limit's rows and one more when
// it starts at the distinct values.
func TestGroupScan_FirstGroup(t *testing.T) {
	const heavy, light = 1400, 600
	// Value 0 in heavy entries, then light distinct values.
	values, counts := []any{0}, []int{heavy}
	for v := 1; v <= light; v++ {
		values, counts = append(values, v), append(counts, 1)
	}
	rtx, ns, sk := groupTree(t, false, values, counts)
	info := &IndexInfo{Name: "v", FieldNames: []string{"v"}}
	scan := func(sort string, cond string, pop float64) (rows, group float64) {
		return groupScanOn(rtx, ns, sk, info, sort, cond, 50, pop)
	}
	const all = heavy + light
	// A group past groupCount entries is sized by its sketch bucket, which
	// a few of the distinct values share.
	const shape = 0.01

	rows, group := scan("v", "", all)
	assert.InEpsilon(t, heavy+1, rows, shape, "ascending: the limit's rows cost the heavy group")
	assert.InEpsilon(t, heavy, group, shape)

	rows, group = scan("-v", "", all)
	assert.Equal(t, 51.0, rows, "descending: the scan starts at the distinct values")
	assert.Less(t, group, 5.0)

	// Bounds move the entry key: past the heavy value, and onto it.
	rows, _ = scan("v", `{"v":{"$gt":0}}`, all)
	assert.Equal(t, 51.0, rows, "an exclusive start steps over the heavy group")
	rows, _ = scan("v", `{"v":{"$gte":0}}`, all)
	assert.InEpsilon(t, heavy+1, rows, shape)
	rows, _ = scan("-v", `{"v":{"$lte":0}}`, all)
	assert.InEpsilon(t, heavy, rows, shape, "an inclusive end lands on the heavy group's last entry")
	rows, _ = scan("-v", `{"v":{"$lt":300}}`, all)
	assert.Equal(t, 51.0, rows)

	// A point with no entry is stepped over, as the scan steps over it: the
	// reverse scan of these points enters at the heavy value, not at the
	// index's last key.
	rows, _ = scan("-v", `{"v":{"$in":[0,999999]}}`, all)
	assert.InEpsilon(t, heavy, rows, shape)
	rows, _ = scan("v", `{"v":{"$in":[-5,-4,0]}}`, all)
	assert.InEpsilon(t, heavy, rows, shape)
	// Points with no entry at all: the scan reads nothing.
	rows, _ = scan("v", `{"v":{"$in":[-5,-4,-3]}}`, all)
	assert.Zero(t, rows)
	// A range that ends before the limit is met is read whole.
	rows, group = scan("v", `{"v":{"$gt":580}}`, all)
	assert.Equal(t, 20.0, rows)
	assert.LessOrEqual(t, group, 20.0)
	// And holds what the probe counted in it, whatever it was rated at.
	rows, _ = scan("v", `{"v":{"$gt":580}}`, 5)
	assert.Equal(t, 20.0, rows)
	rows, _ = scan("v", `{"v":{"$gte":0}}`, 300)
	assert.Equal(t, 50.0+groupCount, rows, "the limit's entries and the entries counted behind them")

	// Without the tree the average group prices the scan: heavy weighs in by
	// its share of the entries.
	params := &PlanParams{Sorter: query.MustParseSort("-v", "name")}
	rows, _, _ = groupScan(params, &CBOIndex{Info: info, Sketch: sk, PartialSort: true, GroupFields: 1}, 50, all)
	assert.Greater(t, rows, 900.0)
}

// What a LIMIT reads is decided by where its last row falls, whatever lies
// before it: rare values before a heavy one cost the heavy group, groups
// that hold the limit's rows stop the scan before it.
func TestGroupScan_HeavyGroupAfterTheFirst(t *testing.T) {
	const rare, heavy, light = 30, 1400, 600
	// A few entries of 0, one of 0.5, heavy entries of 1, then distinct
	// values.
	values, counts := []any{0, 0.5, 1}, []int{rare, 1, heavy}
	for v := 2; v < light; v++ {
		values, counts = append(values, v), append(counts, 1)
	}
	rtx, ns, sk := groupTree(t, false, values, counts)
	info := &IndexInfo{Name: "v", FieldNames: []string{"v"}}
	const all = rare + 1 + heavy + light - 2
	scan := func(sort, cond string, need float64) (rows, group float64) {
		return groupScanOn(rtx, ns, sk, info, sort, cond, need, all)
	}
	const shape = 0.01

	rows, group := scan("v", "", 50)
	assert.InEpsilon(t, rare+1+heavy+1, rows, shape, "the limit's rows run into the heavy group")
	assert.InEpsilon(t, heavy, group, shape)
	rows, group = scan("v", "", 10)
	assert.Equal(t, rare+1.0, rows, "the first group covers the need")
	assert.Equal(t, float64(rare), group)
	rows, _ = scan("v", "", rare)
	assert.Equal(t, rare+1.0, rows)
	rows, _ = scan("v", "", rare+1)
	assert.Equal(t, rare+2.0, rows, "the one entry of 0.5 is the limit's last")
	// The points of an $in are its groups: the value between them is
	// stepped over, as the scan steps over it.
	rows, _ = scan("v", `{"v":{"$in":[0,1]}}`, 50)
	assert.InEpsilon(t, rare+heavy, rows, shape)
	rows, _ = scan("-v", `{"v":{"$in":[0,1,7]}}`, 50)
	assert.InEpsilon(t, 1+heavy, rows, shape)
	// From the other end the heavy value is hundreds of groups away.
	rows, group = scan("-v", "", 50)
	assert.Equal(t, 51.0, rows)
	assert.Less(t, group, 5.0)
	// The range ends before the heavy value: nothing more to read.
	rows, _ = scan("-v", `{"v":{"$lt":1}}`, 50)
	assert.Equal(t, rare+1.0, rows, "the range holds two small groups")
}

// The shapes a sketch misjudges, hash bucket by hash bucket, are read off
// the tree: equal groups that share buckets, a value heavier than the rest
// behind groups that hold the limit's rows, and behind ones that do not.
func TestGroupScan_LocatesTheLimit(t *testing.T) {
	info := &IndexInfo{Name: "v", FieldNames: []string{"v"}}
	tree := func(head []int, tail, size int) (func(sort string, need float64) (float64, float64), int) {
		counts := append([]int(nil), head...)
		for range tail {
			counts = append(counts, size)
		}
		values, all := make([]any, len(counts)), 0
		for i, c := range counts {
			values[i] = 3e7 + float64(i)
			all += c
		}
		rtx, ns, sk := groupTree(t, false, values, counts)
		return func(sort string, need float64) (float64, float64) {
			return groupScanOn(rtx, ns, sk, info, sort, "", need, float64(all))
		}, all
	}

	// 200 groups of 100: one group and the row behind it, from either end.
	scan, _ := tree(nil, 200, 100)
	for _, sort := range []string{"v", "-v"} {
		rows, group := scan(sort, 50)
		assert.Equal(t, 101.0, rows, sort)
		assert.Equal(t, 100.0, group, sort)
	}
	// 800 groups of 300, more than a group per bucket.
	scan, _ = tree(nil, 800, 300)
	rows, _ := scan("v", 10)
	assert.Equal(t, 301.0, rows)
	// A value of 550 among groups of 100, behind 5 entries.
	scan, _ = tree([]int{5, 550}, 500, 100)
	rows, _ = scan("v", 50)
	assert.Equal(t, 5+550+1.0, rows)
	// One entry, then 30% of the level: past groupCount entries a group is
	// sized by its sketch bucket, which other groups may share.
	scan, _ = tree([]int{1, 2143}, 50, 100)
	rows, _ = scan("v", 50)
	assert.InDelta(t, 1+2143+1, rows, 200)
	assert.GreaterOrEqual(t, rows, 1+2143+1.0)
	// Three rare values, then 30% of the level, 15% behind it.
	scan, _ = tree([]int{5, 5, 5, 27273, 13636}, 500, 100)
	rows, group := scan("v", 50)
	assert.InDelta(t, 15+27273+1, rows, 300)
	assert.GreaterOrEqual(t, rows, 15+27273+1.0)
	assert.InDelta(t, 27273, group, 300)
	rows, _ = scan("v", 15)
	assert.Equal(t, 16.0, rows, "the rare values hold the limit's rows")
	rows, _ = scan("-v", 50)
	assert.Equal(t, 101.0, rows)
	// The heavy value third, behind two groups that hold the limit's rows.
	scan, _ = tree([]int{100, 100, 5000}, 500, 100)
	rows, _ = scan("v", 50)
	assert.Equal(t, 101.0, rows)
	rows, _ = scan("v", 150)
	assert.Equal(t, 201.0, rows)
	rows, _ = scan("v", 201)
	assert.InDelta(t, 200+5000+1, rows, 300)
	assert.GreaterOrEqual(t, rows, 200+5000+1.0)

	// A need past entryWalk is located that far and priced from the sketch
	// beyond: groups of 5 here.
	scan, _ = tree(nil, 4000, 5)
	rows, group = scan("v", 5000)
	assert.InDelta(t, 5001, rows, 120)
	assert.InDelta(t, 5, group, 2)
	// Located in the heavy group, which the sketch then does not add again.
	scan, all := tree([]int{5000}, 3000, 1)
	rows, _ = scan("v", 6000)
	assert.InDelta(t, 6001, rows, 60)
	assert.Less(t, rows, float64(all))
}

// The entries of a group weigh in by their count, whatever their keys weigh
// in the tree: a field most documents lack is a group of short keys among
// long ones, in far fewer leaves than its share of the entries.
func TestGroupScan_ShortKeysAmongLong(t *testing.T) {
	const lacking, long = 6000, 3000
	values, counts := []any{nil}, []int{lacking}
	for v := range long {
		values, counts = append(values, fmt.Sprintf("%0200d", v)), append(counts, 1)
	}
	rtx, ns, sk := groupTree(t, false, values, counts)
	info := &IndexInfo{Name: "v", FieldNames: []string{"v"}}
	const all = lacking + long
	rows, group := groupScanOn(rtx, ns, sk, info, "v", "", 10, all)
	assert.InDelta(t, lacking+1, rows, 20)
	assert.GreaterOrEqual(t, rows, lacking+1.0)
	assert.InDelta(t, lacking, group, 20)
	rows, _ = groupScanOn(rtx, ns, sk, info, "-v", "", 10, all)
	assert.Equal(t, 11.0, rows)
	// The other way round: a group of long keys among short ones.
	values, counts = []any{strings.Repeat("x", 200)}, []int{lacking}
	for v := range long {
		values, counts = append(values, fmt.Sprintf("y%04d", v)), append(counts, 1)
	}
	rtx, ns, sk = groupTree(t, false, values, counts)
	rows, _ = groupScanOn(rtx, ns, sk, info, "v", "", 10, all)
	assert.InDelta(t, lacking+1, rows, 20)
}

// spanCount counts a span it finds the end of within groupCount entries,
// and reports a longer one without walking it.
func TestSpanCount(t *testing.T) {
	// Values 0..2999, one entry each, then 5000 entries of 3000.
	values, counts := make([]any, 3001), make([]int, 3001)
	for v := range values {
		values[v], counts[v] = v, 1
	}
	counts[3000] = 5000
	rtx, ns, _ := groupTree(t, false, values, counts)
	p := probeOn(t, rtx, ns, 1<<20)
	cur := p.cur
	at := func(v int) []byte { return anyenc.AppendAnyValue(nil, v) }
	// [lo, hi) over whole values: hi-lo entries.
	for _, tc := range []struct{ lo, hi, want int }{
		{10, 10, 0}, {10, 11, 1}, {10, 42, 32}, {10, 43, 33}, {10, 44, 34},
		{0, 1023, 1023}, {0, 1024, 1024}, {2990, 3000, 10},
	} {
		n, more, err := p.spanCount(at(tc.lo), true, at(tc.hi), false)
		require.NoError(t, err)
		assert.Equal(t, tc.want, n, "[%d,%d)", tc.lo, tc.hi)
		assert.False(t, more, "[%d,%d)", tc.lo, tc.hi)
	}
	for _, tc := range []struct{ lo, hi int }{{0, 1025}, {0, 2500}, {2990, 3001}} {
		n, more, err := p.spanCount(at(tc.lo), true, at(tc.hi), false)
		require.NoError(t, err)
		assert.Equal(t, groupCount, n, "[%d,%d)", tc.lo, tc.hi)
		assert.True(t, more, "[%d,%d)", tc.lo, tc.hi)
	}
	// Edges on entries: included as told.
	first, err := func() ([]byte, error) {
		if err := cur.Seek(at(10)); err != nil {
			return nil, err
		}
		k, err := cur.Key()
		return bytes.Clone(k), err
	}()
	require.NoError(t, err)
	n, _, err := p.spanCount(first, true, first, true)
	require.NoError(t, err)
	assert.Equal(t, 1, n)
	n, _, err = p.spanCount(first, false, first, true)
	require.NoError(t, err)
	assert.Zero(t, n)
	n, _, err = p.spanCount(first, true, first, false)
	require.NoError(t, err)
	assert.Zero(t, n)
	n, _, err = p.spanCount(first, false, at(13), false)
	require.NoError(t, err)
	assert.Equal(t, 2, n)
	// Past the tree's last entry.
	n, more, err := p.spanCount(at(9000), true, at(9001), false)
	require.NoError(t, err)
	assert.Zero(t, n)
	assert.False(t, more)
}

// Bounds that cut one group into pieces: the scan reads the pieces as that
// one group.
func TestGroupScan_GroupAcrossBounds(t *testing.T) {
	db, err := btree.Open(filepath.Join(t.TempDir(), "group.db"), btree.Options{PageSize: 4096, CacheSize: 128, InMemory: true})
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	wtx, err := db.BeginWrite()
	require.NoError(t, err)
	ns, err := wtx.CreateNamespace("idx")
	require.NoError(t, err)
	sk := NewIndexSketch(DefaultSketchSize, 2)
	pair := func(a, b int) []byte { return anyenc.AppendAnyValue(anyenc.AppendAnyValue(nil, a), b) }
	doc := 0
	put := func(a, b, n int) {
		for range n {
			key := anyenc.AppendAnyValue(pair(a, b), fmt.Sprintf("d%05d", doc))
			doc++
			require.NoError(t, wtx.Put(ns, key, IndexValueScalar))
			sk.Increment(0, anyenc.AppendAnyValue(nil, a))
			sk.Increment(1, pair(a, b))
		}
	}
	// a=1 holds b=1 (30 entries), b=2 (500), b=3 (100); other values of a
	// around it.
	put(0, 1, 40)
	put(1, 1, 30)
	put(1, 2, 500)
	put(1, 3, 100)
	put(1, 12, 10)
	for a := 2; a < 300; a++ {
		put(a, 1, 3)
	}
	require.NoError(t, wtx.Commit())
	rtx, err := db.BeginRead()
	require.NoError(t, err)
	t.Cleanup(func() { _ = rtx.Rollback() })

	scan := func(sort string, need float64, points ...[2]int) (rows, group float64) {
		params := &PlanParams{Tx: rtx, Sorter: query.MustParseSort(sort, "name")}
		idx := &CBOIndex{
			Info:   &IndexInfo{Name: "ab", FieldNames: []string{"a", "b"}},
			Sketch: sk, Ns: ns, PartialSort: true, GroupFields: 1, BoundFields: 2, ScalarProven: true,
		}
		for _, pt := range points {
			k := pair(pt[0], pt[1])
			idx.Bounds = append(idx.Bounds, query.Bound{Start: k, End: k, StartInclude: true, EndInclude: true})
		}
		rows, group, _ = groupScan(params, idx, need, 1000)
		return rows, group
	}
	// The limit's last row lies in the first piece: the second is read too.
	rows, group := scan("a", 10, [2]int{1, 1}, [2]int{1, 3})
	assert.Equal(t, 130.0, rows)
	assert.Equal(t, 130.0, group)
	// It lies in the second piece: the first is the group's as well.
	rows, group = scan("a", 50, [2]int{1, 1}, [2]int{1, 3})
	assert.Equal(t, 130.0, rows)
	assert.Equal(t, 130.0, group)
	rows, group = scan("-a", 50, [2]int{1, 1}, [2]int{1, 3})
	assert.Equal(t, 130.0, rows)
	assert.Equal(t, 130.0, group)
	rows, group = scan("-a", 120, [2]int{1, 1}, [2]int{1, 3})
	assert.Equal(t, 130.0, rows)
	assert.Equal(t, 130.0, group)
	// A piece of another group before them is not.
	rows, group = scan("a", 60, [2]int{0, 1}, [2]int{1, 1}, [2]int{1, 3})
	assert.Equal(t, 170.0, rows)
	assert.Equal(t, 130.0, group)
	rows, group = scan("a", 75, [2]int{0, 1}, [2]int{1, 1}, [2]int{1, 3})
	assert.Equal(t, 170.0, rows)
	assert.Equal(t, 130.0, group)
	// The next piece belongs to another group: the scan stops at its first
	// row.
	rows, group = scan("a", 10, [2]int{0, 1}, [2]int{1, 3})
	assert.Equal(t, 41.0, rows)
	assert.Equal(t, 40.0, group)
	rows, _ = scan("-a", 10, [2]int{0, 1}, [2]int{1, 3})
	assert.Equal(t, 101.0, rows)
}

// A probe reads a bounded number of leaves, whatever the keys weigh: a walk
// that runs out is located where it ended, the rest of the need priced from
// the sketch, and a group it cannot count is sized by its bucket.
func TestGroupScan_ProbeBudget(t *testing.T) {
	// One entry per value, 1000 bytes each: a few entries per leaf.
	const n = 600
	values, counts := make([]any, n), make([]int, n)
	for v := range values {
		values[v], counts[v] = fmt.Sprintf("%01000d", v), 1
	}
	rtx, ns, sk := groupTree(t, false, values, counts)
	info := &IndexInfo{Name: "v", FieldNames: []string{"v"}}
	rows, _ := groupScanOn(rtx, ns, sk, info, "v", "", 10, n)
	assert.Equal(t, 11.0, rows, "a short walk fits")
	// The limit's last row lies past the budget: the values are distinct, so
	// the rest of the need costs its entries.
	rows, _ = groupScanOn(rtx, ns, sk, info, "v", "", 500, n)
	assert.InDelta(t, 501, rows, 10)
	rows, _ = groupScanOn(rtx, ns, sk, info, "-v", "", 500, n)
	assert.InDelta(t, 501, rows, 10)
	// A group of such keys: located, too many leaves to count, sized by
	// its bucket.
	const group = 300
	grtx, gns, gsk := groupTree(t, false, []any{strings.Repeat("g", 1000), strings.Repeat("h", 1000)}, []int{group, 5})
	rows, size := groupScanOn(grtx, gns, gsk, info, "v", "", 10, group+5)
	assert.Equal(t, group+1.0, rows)
	assert.Equal(t, float64(group), size)
	// The walk ends inside that group: the bucket prices what is left of it.
	rows, size = groupScanOn(grtx, gns, gsk, info, "v", "", 280, group+5)
	assert.InDelta(t, group+1, rows, 5)
	assert.InDelta(t, group, size, 5)

	// The budget itself: a cursor that left its leaves fails, and stays
	// failed; a spent probe reads nothing.
	p := probeOn(t, rtx, ns, 3)
	require.NoError(t, p.cur.First())
	assert.ErrorIs(t, p.cur.Skip(n-1), errProbeBudget)
	assert.ErrorIs(t, p.cur.Skip(n-1), errProbeBudget)
	require.True(t, p.spent())
	c, more, err := p.spanCount(anyenc.AppendAnyValue(nil, ""), true, anyenc.AppendAnyValue(nil, "~"), false)
	require.NoError(t, err)
	assert.True(t, more)
	assert.Zero(t, c)
	// A walk out of budget reports the furthest entry it saw inside.
	p = probeOn(t, rtx, ns, 30)
	require.NoError(t, p.cur.First())
	first, err := p.key()
	require.NoError(t, err)
	moved, key, ended, _, err := p.advance(first, 500, false, func([]byte) bool { return true }, nil)
	require.NoError(t, err)
	assert.False(t, ended)
	// Three steps fit the leaves; the fourth does not.
	const reached = gallop * gallopGrow * gallopGrow
	assert.Equal(t, reached, moved)
	assert.True(t, bytes.HasPrefix(key, anyenc.AppendAnyValue(nil, fmt.Sprintf("%01000d", reached))))
}

// A key longer than a leaf is read as far as its leaf holds it: the probe
// reads none of its overflow pages, and no more once it has met one. Where
// the leaf holds the grouping field in part, nothing shows where the group
// ends: the scan is rated to read its range, whatever the sketch's mean
// group is.
func TestGroupScan_SpilledKeys(t *testing.T) {
	const size = 256 << 10
	blob := func(i int) string { return fmt.Sprintf("%0*d", size, i) }
	var values []any
	var counts []int
	for i := range 12 {
		values, counts = append(values, blob(i)), append(counts, 1)
	}
	rtx, ns, sk := groupTree(t, false, values, counts)
	info := &IndexInfo{Name: "v", FieldNames: []string{"v"}}
	params := &PlanParams{Tx: rtx, Sorter: query.MustParseSort("v", "name")}
	idx := &CBOIndex{Info: info, Sketch: sk, Ns: ns, PartialSort: true, GroupFields: 1, ScalarProven: true}
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	rows, _, early := groupScan(params, idx, 5, 12)
	runtime.ReadMemStats(&after)
	assert.Equal(t, 12.0, rows)
	assert.False(t, early)
	assert.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(size/2), "no key is read past its leaf")
	// Nor does a default group size where the level has no profile.
	bare := NewIndexSketch(DefaultSketchSize, 1)
	atomic.StoreUint64(&bare.levelTotals[0], 12)
	idx = &CBOIndex{Info: info, Sketch: bare, Ns: ns, PartialSort: true, GroupFields: 1, ScalarProven: true}
	rows, _, early = groupScan(&PlanParams{Tx: rtx, Sorter: query.MustParseSort("v", "name")}, idx, 1, 12)
	assert.Equal(t, 12.0, rows)
	assert.False(t, early)
}

// A group-wise scan pays for the keys it reads that spill from their leaves,
// each by its length, wherever they lie in the scan: every key the scan
// reads is measured, not those alone that locate it. Keys their leaves hold
// cost nothing, nor do those behind the scan's last entry.
func TestGroupScan_KeyCost(t *testing.T) {
	long := strings.Repeat("i", 24000)
	// A group of 256 entries with 60 long keys in the middle of it, between
	// the entries a probe's walk lands on.
	id := func(doc int) string {
		switch {
		case doc < 100:
			return fmt.Sprintf("d%05d", doc)
		case doc < 160:
			return fmt.Sprintf("e%s%05d", long, doc)
		}
		return fmt.Sprintf("f%05d", doc)
	}
	rtx, ns, sk := groupTreeIDs(t, false, []any{0, 1, 2, 3}, []int{256, 1, 1, 1}, id)
	info := &IndexInfo{Name: "a", FieldNames: []string{"a"}, FieldPaths: [][]string{{"a"}}}
	mk := func(sort string) (*PlanParams, *CBOIndex) {
		return &PlanParams{Tx: rtx, Sorter: query.MustParseSort(sort, "name")},
			&CBOIndex{Info: info, Sketch: sk, Ns: ns, PartialSort: true, GroupFields: 1, ScalarProven: true}
	}
	key := float64(len(anyenc.AppendAnyValue(anyenc.AppendAnyValue(nil, 0), id(100)))) / overflowBytes * CostKeyPage
	all := math.Inf(1) // the keys may cost anything: every one is measured

	params, idx := mk("a")
	rows, _, early := groupScan(params, idx, 1, 259)
	require.True(t, early)
	require.Equal(t, 257.0, rows)
	assert.InDelta(t, 60*key, params.groupKeyCost(idx, rows, 0, all), 1e-6)
	// A scan that ends among the long keys pays for those it reads, and one
	// that ends before them for none.
	assert.InDelta(t, 20*key, params.groupKeyCost(idx, 120, 0, all), 1e-6)
	assert.Zero(t, params.groupKeyCost(idx, 100, 0, all))
	// What was measured answers a shorter scan, and the same one again.
	assert.Zero(t, testing.AllocsPerRun(10, func() {
		if params.groupKeyCost(idx, 60, 0, all) != 0 || params.groupKeyCost(idx, 100, 0, all) != 0 {
			t.Error("the first 100 entries hold no long key")
		}
	}))
	assert.InDelta(t, 60*key, params.groupKeyCost(idx, 257, 0, all), 1e-6)
	assert.Zero(t, testing.AllocsPerRun(10, func() { params.groupKeyCost(idx, 257, 0, all) }))
	// The measure stops once the keys cost more than the candidate can pay,
	// and is taken again for one that can pay more.
	params, idx = mk("a")
	assert.InDelta(t, 6*key, params.groupKeyCost(idx, 257, 0, 5.5*key), 1e-6)
	assert.Zero(t, testing.AllocsPerRun(10, func() { params.groupKeyCost(idx, 257, 0, 5.8*key) }))
	assert.InDelta(t, 31*key, params.groupKeyCost(idx, 257, 0, 30.5*key), 1e-6)
	assert.InDelta(t, 60*key, params.groupKeyCost(idx, 257, 0, all), 1e-6)
	// Backwards the scan meets them from the other side: three single
	// values, 96 short keys of the group, then the long ones.
	params, idx = mk("-a")
	assert.Zero(t, params.groupKeyCost(idx, 99, 0, all))
	assert.InDelta(t, 10*key, params.groupKeyCost(idx, 109, 0, all), 1e-6)
	// Within bounds the scan reads its range and no more: one bound, and
	// two that a scan walks one after the other.
	params, idx = mk("a")
	idx.Bounds, idx.BoundFields = ComputeSingleFieldBounds(info, mustParseBounds("a", `{"a":{"$gte":0,"$lt":1}}`)), 1
	assert.InDelta(t, 60*key, params.groupKeyCost(idx, 400, 0, all), 1e-6)
	params, idx = mk("a")
	idx.Bounds, idx.BoundFields = ComputeSingleFieldBounds(info, mustParseBounds("a", `{"a":{"$ne":1}}`)), 1
	assert.InDelta(t, 30*key, params.groupKeyCost(idx, 130, 0, all), 1e-6)
	assert.InDelta(t, 60*key, params.groupKeyCost(idx, 258, 0, all), 1e-6)
	// Backwards the later bound is walked first, and a bound ends the
	// measure where it ends the scan.
	params, idx = mk("-a")
	idx.Bounds, idx.BoundFields = ComputeSingleFieldBounds(info, mustParseBounds("a", `{"a":{"$ne":1}}`)), 1
	assert.InDelta(t, 10*key, params.groupKeyCost(idx, 108, 0, all), 1e-6)
	params, idx = mk("-a")
	idx.Bounds, idx.BoundFields = ComputeSingleFieldBounds(info, mustParseBounds("a", `{"a":{"$gt":0}}`)), 1
	assert.Zero(t, params.groupKeyCost(idx, 110, 0, all))
	// Without the tree nothing is measured.
	params, idx = mk("a")
	params.Tx = nil
	assert.Zero(t, params.groupKeyCost(idx, 257, 0, all))

	// The plan's report carries the price of the keys.
	params = &PlanParams{Tx: rtx, Filter: query.All{}, Sorter: query.MustParseSort("a", "name"), Limit: 1, TotalDocs: 20000,
		Indexes: []CBOIndex{{Info: info, Sketch: sk, Ns: ns, PartialSort: true, GroupFields: 1, ScalarProven: true}}}
	plan := BuildPlan(params)
	listed := false
	for i := range plan.Explain.Candidates {
		if c := &plan.Explain.Candidates[i]; c.Name == "IndexScan(a)[group]" {
			listed = true
			assert.Contains(t, c.Details(), fmt.Sprintf(" + keys=%.1f + ", 60*key), c.Details())
			assert.Contains(t, c.Details(), fmt.Sprintf(" = %.1f", c.Cost), c.Details())
		}
	}
	assert.True(t, listed, plan.ExplainString())

	// Of a scan longer than keyWalk the measure reads one key in every few,
	// evenly spaced, each for the entries up to the next: long keys count
	// wherever they lie in it.
	spilt := strings.Repeat("s", 4200)
	longAt := func(doc int) bool { return doc >= 1125 && doc < 2025 }
	rtx, ns, sk = groupTreeIDs(t, false, []any{0}, []int{2200}, func(doc int) string {
		if longAt(doc) {
			return fmt.Sprintf("b%s%05d", spilt, doc)
		}
		return fmt.Sprintf("%c%05d", "ac"[doc/2025], doc)
	})
	params, idx = &PlanParams{Tx: rtx, Sorter: query.MustParseSort("a", "name")},
		&CBOIndex{Info: info, Sketch: sk, Ns: ns, PartialSort: true, GroupFields: 1, ScalarProven: true}
	key = float64(len(anyenc.AppendAnyValue(anyenc.AppendAnyValue(nil, 0), fmt.Sprintf("b%s%05d", spilt, 0)))) / overflowBytes * CostKeyPage
	assert.Zero(t, params.groupKeyCost(idx, keyWalk, 0, all))
	assert.InDelta(t, 100*key, params.groupKeyCost(idx, 1225, 0, all), 1e-6)
	assert.InDelta(t, 900*key, params.groupKeyCost(idx, 2200, 0, all), 1e-6)
	// It stops there as well where the keys cost too much: the fourth key
	// read stands for three.
	params.groupStats = nil
	assert.InDelta(t, 12*key, params.groupKeyCost(idx, 2200, 0, 10*key), 1e-6)
	// Backwards: 175 short keys, the 900 long ones, 25 short ones, every
	// second key read.
	back := &PlanParams{Tx: rtx, Sorter: query.MustParseSort("-a", "name")}
	assert.InDelta(t, 900*key, back.groupKeyCost(idx, 1100, 0, all), 2*key)

	// The measure walks so many leaves and rates the entries behind them by
	// those it read: here none of the first leaves holds a long key.
	params.groupStats = nil
	got, read, cut := scanSpill(params, idx, 2200, 0, all, 4)
	assert.Zero(t, got)
	assert.Equal(t, 2200, read)
	assert.False(t, cut)
	got, read, _ = scanSpill(params, idx, 2200, 0, all, keyLeaves)
	assert.InDelta(t, 900*key, got/overflowBytes*CostKeyPage, 1e-6)
	assert.Equal(t, 2200, read)
	// And here every one does: some eight of these keys lie in a leaf.
	rtx, ns, sk = groupTreeIDs(t, false, []any{0}, []int{600}, func(doc int) string {
		return fmt.Sprintf("b%s%05d", spilt, doc)
	})
	params, idx = &PlanParams{Tx: rtx, Sorter: query.MustParseSort("a", "name")},
		&CBOIndex{Info: info, Sketch: sk, Ns: ns, PartialSort: true, GroupFields: 1, ScalarProven: true}
	got, read, _ = scanSpill(params, idx, 600, 0, all, 16)
	assert.InDelta(t, 600*key, got/overflowBytes*CostKeyPage, 1e-6)
	assert.Equal(t, 600, read)
	// A range that ends first is all the measure accounts for.
	_, read, _ = scanSpill(params, idx, 5000, 0, all, keyLeaves)
	assert.Equal(t, 600, read)

	// A sample that met no long key says nothing of the keys between those
	// it read: a shorter scan, read key by key, is measured on its own.
	rtx, ns, sk = groupTreeIDs(t, false, []any{0}, []int{1200}, func(doc int) string {
		if doc == 501 {
			return fmt.Sprintf("a%05d%s", doc, spilt)
		}
		return fmt.Sprintf("a%05d", doc)
	})
	params, idx = &PlanParams{Tx: rtx, Sorter: query.MustParseSort("a", "name")},
		&CBOIndex{Info: info, Sketch: sk, Ns: ns, PartialSort: true, GroupFields: 1, ScalarProven: true}
	assert.Zero(t, params.groupKeyCost(idx, 1200, 0, all))
	assert.InDelta(t, key, params.groupKeyCost(idx, 600, 0, all), 0.1)
}

// Keys that cost just what the candidate can pay do not stop the measure:
// the next one does. The price is what is compared: turned to bytes, that of
// these nine keys comes out under their length.
func TestGroupScan_KeyCostAtTheBudget(t *testing.T) {
	long := strings.Repeat("i", 5006)
	id := func(doc int) string { return fmt.Sprintf("e%s%05d", long, doc) }
	rtx, ns, sk := groupTreeIDs(t, false, []any{0, 1}, []int{12, 1}, id)
	params := &PlanParams{Tx: rtx, Sorter: query.MustParseSort("a", "name")}
	idx := &CBOIndex{Info: &IndexInfo{Name: "a", FieldNames: []string{"a"}, FieldPaths: [][]string{{"a"}}},
		Sketch: sk, Ns: ns, PartialSort: true, GroupFields: 1, ScalarProven: true}
	size := float64(len(anyenc.AppendAnyValue(anyenc.AppendAnyValue(nil, 0), id(0))))
	most := keyPrice(9 * size)
	require.Less(t, most/CostKeyPage*overflowBytes, 9*size)
	got, read, cut := scanSpill(params, idx, 13, 0, most, keyLeaves)
	assert.True(t, cut)
	assert.Equal(t, 10, read)
	assert.Equal(t, 10*size, got)
	assert.Equal(t, keyPrice(10*size), params.groupKeyCost(idx, 13, 0, most))

	// The candidate's cost and its keys are compared with the best plan's as
	// the plan adds them. A first key that rounds the sum to a tie is over
	// what the subtraction leaves the candidate, and the plan may award the
	// tie: the measure goes on to the key that loses it. The price is the
	// one the plan is handed, which no sum fuses with.
	one := (&PlanParams{Tx: rtx, Sorter: params.Sorter}).groupKeyCost(idx, 13, 0, 0)
	require.Equal(t, keyPrice(size), one)
	cost, best := 0.0, 0.0
	for c := 47.0; c < 48; c += 1.0 / 512 {
		sum := c + one
		if sum-c >= one {
			continue
		}
		cost, best = c, sum
		got, read, cut = scanSpill(params, idx, 13, cost, best, keyLeaves)
		require.True(t, cut && read == 2 && got == 2*size, "cost %v: read %d", cost, read)
	}
	require.NotZero(t, cost)
	fresh := &PlanParams{Tx: rtx, Sorter: params.Sorter}
	keys := fresh.groupKeyCost(idx, 13, cost, best)
	assert.Equal(t, keyPrice(2*size), keys)
	assert.Greater(t, cost+keys, best)
	// The measure is kept while the candidate still loses by it, and taken
	// again where it stopped at a price the candidate now ties with.
	assert.Equal(t, keys, fresh.groupKeyCost(idx, 13, cost, best))
	assert.Equal(t, keyPrice(13*size), fresh.groupKeyCost(idx, 13, 0, math.Inf(1)))
	fresh = &PlanParams{Tx: rtx, Sorter: params.Sorter}
	assert.Equal(t, one, fresh.groupKeyCost(idx, 13, 0, one/2))
	assert.Equal(t, keys, fresh.groupKeyCost(idx, 13, cost, best))
}

// A candidate whose first spilt key brings it level with the best plan, a
// tie the plan awards it, while what the subtraction of its cost leaves it is
// under that key's price: its measure goes on to the longer key behind the
// first group, and the plan keeps the other.
func TestBuildPlan_PartialSort_KeysAtATie(t *testing.T) {
	db, err := btree.Open(filepath.Join(t.TempDir(), "tie.db"), btree.Options{PageSize: 4096, CacheSize: 128, InMemory: true})
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	wtx, err := db.BeginWrite()
	require.NoError(t, err)
	// Eight documents to a value of a. first is the length of the first
	// key, behind that of the first key of the second group; a second
	// field tells the documents apart.
	const first, behind = 4071, 20000
	tree := func(name string, fields, first, behind int) CBOIndex {
		ns, err := wtx.CreateNamespace(name)
		require.NoError(t, err)
		sk := NewIndexSketch(DefaultSketchSize, fields)
		for doc := range 240 {
			lead := anyenc.AppendAnyValue(nil, doc/8)
			key := bytes.Clone(lead)
			sk.Increment(0, lead)
			if fields == 2 {
				key = anyenc.AppendAnyValue(key, doc)
				sk.Increment(1, key)
			}
			id := fmt.Sprintf("d%05d", doc)
			size := map[int]int{0: first, 8: behind}[doc]
			if short := size - len(anyenc.AppendAnyValue(bytes.Clone(key), id)); short > 0 {
				id += strings.Repeat("x", short)
			}
			require.NoError(t, wtx.Put(ns, anyenc.AppendAnyValue(key, id), IndexValueScalar))
		}
		info := &IndexInfo{Name: name, FieldNames: []string{"a", "b"}[:fields], FieldPaths: [][]string{{"a"}, {"b"}}[:fields], Unique: fields == 2}
		return CBOIndex{Info: info, Sketch: sk, Ns: ns, PartialSort: true, GroupFields: 1, ScalarProven: true,
			Bounds: ComputeSingleFieldBounds(info, mustParseBounds("a", `{"a":{"$gte":0}}`)), BoundFields: 1}
	}
	plain, a, b := tree("plain", 1, 0, 0), tree("a", 1, first, 0), tree("b", 2, first, behind)
	late := tree("late", 1, leafBytes, behind)
	zns, err := wtx.CreateNamespace("z")
	require.NoError(t, err)
	z := CBOIndex{Info: &IndexInfo{Name: "z", FieldNames: []string{"a", "name"}, FieldPaths: [][]string{{"a"}, {"name"}}}, Ns: zns, ExactSort: true}
	require.NoError(t, wtx.Commit())
	rtx, err := db.BeginRead()
	require.NoError(t, err)
	t.Cleanup(func() { _ = rtx.Rollback() })
	var hints []IndexHintParam
	plan := func(indexes ...CBOIndex) *Plan {
		return BuildPlan(&PlanParams{Tx: rtx, Filter: query.MustParseCondition(`{"a":{"$gte":0}}`),
			Sorter: query.MustParseSort("a", "name"), Limit: 1, TotalDocs: 240, Indexes: indexes, IndexHints: hints})
	}
	cost := func(p *Plan, name string) float64 {
		for i := range p.Explain.Candidates {
			if c := &p.Explain.Candidates[i]; c.Name == name {
				return c.Cost
			}
		}
		require.Fail(t, "no candidate "+name, p.ExplainString())
		return 0
	}
	// Two seeks that cost the same meet the same first key: with it the
	// second is level with the first, and the tie goes to the unique index.
	base := cost(plan(plain), "IndexSeek(plain)[group]")
	one := keyPrice(first)
	require.Less(t, base+one-base, one)
	p := plan(a, b)
	assert.Contains(t, p.String(), "IndexScan(a)[bounds=", p.ExplainString())
	assert.Equal(t, base+one, cost(p, "IndexSeek(a)[group]"), p.ExplainString())
	assert.Equal(t, base+keyPrice(first+behind), cost(p, "IndexSeek(b)[group]"), p.ExplainString())

	// A scan in groups against a scan of an index that orders the whole
	// sort and has the later name, which loses a tie. Hints bring both to
	// costs a whole number apart at the least: the first key, a leaf long,
	// rounds the candidate's cost to the other's. An int of 32 bits holds
	// no such hint.
	scanned := func(idx CBOIndex) CBOIndex {
		idx.Bounds, idx.BoundFields = nil, 0
		return idx
	}
	plan = func(indexes ...CBOIndex) *Plan {
		return BuildPlan(&PlanParams{Tx: rtx, Filter: query.All{}, Sorter: query.MustParseSort("a", "name"),
			Limit: 1, TotalDocs: 240, Indexes: indexes, IndexHints: hints})
	}
	const boost = math.MaxInt>>10 + 1
	if boost < 1<<53 {
		return
	}
	base = cost(plan(scanned(plain)), "IndexScan(plain)[group]") - boost
	whole := cost(plan(z), "IndexScan(z)")
	one = keyPrice(leafBytes)
	tied := base + one
	require.Less(t, tied-base, one)
	hints = []IndexHintParam{{IndexName: "late", Boost: boost}, {IndexName: "z", Boost: int(whole - tied)}}
	p = plan(scanned(late), z)
	require.Equal(t, tied, cost(p, "IndexScan(z)"), p.ExplainString())
	assert.Contains(t, p.String(), "IndexScan(z)", p.ExplainString())
	assert.Equal(t, base+keyPrice(leafBytes+behind), cost(p, "IndexScan(late)[group]"), p.ExplainString())
}

// The price of a key is rounded before it is added to a cost, as the plan
// adds it. Where a multiply-add is fused (arm64, GOAMD64=v3), a sum taken
// from the product itself can come out a step over the plan's and stop the
// measure at a key the plan ties with.
func TestGroupScan_KeyCostNotFused(t *testing.T) {
	// A key whose price rounds down, and a cost the fused sum rounds up
	// from.
	size := func(pad int) float64 {
		return float64(len(anyenc.AppendAnyValue(anyenc.AppendAnyValue(nil, 0), "e"+strings.Repeat("i", pad)+"00000")))
	}
	pad := 5006
	for math.FMA(size(pad)/overflowBytes, CostKeyPage, -keyPrice(size(pad))) <= 0 {
		pad++
	}
	long := strings.Repeat("i", pad)
	rtx, ns, sk := groupTreeIDs(t, false, []any{0, 1}, []int{12, 1}, func(doc int) string { return fmt.Sprintf("e%s%05d", long, doc) })
	params := &PlanParams{Tx: rtx, Sorter: query.MustParseSort("a", "name")}
	idx := &CBOIndex{Info: &IndexInfo{Name: "a", FieldNames: []string{"a"}, FieldPaths: [][]string{{"a"}}},
		Sketch: sk, Ns: ns, PartialSort: true, GroupFields: 1, ScalarProven: true}
	// The price as the plan is handed it.
	one := (&PlanParams{Tx: rtx, Sorter: params.Sorter}).groupKeyCost(idx, 13, 0, 0)
	require.Equal(t, keyPrice(size(pad)), one)
	cost, steps := 1.0, 0
	for math.FMA(size(pad)/overflowBytes, CostKeyPage, cost) <= cost+one {
		cost = math.Nextafter(cost, 2)
		steps++
		require.Less(t, steps, 1<<16)
	}
	_, read, cut := scanSpill(params, idx, 13, cost, cost+one, keyLeaves)
	assert.True(t, cut)
	assert.Equal(t, 2, read)
}

// A bound at a long value: the measure counts the entries of the scan's
// range, and where the bound ends at that value, the spilt keys behind it
// that begin as the value does, which what their leaves hold cannot tell
// from the bound's edge. Of a scan that reads its range to the end it never counts
// fewer entries than the scan reads.
func TestGroupScan_KeyCostAtALongEdge(t *testing.T) {
	big := strings.Repeat("m", 5000)
	// Five short values below the long one, four entries of it, three of a
	// value that begins with it, five short values above.
	rtx, ns, sk := groupTree(t, false, []any{"a", big, big + "x", "z"}, []int{5, 4, 3, 5})
	info := &IndexInfo{Name: "a", FieldNames: []string{"a"}, FieldPaths: [][]string{{"a"}}}
	at := float64(len(anyenc.AppendAnyValue(anyenc.AppendAnyValue(nil, big), "d00000")))
	behind := float64(len(anyenc.AppendAnyValue(anyenc.AppendAnyValue(nil, big+"x"), "d00000")))
	for _, tc := range []struct {
		sort, op string
		scan     int // entries the scan reads
		entries  int // entries the measure counts
		spilt    float64
	}{
		// The scan enters at the long value: its seek compares whole keys.
		{"a", "$gt", 8, 8, 3 * behind},
		{"a", "$gte", 12, 12, 4*at + 3*behind},
		{"-a", "$lt", 5, 5, 0},
		{"-a", "$lte", 9, 9, 4 * at},
		{"-a", "$eq", 4, 4, 4 * at},
		{"-a", "$gte", 12, 12, 4*at + 3*behind},
		// It ends there: the keys that begin as the value does are counted.
		{"a", "$lte", 9, 12, 4*at + 3*behind},
		{"a", "$lt", 5, 12, 4*at + 3*behind},
		{"a", "$eq", 4, 7, 4*at + 3*behind},
		{"-a", "$gt", 8, 12, 4*at + 3*behind},
		// Each of two bounds on its own.
		{"a", "$ne", 13, 20, 4*at + 6*behind},
		{"-a", "$ne", 13, 17, 4*at + 3*behind},
	} {
		name := tc.sort + " " + tc.op
		params := &PlanParams{Tx: rtx, Sorter: query.MustParseSort(tc.sort, "name")}
		idx := &CBOIndex{Info: info, Sketch: sk, Ns: ns, PartialSort: true, GroupFields: 1, ScalarProven: true}
		idx.Bounds, idx.BoundFields = ComputeSingleFieldBounds(info, mustParseBounds("a", `{"a":{"`+tc.op+`":"`+big+`"}}`)), 1
		spilt, read, _ := scanSpill(params, idx, 100, 0, math.Inf(1), keyLeaves)
		assert.Equal(t, tc.entries, read, name)
		assert.Equal(t, tc.spilt, spilt, name)
		assert.GreaterOrEqual(t, read, tc.scan, name)
		// A scan that ends inside the range reads its first entries alone.
		_, read, _ = scanSpill(params, idx, 3, 0, math.Inf(1), keyLeaves)
		assert.Equal(t, 3, read, name)
	}
}

// The plan's context ends a probe as it ends a scan, and the candidate is
// then priced without it.
func TestGroupScan_ContextEnds(t *testing.T) {
	values, counts := make([]any, 3000), make([]int, 3000)
	for v := range values {
		values[v], counts[v] = v, 1
	}
	rtx, ns, sk := groupTree(t, false, values, counts)
	ctx, cancel := context.WithCancel(context.Background())
	params := &PlanParams{Ctx: ctx, Tx: rtx, Sorter: query.MustParseSort("v", "name")}
	idx := &CBOIndex{Info: &IndexInfo{Name: "v", FieldNames: []string{"v"}}, Sketch: sk, Ns: ns, PartialSort: true, GroupFields: 1, ScalarProven: true}
	require.True(t, locateGroupEnd(params, idx, 0, 1, 1000).measured)
	cancel()
	assert.False(t, locateGroupEnd(params, idx, 0, 1, 1000).measured)
	idx.ScalarProven = false
	assert.False(t, locateGroupEnd(params, idx, 0, 1, 1000).measured)

	// The budget passes the plan's context on.
	b := &probeBudget{Context: ctx, left: leafBytes}
	assert.ErrorIs(t, b.Err(), context.Canceled)
	b = &probeBudget{Context: context.Background(), left: leafBytes}
	require.NoError(t, b.Err())
	assert.ErrorIs(t, b.Err(), errProbeBudget)

	// A context that ends at any poll a probe makes ends the probe there,
	// and its error is kept for the plan: no later probe of the plan reads.
	for _, scalar := range []bool{true, false} {
		idx.ScalarProven = scalar
		probe := func(after int) (*PlanParams, *tripCtx, groupRead) {
			c := &tripCtx{Context: context.Background(), after: after}
			params := &PlanParams{Ctx: c, Tx: rtx, Sorter: query.MustParseSort("v", "name")}
			return params, c, locateGroupEnd(params, idx, 0, 1, 1000)
		}
		params, whole, m := probe(math.MaxInt)
		require.True(t, m.measured)
		require.NoError(t, params.ctxErr)
		require.Greater(t, whole.polls, 2, "scalar=%v", scalar)
		for after := 1; after <= whole.polls; after++ {
			params, c, m := probe(after)
			assert.False(t, m.measured, "scalar=%v after=%d", scalar, after)
			assert.ErrorIs(t, params.ctxErr, context.Canceled, "scalar=%v after=%d", scalar, after)
			polls := c.polls
			assert.False(t, locateGroupEnd(params, idx, 0, 1, 500).measured)
			assert.Equal(t, polls, c.polls, "scalar=%v after=%d", scalar, after)
		}
	}
}

// tripCtx ends at its after-th poll, and stays ended.
type tripCtx struct {
	context.Context
	after, polls int
}

func (c *tripCtx) Err() error {
	if c.polls++; c.polls >= c.after {
		return context.Canceled
	}
	return nil
}

// advance lands on the n-th entry behind the cursor's, or on the last one
// inside when the run ends before it.
func TestGroupProbe_Advance(t *testing.T) {
	values, counts := make([]any, 200), make([]int, 200)
	for v := range values {
		values[v], counts[v] = v, 1
	}
	rtx, ns, _ := groupTree(t, false, values, counts)
	p := probeOn(t, rtx, ns, 1<<20)
	holds := func(key []byte, v int) bool { return bytes.HasPrefix(key, anyenc.AppendAnyValue(nil, v)) }
	upTo := AdjustBoundsForNonUnique(mustParseBounds("v", `{"v":{"$lte":99}}`))
	from := AdjustBoundsForNonUnique(mustParseBounds("v", `{"v":{"$gte":150}}`))
	for _, tc := range []struct {
		name         string
		start        int // the value the cursor starts on
		bound        query.Bounds
		n            int
		back         bool
		moved, lands int
		ended        bool
	}{
		{name: "one", bound: upTo, n: 1, moved: 1, lands: 1},
		{name: "none", bound: upTo, n: 0, moved: 0, lands: 0},
		{name: "below the first step", bound: upTo, n: gallop - 1, moved: gallop - 1, lands: gallop - 1},
		{name: "the first step", bound: upTo, n: gallop, moved: gallop, lands: gallop},
		{name: "past it", bound: upTo, n: gallop + 1, moved: gallop + 1, lands: gallop + 1},
		{name: "below the third step", bound: upTo, n: 63, moved: 63, lands: 63},
		{name: "the third step", bound: upTo, n: 64, moved: 64, lands: 64},
		{name: "past the third step", bound: upTo, n: 65, moved: 65, lands: 65},
		{name: "the bound's last entry", bound: upTo, n: 99, moved: 99, lands: 99},
		{name: "the bound ends", bound: upTo, n: 100, moved: 99, lands: 99, ended: true},
		{name: "the bound ends early", bound: upTo, n: 150, moved: 99, lands: 99, ended: true},
		{name: "the bound ends within the first step", start: 97, bound: upTo, n: 150, moved: 2, lands: 99, ended: true},
		{name: "the bound ends within the second step", start: 90, bound: upTo, n: 150, moved: 9, lands: 99, ended: true},
		{name: "the entry is the bound's last", start: 99, bound: upTo, n: 5, moved: 0, lands: 99, ended: true},
		{name: "the tree ends", start: 150, n: 1000, moved: 49, lands: 199, ended: true},
		{name: "the tree ends within the first step", start: 197, n: 20, moved: 2, lands: 199, ended: true},
		{name: "the tree ends within the second step", start: 190, n: 20, moved: 9, lands: 199, ended: true},
		{name: "backwards", start: 99, bound: upTo, n: 40, back: true, moved: 40, lands: 59},
		{name: "backwards past the tree's first entry", start: 59, bound: upTo, n: 70, back: true, moved: 59, lands: 0, ended: true},
		{name: "backwards to the bound's first entry", start: 199, bound: from, n: 49, back: true, moved: 49, lands: 150},
		{name: "backwards out of the bound", start: 199, bound: from, n: 50, back: true, moved: 49, lands: 150, ended: true},
	} {
		require.NoError(t, p.cur.Seek(anyenc.AppendAnyValue(nil, tc.start)), tc.name)
		k, err := p.key()
		require.NoError(t, err, tc.name)
		start := bytes.Clone(k)
		inside := func(k []byte) bool { return len(tc.bound) == 0 || tc.bound.Contains(k) }
		moved, key, ended, pos, err := p.advance(start, tc.n, tc.back, inside, nil)
		require.NoError(t, err, tc.name)
		assert.Equal(t, tc.moved, moved, tc.name)
		assert.Equal(t, tc.ended, ended, tc.name)
		assert.True(t, holds(key, tc.lands), "%s: lands on %x", tc.name, key)
		if moved == tc.n {
			assert.Equal(t, tc.n, pos, "%s: the cursor stands on the entry reached", tc.name)
		}
		// The cursor is put back on the entry the walk began with.
		require.NoError(t, p.rewind(start, pos, tc.back), tc.name)
		k, err = p.cur.Key()
		require.NoError(t, err, tc.name)
		assert.Equal(t, start, k, tc.name)
	}
}

// enter stands the cursor on the first entry of a bound in scan order, and
// tells an empty bound.
func TestGroupProbe_Enter(t *testing.T) {
	values, counts := make([]any, 100), make([]int, 100)
	for v := range values {
		values[v], counts[v] = 2*v, 1 // even values 0..198
	}
	rtx, ns, _ := groupTree(t, false, values, counts)
	p := probeOn(t, rtx, ns, 1<<20)
	holds := func(key []byte, v int) bool { return bytes.HasPrefix(key, anyenc.AppendAnyValue(nil, v)) }
	for _, tc := range []struct {
		cond     string
		from, to int // without cond: the values of a two-sided range, both included
		reverse  bool
		lands    int // -1: no entry
	}{
		{cond: ``, lands: 0},
		{cond: ``, reverse: true, lands: 198},
		{cond: `{"v":{"$gte":10}}`, lands: 10},
		{cond: `{"v":{"$gt":10}}`, lands: 12},
		{cond: `{"v":{"$gte":11}}`, lands: 12},
		{cond: `{"v":{"$lte":10}}`, reverse: true, lands: 10},
		{cond: `{"v":{"$lt":10}}`, reverse: true, lands: 8},
		{cond: `{"v":{"$lte":11}}`, reverse: true, lands: 10},
		{from: 10, to: 20, lands: 10},
		{from: 10, to: 20, reverse: true, lands: 20},
		{from: 11, to: 19, lands: 12},
		{from: 11, to: 19, reverse: true, lands: 18},
		{cond: `{"v":10}`, lands: 10},
		{cond: `{"v":10}`, reverse: true, lands: 10},
		{cond: `{"v":11}`, lands: -1},
		{cond: `{"v":11}`, reverse: true, lands: -1},
		{cond: `{"v":{"$gt":198}}`, lands: -1},
		{cond: `{"v":{"$gt":198}}`, reverse: true, lands: -1},
		{cond: `{"v":{"$lt":0}}`, lands: -1},
		{cond: `{"v":{"$lt":0}}`, reverse: true, lands: -1},
		{from: 11, to: 11, lands: -1},
		{from: 11, to: 11, reverse: true, lands: -1},
	} {
		name := fmt.Sprintf("%s [%d,%d] reverse=%v", tc.cond, tc.from, tc.to, tc.reverse)
		info := &IndexInfo{Name: "v", FieldNames: []string{"v"}}
		idx := &CBOIndex{Info: info, BoundFields: 1}
		var b query.Bounds
		switch {
		case tc.cond != "":
			b = scanBoundsOf(idx, ComputeSingleFieldBounds(info, mustParseBounds("v", tc.cond)), tc.reverse)
			require.Len(t, b, 1, name)
		case tc.to > 0:
			b = scanBoundsOf(idx, query.Bounds{{
				Start: anyenc.AppendAnyValue(nil, tc.from), End: anyenc.AppendAnyValue(nil, tc.to),
				StartInclude: true, EndInclude: true,
			}}, tc.reverse)
		}
		k, err := p.enter(b, tc.reverse)
		require.NoError(t, err, name)
		if tc.lands < 0 {
			assert.Nil(t, k, name)
			continue
		}
		require.NotNil(t, k, name)
		assert.True(t, holds(k, tc.lands), "%s: lands on %x", name, k)
	}
	// A spent probe enters nothing, and neither does one whose context ended.
	p.budget.left = 0
	_, err := p.enter(nil, false)
	assert.ErrorIs(t, err, errProbeBudget)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	p = probeOn(t, rtx, ns, 64)
	p.budget.Context = ctx
	_, err = p.enter(nil, false)
	assert.ErrorIs(t, err, context.Canceled)
}

// A scan enters its bound on the endpoint's own side of the value's entries,
// whatever the value's length: the endpoint it enters at is padded as the
// chain pads it. The far endpoint of a value longer than a leaf is left as it
// is, and marked.
func TestGroupProbe_EnterAtALongValue(t *testing.T) {
	long := "m" + strings.Repeat("G", 5000)
	rtx, ns, _ := groupTree(t, false, []any{"a", long, "z"}, []int{3, 5, 3})
	info := &IndexInfo{Name: "v", FieldNames: []string{"v"}}
	idx := &CBOIndex{Info: info, BoundFields: 1}
	raw := anyenc.AppendAnyValue(nil, long)
	require.Greater(t, len(raw), leafBytes)
	bounds := func(op string, reverse bool) query.Bounds {
		b := scanBoundsOf(idx, ComputeSingleFieldBounds(info, mustParseBounds("v", fmt.Sprintf(`{"v":{"%s":"%s"}}`, op, long))), reverse)
		require.Len(t, b, 1)
		return b
	}
	for _, tc := range []struct {
		op      string
		reverse bool
		lands   string
	}{
		{"$lte", true, long},
		{"$lt", true, "a"},
		{"$gte", false, long},
		{"$gt", false, "z"},
	} {
		p := probeOn(t, rtx, ns, 64)
		k, err := p.enter(bounds(tc.op, tc.reverse), tc.reverse)
		require.NoError(t, err, tc.op)
		require.NotNil(t, k, tc.op)
		want := anyenc.AppendAnyValue(nil, tc.lands)
		n := min(len(k), len(want))
		assert.Equal(t, want[:n], k[:n], "%s reverse=%v", tc.op, tc.reverse)
	}
	// Backwards the scan enters at the End: it is padded past the value's
	// entries. Forwards it leaves there: the End stays the value.
	assert.Greater(t, len(bounds("$lte", true)[0].End), len(raw))
	far := bounds("$lte", false)[0]
	assert.Equal(t, raw, []byte(far.End))
	assert.True(t, far.EndIsTypeEdge())
	assert.False(t, far.EndInclude)
	far = bounds("$gte", true)[0]
	assert.Equal(t, raw, []byte(far.Start))
	assert.True(t, far.StartIsTypeEdge())
}

// groupTruth is what the executor reads of the candidate's scan for need
// rows of scalar entries: an IndexIter over the bounds its chain walks,
// under a GroupStop armed at the need-th entry. pop is all the scan's range
// holds.
func groupTruth(t *testing.T, params *PlanParams, idx *CBOIndex, need int) (read, pop int) {
	t.Helper()
	reverse := shouldReverse(params.sortFields(), idx)
	bounds := scanBoundsOf(idx, idx.Bounds, reverse)
	src := &CursorSource{Tx: params.Tx, Ns: idx.Ns}
	scan := &IndexIter{Source: src, IdxInfo: idx.Info, Bounds: bounds, Reverse: reverse}
	stop := &GroupStop{Source: scan, Fields: idx.SortMatchStart + int(idx.GroupFields)}
	defer stop.Close()
	for {
		_, docId, _, err := stop.Next()
		require.NoError(t, err)
		if docId == nil {
			break
		}
		if read++; read == need {
			stop.Arm()
		}
	}
	// The entry that ends the group is read too, and not yielded.
	if stop.done {
		read++
	}
	all := &IndexIter{Source: src, IdxInfo: idx.Info, Bounds: bounds, Reverse: reverse}
	defer all.Close()
	for {
		_, docId, _, err := all.Next()
		require.NoError(t, err)
		if docId == nil {
			return read, pop
		}
		pop++
	}
}

// pairTree is an index tree and its sketch over two fields: counts[i]
// entries of pairs[i].
func pairTree(t *testing.T, pairs [][2]int, counts []int) (*btree.ReadTx, *btree.Namespace, *IndexSketch) {
	t.Helper()
	db, err := btree.Open(filepath.Join(t.TempDir(), "pair.db"), btree.Options{PageSize: 4096, CacheSize: 128, InMemory: true})
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	wtx, err := db.BeginWrite()
	require.NoError(t, err)
	ns, err := wtx.CreateNamespace("idx")
	require.NoError(t, err)
	sk := NewIndexSketch(DefaultSketchSize, 2)
	doc := 0
	for i, pr := range pairs {
		first := anyenc.AppendAnyValue(nil, pr[0])
		both := anyenc.AppendAnyValue(bytes.Clone(first), pr[1])
		for range counts[i] {
			require.NoError(t, wtx.Put(ns, anyenc.AppendAnyValue(bytes.Clone(both), fmt.Sprintf("d%05d", doc)), IndexValueScalar))
			doc++
			sk.Increment(0, first)
			sk.Increment(1, both)
		}
	}
	require.NoError(t, wtx.Commit())
	rtx, err := db.BeginRead()
	require.NoError(t, err)
	t.Cleanup(func() { _ = rtx.Rollback() })
	return rtx, ns, sk
}

// A probe that runs out of budget inside a group does not know how much of
// the group lies before the entry it stopped on: the need behind the group
// is priced as if all the scan read did, so the group that follows is not
// lost.
func TestGroupScan_HeadNotCounted(t *testing.T) {
	long := func(prefix string, n int) string { return prefix + strings.Repeat("L", n) }
	for _, tc := range []struct {
		name   string
		values []any
		counts []int
		need   int
	}{
		{"the scan's own group, a key of a leaf's quarter", []any{long("a", 1000), "b", "c"}, []int{400, 3000, 6000}, 410},
		{"the scan's own group, a key that spills", []any{long("a", 1100), "b", "c"}, []int{400, 3000, 6000}, 410},
		{"a group behind another", []any{long("a0", 300), long("a1", 300), "b", "c"}, []int{10, 900, 3000, 6000}, 950},
		{"a group behind another, keys that spill", []any{long("a0", 1500), long("a1", 1500), "b", "c"}, []int{10, 120, 3000, 6000}, 140},
	} {
		rtx, ns, sk := groupTree(t, false, tc.values, tc.counts)
		params := &PlanParams{Tx: rtx, Sorter: query.MustParseSort("v", "name")}
		idx := &CBOIndex{Info: &IndexInfo{Name: "v", FieldNames: []string{"v"}}, Sketch: sk, Ns: ns, PartialSort: true, GroupFields: 1, ScalarProven: true}
		truth, pop := groupTruth(t, params, idx, tc.need)
		rows, _, _ := groupScan(params, idx, float64(tc.need), float64(pop))
		assert.GreaterOrEqual(t, rows, 0.9*float64(truth), "%s: the scan reads %d", tc.name, truth)
		// Past what was counted the heaviest group is priced too.
		assert.LessOrEqual(t, rows, 1.5*float64(truth)+float64(slices.Max(tc.counts)), "%s: the scan reads %d", tc.name, truth)
	}
}

// A need the probe does not count to its end is priced with the heaviest
// group: it may begin right where the count ended. The walk ends inside a
// group the limit runs past, behind distinct values, or at a first key
// longer than a leaf, and the heavy group follows each time.
func TestGroupScan_HeaviestGroupPastTheCount(t *testing.T) {
	const heavy = 6000
	distinct := func(from, n int) (values []any, counts []int) {
		for v := from; v < from+n; v++ {
			values, counts = append(values, v), append(counts, 1)
		}
		return values, counts
	}
	tail, tailCounts := distinct(10_000, 300)
	head, headCounts := distinct(0, 1100)
	for _, tc := range []struct {
		name   string
		values []any
		counts []int
		need   int
	}{
		{"behind a group the walk ends in", append([]any{-2, -1}, tail...), append([]int{1500, heavy}, tailCounts...), 2020},
		{"behind the values the walk covers", append(append(head, 5000), tail...), append(append(headCounts, heavy), tailCounts...), 1200},
		{"behind a first key longer than a leaf", append([]any{"a" + strings.Repeat("L", 5000), "b"}, "c", "d", "e"), []int{1, heavy, 3, 3, 3}, 10},
	} {
		rtx, ns, sk := groupTree(t, false, tc.values, tc.counts)
		params := &PlanParams{Tx: rtx, Sorter: query.MustParseSort("v", "name")}
		idx := &CBOIndex{Info: &IndexInfo{Name: "v", FieldNames: []string{"v"}}, Sketch: sk, Ns: ns, PartialSort: true, GroupFields: 1, ScalarProven: true}
		truth, pop := groupTruth(t, params, idx, tc.need)
		require.Greater(t, truth, heavy, tc.name)
		rows, _, _ := groupScan(params, idx, float64(tc.need), float64(pop))
		assert.GreaterOrEqual(t, rows, 0.9*float64(truth), "%s: the scan reads %d", tc.name, truth)
	}
	// A need counted to its end is priced as counted, whatever the index holds.
	rtx, ns, sk := groupTree(t, false, append([]any{-2, -1}, tail...), append([]int{20, heavy}, tailCounts...))
	params := &PlanParams{Tx: rtx, Sorter: query.MustParseSort("v", "name")}
	idx := &CBOIndex{Info: &IndexInfo{Name: "v", FieldNames: []string{"v"}}, Sketch: sk, Ns: ns, PartialSort: true, GroupFields: 1, ScalarProven: true}
	rows, _, _ := groupScan(params, idx, 10, heavy+320)
	assert.Equal(t, 21.0, rows)
}

// Bounds that cut a group into pieces too long to count: the group's bucket
// sizes it, less what the scan read of the group before the piece.
func TestGroupScan_LongPieces(t *testing.T) {
	for _, tc := range []struct {
		counts []int
		need   int
	}{
		{[]int{500, 3000, 50}, 600},
		{[]int{1000, 5000, 50}, 1020},
		{[]int{1000, 1500, 50}, 1020},
		{[]int{20, 5000, 50}, 40},
	} {
		pairs := [][2]int{{1, 1}, {1, 2}, {2, 1}}
		rtx, ns, sk := pairTree(t, pairs, tc.counts)
		idx := &CBOIndex{
			Info:   &IndexInfo{Name: "ab", FieldNames: []string{"a", "b"}},
			Sketch: sk, Ns: ns, PartialSort: true, GroupFields: 1, BoundFields: 2, ScalarProven: true,
		}
		for _, pr := range pairs {
			k := anyenc.AppendAnyValue(anyenc.AppendAnyValue(nil, pr[0]), pr[1])
			idx.Bounds = append(idx.Bounds, query.Bound{Start: k, End: k, StartInclude: true, EndInclude: true})
		}
		params := &PlanParams{Tx: rtx, Sorter: query.MustParseSort("a", "name")}
		truth, pop := groupTruth(t, params, idx, tc.need)
		rows, _, _ := groupScan(params, idx, float64(tc.need), float64(pop))
		assert.InDelta(t, truth, rows, 0.01*float64(truth), "counts=%v need=%d", tc.counts, tc.need)
	}
}

// The probe's reads are its budget's whatever the bounds are: bounds that
// hold no entry land on the keys behind them, and a long one ends the probe.
func TestGroupScan_EmptyPointsOnLongKeys(t *testing.T) {
	const size = 64 << 10
	var values []any
	var counts []int
	for i := range 40 {
		values, counts = append(values, fmt.Sprintf("k%03d%s", i, strings.Repeat("x", size))), append(counts, 1)
	}
	rtx, ns, sk := groupTree(t, false, values, counts)
	info := &IndexInfo{Name: "v", FieldNames: []string{"v"}}
	params := &PlanParams{Tx: rtx, Sorter: query.MustParseSort("v", "name")}
	idx := &CBOIndex{Info: info, Sketch: sk, Ns: ns, PartialSort: true, GroupFields: 1, ScalarProven: true, BoundFields: 1}
	idx.Bounds = ComputeSingleFieldBounds(info, mustParseBounds("v", `{"v":{"$in":["k000","k004"]}}`))
	require.Len(t, idx.Bounds, maxGroupBounds)
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	groupScan(params, idx, 50, 40)
	runtime.ReadMemStats(&after)
	// One seek and the key it lands on, where every bound paid them.
	assert.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(24*size))
}

// A need scaled by a ratio and back is the rows it was, and a need of part
// of a row is one row.
func TestWholeRows(t *testing.T) {
	for e := 5000.0; e < 6000; e++ {
		f := e / 3520
		require.Equal(t, 500, wholeRows(500*f/f), "f=%v", f)
		require.Equal(t, 7, wholeRows(7*f/f), "f=%v", f)
	}
	assert.Equal(t, 501, wholeRows(500.3))
	assert.Equal(t, 500, wholeRows(500))
	assert.Equal(t, 1, wholeRows(0.2))
	assert.Equal(t, 1, wholeRows(0))
	assert.Equal(t, manyRows, wholeRows(math.Inf(1)))
	assert.Equal(t, manyRows, wholeRows(math.NaN()))
}

// A reverse scan enters its bound from the key behind the bound's end. Where
// that key is longer than a leaf it ends the probe, which still stands on
// the bound's last entry: the scan is located there, not priced whole.
func TestGroupScan_ReverseEntryOnLongKeys(t *testing.T) {
	const size = 20000
	var values []any
	var counts []int
	for i := range 60 {
		values, counts = append(values, fmt.Sprintf("%04d", i)), append(counts, 1+i%3)
	}
	// The keys are long by their last field: their leaves hold the grouping
	// one.
	long := strings.Repeat("x", size)
	rtx, ns, sk := groupTreeIDs(t, false, values, counts, func(doc int) string { return fmt.Sprintf("%s%05d", long, doc) })
	info := &IndexInfo{Name: "v", FieldNames: []string{"v"}}
	for _, x := range []int{5, 20, 41, 58} {
		for _, op := range []string{"$lte", "$lt"} {
			cond := fmt.Sprintf(`{"v":{%q:%q}}`, op, values[x])
			params := &PlanParams{Tx: rtx, Sorter: query.MustParseSort("-v", "name")}
			idx := &CBOIndex{Info: info, Sketch: sk, Ns: ns, PartialSort: true, GroupFields: 1, ScalarProven: true, BoundFields: 1}
			idx.Bounds = ComputeSingleFieldBounds(info, mustParseBounds("v", cond))
			truth, pop := groupTruth(t, params, idx, 3)
			rows, _, _ := groupScan(params, idx, 3, float64(pop))
			assert.GreaterOrEqual(t, rows, float64(truth)-1, "x=%d %s", x, op)
			assert.LessOrEqual(t, rows, float64(truth)+8, "x=%d %s: the range holds %d", x, op, pop)
		}
	}
}

// A need the whole index, or the range of one point, is rated not to hold
// reads no index: the range is priced whole, its groups at the sketch's
// mean. A range between two values is located whatever it is rated at.
func TestGroupScan_WholeRangeLocatesNothing(t *testing.T) {
	rtx, ns, sk := groupTree(t, false, []any{0, 1, 2}, []int{5, 5, 5})
	params := &PlanParams{Tx: rtx, Sorter: query.MustParseSort("v", "name")}
	idx := &CBOIndex{Info: &IndexInfo{Name: "v", FieldNames: []string{"v"}}, Sketch: sk, Ns: ns, PartialSort: true, GroupFields: 1, ScalarProven: true}
	for _, need := range []float64{15, 16, 4000} {
		rows, group, _ := groupScan(params, idx, need, 15)
		assert.Equal(t, 15.0, rows, "need=%v", need)
		assert.InDelta(t, 5, group, 1, "need=%v", need)
	}
	require.Len(t, params.groupStats, 1)
	assert.False(t, params.groupStats[0].located)
	rows, _, _ := groupScan(params, idx, 14, 15)
	assert.True(t, params.groupStats[0].located)
	assert.Equal(t, 15.0, rows)

	ranged := *idx
	ranged.Bounds, ranged.BoundFields = ComputeSingleFieldBounds(idx.Info, mustParseBounds("v", `{"v":{"$lte":1}}`)), 1
	rows, _, _ = groupScan(params, &ranged, 50, 3)
	assert.True(t, params.groupStats[1].located)
	assert.Equal(t, 10.0, rows, "the range holds the ten entries the probe met")

	point := *idx
	point.Info = &IndexInfo{Name: "vx", FieldNames: []string{"v", "x"}}
	point.Bounds, point.BoundFields, point.PointLookup = ComputeSingleFieldBounds(idx.Info, mustParseBounds("v", `{"v":1}`)), 1, true
	point.SortMatchStart = 1
	rows, _, _ = groupScan(params, &point, 50, 5)
	assert.False(t, params.groupStats[2].located)
	assert.Equal(t, 5.0, rows)
}

// A level the sketch has no statistics of (no entry counted, or too few
// buckets to estimate from) reads no index either: its groups are priced at
// the default size.
func TestGroupScan_NoStatisticsLocatesNothing(t *testing.T) {
	rtx, ns, _ := groupTree(t, false, []any{0, 1, 2}, []int{5, 5, 5})
	few := NewIndexSketch(2, 1)
	few.Increment(0, []byte("v"))
	for name, sk := range map[string]*IndexSketch{"no entries": NewIndexSketch(DefaultSketchSize, 1), "two buckets": few} {
		params := &PlanParams{Tx: rtx, Sorter: query.MustParseSort("v", "name")}
		idx := &CBOIndex{Info: &IndexInfo{Name: "v", FieldNames: []string{"v"}}, Sketch: sk, Ns: ns, PartialSort: true, GroupFields: 1, ScalarProven: true}
		rows, group, early := groupScan(params, idx, 3, 15)
		assert.Equal(t, 11.0, rows, name)
		assert.Equal(t, 10.0, group, name)
		assert.True(t, early, name)
		require.Len(t, params.groupStats, 1, name)
		assert.False(t, params.groupStats[0].located, name)
		assert.False(t, params.groupStats[0].profRead, name)
	}
}

// The statistics of a candidate are read once per plan, and its scan is
// located once per need.
func TestPlanParams_GroupStatMemo(t *testing.T) {
	rtx, ns, sk := groupTree(t, false, []any{0, 1, 2}, []int{5, 5, 5})
	params := &PlanParams{Tx: rtx, Sorter: query.MustParseSort("v", "name")}
	idx := &CBOIndex{Info: &IndexInfo{Name: "v", FieldNames: []string{"v"}}, Sketch: sk, Ns: ns, PartialSort: true, GroupFields: 1, ScalarProven: true}
	other := *idx
	first := params.groupStat(idx)
	require.True(t, first.profile(idx, 0))
	assert.Same(t, first, params.groupStat(idx))
	assert.NotSame(t, params.groupStat(idx), params.groupStat(&other))
	assert.Len(t, params.groupStats, 2)

	first = params.groupStat(idx)
	m := first.read(params, idx, 0, 1, 7)
	require.True(t, m.measured)
	assert.Equal(t, 10.0, m.entries)
	// The same need is answered from the memo, another need located anew.
	first.loc.entries = -1
	assert.Equal(t, -1.0, first.read(params, idx, 0, 1, 7).entries)
	assert.Equal(t, 5.0, first.read(params, idx, 0, 1, 3).entries)
}

// Whether the conditions on a field leave a value is known from the bounds of
// the query. A list of thousands is not intersected once more for each index.
func TestBoundsMeet(t *testing.T) {
	ab := &IndexInfo{Name: "a,b", FieldNames: []string{"a", "b"}, FieldPaths: [][]string{{"a"}, {"b"}}}
	other := &IndexInfo{Name: "c", FieldNames: []string{"c"}, FieldPaths: [][]string{{"c"}}}
	idx := &CBOIndex{Info: ab, BoundFields: 2}
	for filter, want := range map[string]bool{
		`{"a":1,"b":{"$gt":1}}`:                          true,
		`{"a":1,"b":{"$gt":1,"$lt":5}}`:                  true,
		`{"a":1,"b":{"$in":[1,2,3],"$gt":2}}`:            true,
		`{"a":1,"b":{"$in":[1,2,3],"$gt":3}}`:            false,
		`{"a":1,"b":{"$gt":5,"$lt":1}}`:                  false,
		`{"$and":[{"a":1},{"a":2}],"b":1}`:               false,
		`{"$and":[{"a":1},{"a":{"$in":[1,2]}}],"b":1}`:   true,
		`{"a":1,"b":1,"$and":[{"c":1},{"c":2}]}`:         true, // not a field of the index
		`{"$and":[{"a":1},{"a":{"$gt":0}}],"b":[1,"x"]}`: true,
	} {
		cond := query.MustParseCondition(filter)
		br := &BoundsResult{}
		br.Build([]*IndexInfo{ab, other}, cond)
		assert.Equal(t, want, boundsMeet(&PlanParams{Filter: cond, FieldBounds: br}, idx), filter)
		assert.Equal(t, want, boundsMeet(&PlanParams{Filter: cond}, idx), "no bounds: %s", filter)
	}

	list := make([]string, 9000)
	for i := range list {
		list[i] = strconv.Itoa(i)
	}
	cond := query.MustParseCondition(`{"a":1,"b":{"$in":[` + strings.Join(list, ",") + `],"$gte":8999}}`)
	br := &BoundsResult{}
	br.Build([]*IndexInfo{ab}, cond)
	params := &PlanParams{Filter: cond, FieldBounds: br}
	require.True(t, boundsMeet(params, idx))
	assert.Zero(t, testing.AllocsPerRun(10, func() { boundsMeet(params, idx) }))
}

// On a descending index the entry key is found under that index's own
// bound padding: "ab\x00" continues "ab" and sorts on its other side there.
func TestGroupScan_FirstGroup_DescendingIndex(t *testing.T) {
	const heavy = 1400
	// "ab\x00" in heavy entries between a few of "ab" and of "ac", then
	// distinct values above them.
	values, counts := []any{"ab", "ab\x00", "ac"}, []int{3, heavy, 3}
	for v := range 300 {
		values, counts = append(values, fmt.Sprintf("m%03d", v)), append(counts, 1)
	}
	rtx, ns, sk := groupTree(t, true, values, counts)
	info := &IndexInfo{Name: "-s", FieldNames: []string{"s"}, Reverse: []bool{true}}
	scan := func(sort string, cond string, need float64) (rows, group float64) {
		return groupScanOn(rtx, ns, sk, info, sort, cond, need, 2000)
	}
	const shape = 0.01

	// The index's own order, values descending: the scan enters at "ab",
	// the greatest value the bound admits, not at "ab\x00" above it.
	rows, group := scan("-s", `{"s":{"$lte":"ab"}}`, 50)
	assert.Equal(t, 3.0, rows)
	assert.LessOrEqual(t, group, 3.0)
	rows, _ = scan("-s", `{"s":{"$lt":"ac"}}`, 50)
	assert.InEpsilon(t, heavy+1, rows, shape, `below "ac" the scan enters at "ab\x00"`)
	// Read backwards, values ascending: the least value above "ab" is
	// "ab\x00", the heavy group.
	rows, _ = scan("s", `{"s":{"$gt":"ab"}}`, 50)
	assert.InEpsilon(t, heavy+1, rows, shape)
	rows, _ = scan("s", `{"s":{"$gte":"ac"}}`, 50)
	assert.Equal(t, 51.0, rows)
	// Unbounded, the backward scan enters at "ab" and finds "ab\x00" right
	// behind it.
	rows, _ = scan("s", "", 50)
	assert.InEpsilon(t, 3+heavy+1, rows, shape)
	// "ab" ends where "ab\x00" starts, on either side of it: the group of
	// the limit's last row is not read into its continuation.
	rows, group = scan("s", "", 2)
	assert.Equal(t, 4.0, rows)
	assert.Equal(t, 3.0, group)
	rows, _ = scan("-s", `{"s":{"$lt":"ac"}}`, heavy)
	assert.Equal(t, heavy+1.0, rows, `the limit's last row is the last of "ab\x00": "ab" follows`)
}

// partialSortParams is a plan over n documents whose index m, proven scalar,
// holds runs of size equal values and orders the first field of
// Sort(m, name).
func partialSortParams(n, size, limit int) *PlanParams {
	return &PlanParams{
		Filter:    query.All{},
		Sorter:    query.MustParseSort("m", "name"),
		Limit:     limit,
		TotalDocs: n,
		Indexes: []CBOIndex{{
			Info:         &IndexInfo{Name: "m", FieldNames: []string{"m"}, FieldPaths: [][]string{{"m"}}},
			Sketch:       groupSketch(n/size*size, size, n%size),
			PartialSort:  true,
			GroupFields:  1,
			ScalarProven: true,
		}},
	}
}

// An index that orders the leading sort fields is an IndexScan candidate
// under a group-wise sort when the query has a LIMIT: whenever its groups are
// small against the collection, and never when one group holds every row.
func TestBuildPlan_PartialSort_GroupWise(t *testing.T) {
	plan := BuildPlan(partialSortParams(20000, 5, 50))
	assert.Equal(t, "IndexScan", plan.Name, plan.ExplainString())
	assert.Equal(t, "IndexScan(m) -> Fetch -> Dedup(canonical) -> TopK(50,group) -> Limit(50)", plan.String())
	sortIter := plan.Root.(*LimitIter).Source.(*SortIter)
	assert.Equal(t, 1, sortIter.GroupFields)
	require.NotNil(t, sortIter.Stop, "the scan ends with the group that fills the limit")
	assert.Equal(t, 1, sortIter.Stop.Fields)
	assert.Contains(t, plan.ExplainString(), "+ sort=", "the breakdown shows the group sort")

	for _, tc := range []struct {
		size int
		want string
	}{
		{size: 1000, want: "IndexScan"},
		{size: 5000, want: "IndexScan"},
		{size: 20000, want: "FullScan"},
	} {
		plan = BuildPlan(partialSortParams(20000, tc.size, 50))
		assert.Equal(t, tc.want, plan.Name, "size=%d:\n%s", tc.size, plan.ExplainString())
	}
}

// ownFilter is a filter of the caller's own.
type ownFilter struct{ query.Filter }

// A candidate feeds a group-wise sort only inside the gate. Outside it the
// plan is the one the same candidate gets without its GroupFields: the same
// chain, the same candidates at the same costs.
func TestGateGroupSort(t *testing.T) {
	name := query.MustParseSort("name")
	sparseDotted := &IndexInfo{Name: "m", FieldNames: []string{"o.m"}, FieldPaths: [][]string{{"o", "m"}}, Sparse: true}
	unique := &IndexInfo{Name: "m", FieldNames: []string{"m"}, FieldPaths: [][]string{{"m"}}, Unique: true}

	inside := partialSortParams(20000, 5, 50)
	gateGroupSort(inside)
	require.Equal(t, uint8(1), inside.Indexes[0].GroupFields)

	// A path through objects is no reason on a full index, nor is a sparse
	// index on a top-level field.
	dotted := partialSortParams(20000, 5, 50)
	dotted.Sorter = query.MustParseSort("o.m", "name")
	dotted.Indexes[0].Info = &IndexInfo{Name: "m", FieldNames: []string{"o.m"}, FieldPaths: [][]string{{"o", "m"}}}
	gateGroupSort(dotted)
	assert.Equal(t, uint8(1), dotted.Indexes[0].GroupFields)
	// A filter key on that path is one the bounds carry.
	dotted = partialSortParams(20000, 5, 50)
	dotted.Sorter = query.MustParseSort("o.m", "name")
	dotted.Filter = query.MustParseCondition(`{"o.m":{"$gt":3}}`)
	dotted.Indexes[0].Info = &IndexInfo{Name: "m", FieldNames: []string{"o.m"}, FieldPaths: [][]string{{"o", "m"}}}
	dotted.Indexes[0].Bounds, dotted.Indexes[0].BoundFields = mustParseBounds("o.m", `{"o.m":{"$gt":3}}`), 1
	assert.True(t, gateGroupSort(dotted))
	// One point that pins the fields before the run leaves it its groups.
	pinned := partialSortParams(20000, 5, 50)
	pinned.Indexes[0].Info = &IndexInfo{Name: "km", FieldNames: []string{"k", "m"}, FieldPaths: [][]string{{"k"}, {"m"}}}
	pinned.Indexes[0].Bounds, pinned.Indexes[0].PointLookup, pinned.Indexes[0].BoundFields = mustParseBounds("k", `{"k":3}`), true, 1
	pinned.Indexes[0].SortMatchStart = 1
	gateGroupSort(pinned)
	assert.Equal(t, uint8(1), pinned.Indexes[0].GroupFields)
	// Two bounds, the pieces of a $ne, are a scan the probe enters whole.
	ne := partialSortParams(20000, 5, 50)
	ne.Filter = query.MustParseCondition(`{"m":{"$ne":3}}`)
	ne.Indexes[0].Bounds, ne.Indexes[0].BoundFields = mustParseBounds("m", `{"m":{"$ne":3}}`), 1
	require.Len(t, ne.Indexes[0].Bounds, maxGroupBounds)
	gateGroupSort(ne)
	assert.Equal(t, uint8(1), ne.Indexes[0].GroupFields)
	// A range of the grouping field is a filter the bounds carry.
	ranged := partialSortParams(20000, 5, 50)
	ranged.Filter = query.MustParseCondition(`{"m":{"$gte":3,"$lt":900}}`)
	ranged.Indexes[0].Bounds, ranged.Indexes[0].BoundFields = mustParseBounds("m", `{"m":{"$gte":3,"$lt":900}}`), 1
	assert.True(t, gateGroupSort(ranged))
	// A sparse index on a top-level field, where the filter holds only
	// documents it has.
	sparse := partialSortParams(20000, 5, 50)
	sparse.Filter = query.MustParseCondition(`{"m":{"$exists":true}}`)
	sparse.Indexes[0].Info = &IndexInfo{Name: "m", FieldNames: []string{"m"}, FieldPaths: [][]string{{"m"}}, Sparse: true}
	assert.True(t, gateGroupSort(sparse))
	assert.Equal(t, uint8(1), sparse.Indexes[0].GroupFields)
	assert.False(t, gateGroupSort(&PlanParams{Indexes: []CBOIndex{{Info: sparse.Indexes[0].Info}}}))

	for _, tc := range []struct {
		name   string
		change func(p *PlanParams, idx *CBOIndex)
		noPlan bool // the params are not a whole plan's: the gate alone is asked
	}{
		{name: "no limit", change: func(p *PlanParams, _ *CBOIndex) { p.Limit = 0 }},
		{name: "an offset alone", change: func(p *PlanParams, _ *CBOIndex) { p.Limit, p.Offset = 0, 10 }},
		{name: "a count", change: func(p *PlanParams, _ *CBOIndex) { p.CountOnly = true }},
		{name: "no sorter", change: func(p *PlanParams, _ *CBOIndex) { p.Sorter = nil }},
		{name: "a custom sorter after the run", change: func(p *PlanParams, _ *CBOIndex) {
			p.Sorter = query.Sorts{query.MustParseSort("m"), &sortFieldStub{fields: []query.SortField{{Field: "name"}}}}
		}},
		{name: "a custom sorter alone", change: func(p *PlanParams, _ *CBOIndex) {
			p.Sorter = &sortFieldStub{fields: []query.SortField{{Field: "m"}, {Field: "name"}}}
		}},
		{name: "a sort field that reads another path", change: func(p *PlanParams, _ *CBOIndex) {
			p.Sorter = query.Sorts{&query.SortField{Field: "m", Path: []string{"o", "m"}}, name}
		}},
		{name: "a sort field without a path", change: func(p *PlanParams, _ *CBOIndex) {
			p.Sorter = query.Sorts{&query.SortField{Field: "m"}, name}
		}},
		{name: "a filter of the caller's own", change: func(p *PlanParams, _ *CBOIndex) {
			p.Filter = query.And{query.MustParseCondition(`{"name":{"$gt":"a"}}`), ownFilter{query.All{}}}
		}},
		{name: "a filter of the caller's own that bounds the index", change: func(p *PlanParams, idx *CBOIndex) {
			inner := query.MustParseCondition(`{"m":{"$gt":3}}`).(query.Key).Filter
			p.Filter = query.Key{Path: []string{"m"}, Filter: ownFilter{inner}}
			idx.Bounds, idx.BoundFields = mustParseBounds("m", `{"m":{"$gt":3}}`), 1
		}},
		{name: "primary-key bounds", change: func(p *PlanParams, _ *CBOIndex) {
			p.IDBounds = mustParseBounds("id", `{"id":{"$in":["a","b"]}}`)
		}},
		{name: "$text", noPlan: true, change: func(p *PlanParams, _ *CBOIndex) { p.Fts = &FtsQuerySpec{} }},
		{name: "$knn", noPlan: true, change: func(p *PlanParams, _ *CBOIndex) { p.Vector = &VectorQuerySpec{} }},
		{name: "the ordered second candidate", change: func(_ *PlanParams, idx *CBOIndex) { idx.Ordered = true }},
		{name: "no partial match", change: func(_ *PlanParams, idx *CBOIndex) { idx.PartialSort = false }},
		{name: "an exact match", change: func(_ *PlanParams, idx *CBOIndex) { idx.ExactSort = true }},
		{name: "a run as long as the sort", change: func(_ *PlanParams, idx *CBOIndex) { idx.GroupFields = 2 }},
		{name: "a run past the index's fields", change: func(_ *PlanParams, idx *CBOIndex) { idx.SortMatchStart = 1 }},
		{name: "an index without paths", change: func(_ *PlanParams, idx *CBOIndex) {
			idx.Info = &IndexInfo{Name: "m", FieldNames: []string{"m"}}
		}},
		{name: "a filter on a field the index does not hold", change: func(p *PlanParams, _ *CBOIndex) {
			p.Filter = query.MustParseCondition(`{"x":1}`)
		}},
		{name: "a filter key named like the index field that reads another path", change: func(p *PlanParams, idx *CBOIndex) {
			p.Sorter = query.MustParseSort("o.m", "name")
			p.Filter = query.Key{Path: []string{"o.m"}, Filter: query.NewComp(query.CompOpGt, 3)}
			idx.Info = &IndexInfo{Name: "m", FieldNames: []string{"o.m"}, FieldPaths: [][]string{{"o", "m"}}}
			idx.Bounds, idx.BoundFields = mustParseBounds("o.m", `{"o.m":{"$gt":3}}`), 1
		}},
		{name: "a key inside a key", change: func(p *PlanParams, idx *CBOIndex) {
			// The inner key reads m.m, and its bounds are taken for m's.
			p.Filter = query.Key{Path: []string{"m"}, Filter: query.Key{Path: []string{"m"}, Filter: query.NewComp(query.CompOpGt, 3)}}
			idx.Bounds, idx.BoundFields = mustParseBounds("m", `{"m":{"$gt":3}}`), 1
		}},
		{name: "a key inside a conjunction of a key", change: func(p *PlanParams, idx *CBOIndex) {
			p.Filter = query.Key{Path: []string{"m"}, Filter: query.And{
				query.NewComp(query.CompOpGt, 3),
				query.Key{Path: []string{"m"}, Filter: query.NewComp(query.CompOpLt, 900)},
			}}
			idx.Bounds, idx.BoundFields = mustParseBounds("m", `{"m":{"$gt":3}}`), 1
		}},
		{name: "an or inside a key", change: func(p *PlanParams, idx *CBOIndex) {
			p.Filter = query.Key{Path: []string{"m"}, Filter: query.Or{query.NewComp(query.CompOpLt, 3), query.NewComp(query.CompOpGt, 9)}}
			idx.Bounds, idx.BoundFields = append(mustParseBounds("m", `{"m":{"$lt":3}}`), mustParseBounds("m", `{"m":{"$gt":9}}`)...), 1
		}},
		{name: "a key three deep", change: func(p *PlanParams, idx *CBOIndex) {
			inner := query.Key{Path: []string{"m"}, Filter: query.Key{Path: []string{"m"}, Filter: query.NewComp(query.CompOpGt, 3)}}
			p.Filter = query.Key{Path: []string{"m"}, Filter: inner}
			idx.Bounds, idx.BoundFields = mustParseBounds("m", `{"m":{"$gt":3}}`), 1
		}},
		{name: "a pointer to a key", change: func(p *PlanParams, idx *CBOIndex) {
			// No shape the parser builds: the gate passes the keys it knows.
			p.Filter = &query.Key{Path: []string{"m"}, Filter: query.NewComp(query.CompOpGt, 3)}
			idx.Bounds, idx.BoundFields = mustParseBounds("m", `{"m":{"$gt":3}}`), 1
		}},
		{name: "a pointer to a key inside a key", change: func(p *PlanParams, idx *CBOIndex) {
			p.Filter = query.Key{Path: []string{"m"}, Filter: &query.Key{Path: []string{"m"}, Filter: query.NewComp(query.CompOpGt, 3)}}
			idx.Bounds, idx.BoundFields = mustParseBounds("m", `{"m":{"$gt":3}}`), 1
		}},
		{name: "a not inside a key", change: func(p *PlanParams, idx *CBOIndex) {
			p.Filter = query.And{
				query.MustParseCondition(`{"m":{"$gt":3}}`),
				query.Key{Path: []string{"m"}, Filter: query.Not{Filter: query.NewComp(query.CompOpGt, 9)}},
			}
			idx.Bounds, idx.BoundFields = mustParseBounds("m", `{"m":{"$gt":3}}`), 1
		}},
		{name: "an exists inside a key beside a range", change: func(p *PlanParams, idx *CBOIndex) {
			p.Filter = query.And{
				query.MustParseCondition(`{"m":{"$gt":3}}`),
				query.Key{Path: []string{"m"}, Filter: query.Exists{}},
			}
			idx.Bounds, idx.BoundFields = mustParseBounds("m", `{"m":{"$gt":3}}`), 1
		}},
		{name: "a predicate without bounds beside one with", change: func(p *PlanParams, idx *CBOIndex) {
			// An $in of no value matches no row and bounds nothing.
			p.Filter = query.MustParseCondition(`{"m":{"$gt":3,"$in":[]}}`)
			idx.Bounds, idx.BoundFields = mustParseBounds("m", `{"m":{"$gt":3}}`), 1
		}},
		{name: "a comparison to null beside a range", change: func(p *PlanParams, idx *CBOIndex) {
			p.Filter = query.MustParseCondition(`{"m":{"$gt":3,"$lt":null}}`)
			idx.Bounds, idx.BoundFields = mustParseBounds("m", `{"m":{"$gt":3}}`), 1
		}},
		{name: "bounds that reach a field behind the grouping ones", change: func(p *PlanParams, idx *CBOIndex) {
			p.Filter = query.MustParseCondition(`{"m":{"$gte":3},"x":{"$gt":1}}`)
			idx.Info = &IndexInfo{Name: "mx", FieldNames: []string{"m", "x"}, FieldPaths: [][]string{{"m"}, {"x"}}}
			idx.Bounds, idx.BoundFields = mustParseBounds("m", `{"m":{"$gte":3}}`), 2
		}},
		{name: "a filter on a field behind the bounds", change: func(p *PlanParams, idx *CBOIndex) {
			p.Sorter = query.MustParseSort("m", "name")
			p.Filter = query.MustParseCondition(`{"m":{"$gt":3},"x":1}`)
			idx.Info = &IndexInfo{Name: "mx", FieldNames: []string{"m", "x"}, FieldPaths: [][]string{{"m"}, {"x"}}}
			idx.Bounds, idx.BoundFields = mustParseBounds("m", `{"m":{"$gt":3}}`), 1
		}},
		{name: "a filter under an or", change: func(p *PlanParams, idx *CBOIndex) {
			p.Filter = query.MustParseCondition(`{"$or":[{"m":{"$lt":3}},{"m":{"$gt":9}}]}`)
			idx.Bounds, idx.BoundFields = append(mustParseBounds("m", `{"m":{"$lt":3}}`), mustParseBounds("m", `{"m":{"$gt":9}}`)...), 1
		}},
		{name: "a sparse index the filter does not complete", change: func(_ *PlanParams, idx *CBOIndex) {
			idx.Info = &IndexInfo{Name: "m", FieldNames: []string{"m"}, FieldPaths: [][]string{{"m"}}, Sparse: true}
		}},
		{name: "a sparse index over a path through objects", change: func(p *PlanParams, idx *CBOIndex) {
			p.Sorter, idx.Info = query.MustParseSort("o.m", "name"), sparseDotted
			p.Filter = query.MustParseCondition(`{"o.m":{"$exists":true}}`)
		}},
		{name: "one point that pins the grouping field", change: func(p *PlanParams, idx *CBOIndex) {
			p.Filter = query.MustParseCondition(`{"m":3}`)
			idx.Bounds, idx.PointLookup, idx.BoundFields = mustParseBounds("m", `{"m":3}`), true, 1
		}},
		{name: "a lookup of several points", change: func(p *PlanParams, idx *CBOIndex) {
			p.Filter = query.MustParseCondition(`{"m":{"$in":[1,2]}}`)
			idx.Bounds, idx.PointLookup, idx.BoundFields = mustParseBounds("m", `{"m":{"$in":[1,2]}}`), true, 1
		}},
		{name: "several points short of the run's end", change: func(p *PlanParams, idx *CBOIndex) {
			p.Sorter = query.MustParseSort("m", "x", "name")
			p.Filter = query.MustParseCondition(`{"m":{"$in":[1,2]}}`)
			idx.Info = &IndexInfo{Name: "mx", FieldNames: []string{"m", "x"}, FieldPaths: [][]string{{"m"}, {"x"}}}
			idx.GroupFields = 2
			idx.Bounds, idx.PointLookup, idx.BoundFields = mustParseBounds("m", `{"m":{"$in":[1,2]}}`), true, 1
		}},
		{name: "more than two bounds", change: func(p *PlanParams, idx *CBOIndex) {
			p.Filter = query.MustParseCondition(`{"$or":[{"m":{"$lt":1}},{"m":{"$gte":3,"$lt":5}},{"m":{"$gte":9}}]}`)
			idx.Bounds, idx.BoundFields = nil, 1
			for _, piece := range []string{`{"m":{"$lt":1}}`, `{"m":{"$gte":3,"$lt":5}}`, `{"m":{"$gte":9}}`} {
				idx.Bounds = append(idx.Bounds, mustParseBounds("m", piece)...)
			}
		}},
		{name: "a cover lookup", change: func(_ *PlanParams, idx *CBOIndex) {
			idx.Info = unique
			idx.Bounds, idx.PointLookup, idx.BoundFields = mustParseBounds("m", `{"m":{"$in":[1,2]}}`), true, 1
		}},
	} {
		gated := partialSortParams(20000, 5, 50)
		tc.change(gated, &gated.Indexes[0])
		plain := partialSortParams(20000, 5, 50)
		tc.change(plain, &plain.Indexes[0])
		plain.Indexes[0].GroupFields = 0

		if tc.noPlan {
			gateGroupSort(gated)
			assert.Zero(t, gated.Indexes[0].GroupFields, tc.name)
			continue
		}
		got, want := BuildPlan(gated), BuildPlan(plain)
		assert.Zero(t, gated.Indexes[0].GroupFields, tc.name)
		assert.Equal(t, want.String(), got.String(), tc.name)
		assert.Equal(t, want.ExplainString(), got.ExplainString(), tc.name)
		assert.NotContains(t, got.String(), "group", tc.name)
	}
}

// A bounded seek on an index that orders the leading sort fields sorts
// group-wise too, and its LIMIT stops it at a group's end.
func TestBuildPlan_PartialSort_Seek(t *testing.T) {
	params := partialSortParams(20000, 5, 50)
	params.Filter = query.MustParseCondition(`{"m":{"$gt":100}}`)
	idx := &params.Indexes[0]
	idx.Bounds, idx.BoundFields = mustParseBounds("m", `{"m":{"$gt":100}}`), 1
	plan := BuildPlan(params)
	assert.Contains(t, plan.String(), "IndexScan(m)[bounds=", plan.ExplainString())
	assert.Contains(t, plan.String(), "-> TopK(50,group) -> Limit(50)", plan.ExplainString())
	var seek, whole *CandidatePlan
	for i := range plan.Explain.Candidates {
		switch c := &plan.Explain.Candidates[i]; c.Name {
		case "IndexSeek(m)[group]":
			seek = c
		case "IndexSeek(m)":
			whole = c
		}
	}
	require.NotNil(t, seek, plan.ExplainString())
	assert.Less(t, seek.EstRows, 100.0, "the seek stops a group past the limit's rows")
	// The entry that ends the scan is read alone: the breakdown, which
	// charges it one read, adds up to the cost.
	assert.Contains(t, seek.Details(), fmt.Sprintf(" = %.1f", seek.Cost))
	assert.True(t, plan.Grouped)
	// The same seek with its rows sorted whole is priced beside it, as it
	// is without the group-wise sort.
	require.NotNil(t, whole, plan.ExplainString())
	plain := partialSortParams(20000, 5, 50)
	plain.Filter = params.Filter
	plain.Indexes[0].Bounds, plain.Indexes[0].BoundFields = mustParseBounds("m", `{"m":{"$gt":100}}`), 1
	plain.Indexes[0].GroupFields = 0
	assert.Equal(t, BuildPlan(plain).Cost, whole.Cost)
	assert.Contains(t, plan.ExplainString(), "+ 1×read(0.1) + sort=", "the entry that ends the scan is read, not fetched")
	assert.Contains(t, plan.ExplainString(), "+ group(16) ", "the breakdown shows what the group-wise plan costs")
}

// tightBounds are the bounds a proven index is seeked with for field: the
// intersection of the filter's predicates on it.
func tightBounds(f query.Filter, field string) query.Bounds {
	bs, _ := query.TightIndexBounds(f, field)
	return bs
}

// A candidate is priced as a group-wise sort only where it can win: where
// the entries its limit needs, with what such a plan costs before it saves
// one, cost less than the best of the plans that sort whole. Otherwise
// neither its proof, its sketch nor its index is read, and the plan and its
// report are those of the same candidates without the group-wise sort.
func TestBuildPlan_PartialSort_PricedOnlyWhereItCanWin(t *testing.T) {
	rtx, ns, sk := groupTree(t, false, []any{0, 1, 2, 3, 4, 5, 6, 7}, []int{5, 5, 5, 5, 5, 5, 5, 5})
	asked := 0
	mk := func() *PlanParams {
		p := partialSortParams(40, 5, 3)
		p.Tx = rtx
		p.Indexes[0].Sketch, p.Indexes[0].Ns = sk, ns
		p.Indexes[0].ScalarProven = false
		p.ScalarProof = func(info *IndexInfo) bool {
			asked++
			return info == p.Indexes[0].Info
		}
		// Another index orders the whole sort.
		p.Indexes = append(p.Indexes, CBOIndex{
			Info:      &IndexInfo{Name: "m,name", FieldNames: []string{"m", "name"}, FieldPaths: [][]string{{"m"}, {"name"}}},
			ExactSort: true,
		})
		return p
	}
	p := mk()
	plan := BuildPlan(p)
	assert.Equal(t, "IndexScan(m,name) -> Dedup(docid) -> Fetch -> Limit(3)", plan.String(), plan.ExplainString())
	assert.Empty(t, p.groupStats, "neither its index nor its sketch was read")
	assert.Zero(t, asked, "nor its proof")
	plain := mk()
	plain.Indexes[0].GroupFields = 0
	assert.Equal(t, BuildPlan(plain).ExplainString(), plan.ExplainString())

	// Without the exact index the same candidate is proven, located, and
	// chosen. The proof is read once for its seek and its scan.
	p = mk()
	p.Indexes = p.Indexes[:1]
	plan = BuildPlan(p)
	assert.Equal(t, "IndexScan(m) -> Fetch -> Dedup(canonical) -> TopK(3,group) -> Limit(3)", plan.String(), plan.ExplainString())
	assert.Contains(t, plan.ExplainString(), "IndexScan(m)[group] ", plan.ExplainString())
	assert.True(t, plan.Grouped)
	require.Len(t, p.groupStats, 1)
	assert.True(t, p.groupStats[0].located)
	assert.Equal(t, 1, asked)
	// Both fetch the first group; the entry that ends the scan is read alone.
	for i := range plan.Explain.Candidates {
		c := &plan.Explain.Candidates[i]
		if strings.HasSuffix(c.Name, "[group]") {
			assert.Equal(t, 5.0, c.EstRows, c.Name)
			assert.Contains(t, c.Details(), fmt.Sprintf(" = %.1f", c.Cost), c.Name)
		}
	}

	// A boost that makes it the cheapest has it located beside the exact one.
	p = mk()
	p.IndexHints = []IndexHintParam{{IndexName: "m", Boost: 1_000_000}}
	plan = BuildPlan(p)
	assert.Contains(t, plan.String(), "TopK(3,group)", plan.ExplainString())
	require.Len(t, p.groupStats, 1)
	assert.True(t, p.groupStats[0].located)

	// An index that is not proven scalar sorts whole, whatever it would
	// save: the plan is the one without the group-wise sort.
	for _, proof := range []func(*IndexInfo) bool{nil, func(*IndexInfo) bool { return false }} {
		p = mk()
		p.Indexes, p.ScalarProof = p.Indexes[:1], proof
		plain = mk()
		plain.Indexes = plain.Indexes[:1]
		plain.Indexes[0].GroupFields = 0
		plan = BuildPlan(p)
		assert.Equal(t, BuildPlan(plain).ExplainString(), plan.ExplainString())
		assert.NotContains(t, plan.String(), "group")
	}
}

// twoIndexTrees is two index trees over the same documents, counts[i] of
// pairs[i], with their sketches: one on the first field of the pairs, one
// on both.
func twoIndexTrees(t *testing.T, pairs [][2]any, counts []int) (rtx *btree.ReadTx, one, both *btree.Namespace, oneSk, bothSk *IndexSketch) {
	t.Helper()
	db, err := btree.Open(filepath.Join(t.TempDir(), "two.db"), btree.Options{PageSize: 4096, CacheSize: 128, InMemory: true})
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	wtx, err := db.BeginWrite()
	require.NoError(t, err)
	one, err = wtx.CreateNamespace("one")
	require.NoError(t, err)
	both, err = wtx.CreateNamespace("both")
	require.NoError(t, err)
	oneSk, bothSk = NewIndexSketch(DefaultSketchSize, 1), NewIndexSketch(DefaultSketchSize, 2)
	doc := 0
	for i, pr := range pairs {
		first := anyenc.AppendAnyValue(nil, pr[0])
		pair := anyenc.AppendAnyValue(bytes.Clone(first), pr[1])
		for range counts[i] {
			id := fmt.Sprintf("d%05d", doc)
			doc++
			require.NoError(t, wtx.Put(one, anyenc.AppendAnyValue(bytes.Clone(first), id), IndexValueScalar))
			require.NoError(t, wtx.Put(both, anyenc.AppendAnyValue(bytes.Clone(pair), id), IndexValueScalar))
			oneSk.Increment(0, first)
			bothSk.Increment(0, first)
			bothSk.Increment(1, pair)
		}
	}
	require.NoError(t, wtx.Commit())
	rtx, err = db.BeginRead()
	require.NoError(t, err)
	t.Cleanup(func() { _ = rtx.Rollback() })
	return rtx, one, both, oneSk, bothSk
}

// twoCandidates plans a sort by m with a limit of one row over the trees of
// twoIndexTrees, as two group-wise candidates: m,x on the tree that holds
// the pairs' second values behind m, m,y on the other. myFirst has m,y come
// first. It returns the parameters planned with, the plan, and the cost of
// each candidate the plan lists.
func twoCandidates(t *testing.T, pairs [][2]any, counts []int) func(myFirst bool, hints ...IndexHintParam) (*PlanParams, *Plan, map[string]float64) {
	t.Helper()
	mxInfo := &IndexInfo{Name: "m,x", FieldNames: []string{"m", "x"}, FieldPaths: [][]string{{"m"}, {"x"}}}
	myInfo := &IndexInfo{Name: "m,y", FieldNames: []string{"m", "y"}, FieldPaths: [][]string{{"m"}, {"y"}}}
	rtx, one, both, oneSk, bothSk := twoIndexTrees(t, pairs, counts)
	return func(myFirst bool, hints ...IndexHintParam) (*PlanParams, *Plan, map[string]float64) {
		mx := CBOIndex{Info: mxInfo, Sketch: bothSk, Ns: both, PartialSort: true, GroupFields: 1, ScalarProven: true}
		my := CBOIndex{Info: myInfo, Sketch: oneSk, Ns: one, PartialSort: true, GroupFields: 1, ScalarProven: true}
		p := &PlanParams{Tx: rtx, Filter: query.All{}, Sorter: query.MustParseSort("m", "name"), Limit: 1, TotalDocs: 40,
			Indexes: []CBOIndex{mx, my}, IndexHints: hints}
		if myFirst {
			p.Indexes[0], p.Indexes[1] = my, mx
		}
		plan := BuildPlan(p)
		costs := map[string]float64{}
		for _, c := range plan.Explain.Candidates {
			costs[c.Name] = c.Cost
		}
		return p, plan, costs
	}
}

// Of two candidates that read the same two entries the second could not beat
// the first by what locating it costs: it is not located, and the first is
// the lower name, whatever order they come in. A boost is weighed with the
// rest: one worth a locating has the other located, and chosen.
func TestBuildPlan_PartialSort_LocatedAgainstTheBest(t *testing.T) {
	var pairs [][2]any
	var counts []int
	for m := range 40 {
		pairs, counts = append(pairs, [2]any{m, "0"}), append(counts, 1)
	}
	build := twoCandidates(t, pairs, counts)
	located := func(p *PlanParams) (names []string) {
		for i := range p.groupStats {
			if p.groupStats[i].located {
				names = append(names, p.groupStats[i].idx.Info.Name)
			}
		}
		return names
	}
	for _, myFirst := range []bool{false, true} {
		p, plan, costs := build(myFirst)
		require.Len(t, costs, 2, plan.ExplainString())
		assert.True(t, plan.Grouped && strings.HasPrefix(plan.String(), "IndexScan(m,x)"), plan.ExplainString())
		assert.Equal(t, []string{"m,x"}, located(p), "myFirst=%v", myFirst)

		p, plan, _ = build(myFirst, IndexHintParam{IndexName: "m,y", Boost: 1})
		assert.True(t, plan.Grouped && strings.HasPrefix(plan.String(), "IndexScan(m,x)"), plan.ExplainString())
		assert.Equal(t, []string{"m,x"}, located(p), "myFirst=%v", myFirst)
		p, plan, _ = build(myFirst, IndexHintParam{IndexName: "m,y", Boost: int(CostGroupLocate) + 1})
		assert.True(t, plan.Grouped && strings.HasPrefix(plan.String(), "IndexScan(m,y)"), plan.ExplainString())
		assert.ElementsMatch(t, []string{"m,x", "m,y"}, located(p), "myFirst=%v", myFirst)
	}
}

// Two candidates that order as much of the sort read the same entries: what
// tells them apart is the length of their keys, measured for a candidate
// that is the best plan without them, and a hint's boost, weighed against
// it. The plan does not depend on the order they come in.
func TestBuildPlan_PartialSort_KeysDecide(t *testing.T) {
	mk := func(pairs [][2]any, counts []int) func(myFirst bool, hints ...IndexHintParam) (*PlanParams, *Plan, map[string]float64) {
		return twoCandidates(t, pairs, counts)
	}
	measured := func(p *PlanParams) (names []string) {
		for i := range p.groupStats {
			if p.groupStats[i].keysRead {
				names = append(names, p.groupStats[i].idx.Info.Name)
			}
		}
		return names
	}
	const gx, gy = "IndexScan(m,x)[group]", "IndexScan(m,y)[group]"

	// Every key of m,x spills: it loses by its keys alone.
	var pairs [][2]any
	var counts []int
	for m := range 8 {
		pairs, counts = append(pairs, [2]any{m, fmt.Sprintf("%d%s", m, strings.Repeat("x", 12000))}), append(counts, 5)
	}
	build := mk(pairs, counts)
	long := float64(len(anyenc.AppendAnyValue(anyenc.AppendAnyValue(anyenc.AppendAnyValue(nil, 0), pairs[0][1]), "d00000"))) / overflowBytes * CostKeyPage
	for _, myFirst := range []bool{false, true} {
		p, plan, costs := build(myFirst)
		require.Len(t, costs, 3, plan.ExplainString())
		assert.Less(t, costs[gy], costs["FullScan"], plan.ExplainString())
		assert.Less(t, costs[gy], costs[gx], plan.ExplainString())
		assert.True(t, plan.Grouped && strings.HasPrefix(plan.String(), "IndexScan(m,y)"), plan.ExplainString())
		assert.ElementsMatch(t, []string{"m,x", "m,y"}, measured(p), "myFirst=%v", myFirst)
		// The measure of m,x stopped where it lost: its scan reads six
		// such keys.
		assert.Less(t, costs[gx]-costs[gy], 6*long, plan.ExplainString())
	}

	// One long key in the scan: m,x costs less than the collection with it,
	// and m,y less by what that key costs. A boost on m,x is weighed against
	// the key: one that is worth less does not buy it, one worth more does.
	pairs, counts = [][2]any{{0, "0" + strings.Repeat("x", 6000)}, {0, "1"}}, []int{1, 4}
	for m := 1; m < 8; m++ {
		pairs, counts = append(pairs, [2]any{m, "0"}), append(counts, 5)
	}
	build = mk(pairs, counts)
	key := float64(len(anyenc.AppendAnyValue(anyenc.AppendAnyValue(anyenc.AppendAnyValue(nil, 0), pairs[0][1]), "d00000"))) / overflowBytes * CostKeyPage
	for _, myFirst := range []bool{false, true} {
		_, plan, costs := build(myFirst)
		require.Len(t, costs, 3, plan.ExplainString())
		assert.Less(t, costs[gx], costs["FullScan"], plan.ExplainString())
		assert.InDelta(t, key, costs[gx]-costs[gy], 1e-6, plan.ExplainString())
		assert.True(t, plan.Grouped && strings.HasPrefix(plan.String(), "IndexScan(m,y)"), plan.ExplainString())

		_, plan, costs = build(myFirst, IndexHintParam{IndexName: "m,x", Boost: int(key) - 1})
		assert.InDelta(t, key-float64(int(key)-1), costs[gx]-costs[gy], 1e-6, plan.ExplainString())
		assert.True(t, plan.Grouped && strings.HasPrefix(plan.String(), "IndexScan(m,y)"), plan.ExplainString())
		_, plan, _ = build(myFirst, IndexHintParam{IndexName: "m,x", Boost: int(key) + 1})
		assert.True(t, plan.Grouped && strings.HasPrefix(plan.String(), "IndexScan(m,x)"), plan.ExplainString())
		// A penalty on m,y is its own: m,x pays for its key and wins.
		_, plan, _ = build(myFirst, IndexHintParam{IndexName: "m,y", Boost: -int(key) - 1})
		assert.True(t, plan.Grouped && strings.HasPrefix(plan.String(), "IndexScan(m,x)"), plan.ExplainString())
	}

	// Short keys in both: they cost the same, and the lower name is the
	// plan. It is priced first, whatever the order the indexes come in, and
	// the candidate that ties and loses by its name is not measured.
	pairs, counts = nil, nil
	for m := range 8 {
		pairs, counts = append(pairs, [2]any{m, "0"}), append(counts, 5)
	}
	build = mk(pairs, counts)
	for _, myFirst := range []bool{false, true} {
		p, plan, costs := build(myFirst)
		require.Len(t, costs, 3, plan.ExplainString())
		assert.Equal(t, costs[gx], costs[gy], plan.ExplainString())
		assert.True(t, plan.Grouped && strings.HasPrefix(plan.String(), "IndexScan(m,x)"), plan.ExplainString())
		assert.Equal(t, []string{"m,x"}, measured(p))
	}

	// A first group that is most of the collection: both lose without the
	// price of their keys, and no key is measured, the long ones of m,x no
	// more than the others.
	pairs, counts = [][2]any{{0, strings.Repeat("x", 6000)}}, []int{33}
	for m := 1; m < 8; m++ {
		pairs, counts = append(pairs, [2]any{m, "0"}), append(counts, 1)
	}
	build = mk(pairs, counts)
	for _, myFirst := range []bool{false, true} {
		p, plan, costs := build(myFirst)
		require.Len(t, costs, 3, plan.ExplainString())
		assert.Equal(t, costs[gx], costs[gy], plan.ExplainString())
		assert.Greater(t, costs[gx], costs["FullScan"], plan.ExplainString())
		assert.False(t, plan.Grouped, plan.ExplainString())
		assert.Empty(t, measured(p), "myFirst=%v", myFirst)
		assert.NotContains(t, plan.ExplainString(), "keys=")
	}
}

// Predicates on one field that exclude one another leave the candidate one
// predicate's bounds and the others a residual: its entries are not the
// filter's rows, and it is priced as no group-wise plan.
func TestBuildPlan_PartialSort_ExcludingPredicates(t *testing.T) {
	mk := func(cond, bound string, group uint8) *PlanParams {
		p := partialSortParams(20000, 5, 50)
		p.Filter = query.MustParseCondition(cond)
		p.Indexes[0].Bounds, p.Indexes[0].BoundFields = mustParseBounds("m", bound), 1
		p.Indexes[0].GroupFields = group
		return p
	}
	const excluding, bound = `{"m":{"$gt":900,"$lt":3}}`, `{"m":{"$gt":900}}`
	p := mk(excluding, bound, 1)
	plan := BuildPlan(p)
	assert.False(t, plan.Grouped, plan.ExplainString())
	assert.Equal(t, BuildPlan(mk(excluding, bound, 0)).ExplainString(), plan.ExplainString())
	require.Len(t, p.groupStats, 1, "the candidate was asked")
	assert.False(t, p.groupStats[0].proven)
	assert.False(t, p.groupStats[0].located)

	// Predicates that meet are the bounds: the candidate is priced.
	const meeting = `{"m":{"$gt":900,"$lt":3000}}`
	p = mk(meeting, meeting, 1)
	plan = BuildPlan(p)
	assert.Contains(t, plan.ExplainString(), "[group]")
	require.Len(t, p.groupStats, 1)
	assert.True(t, p.groupStats[0].proven)
}

// A scan that reads its range whole sorts it whole: the group-wise plan is a
// candidate only where its scan ends before the range does. A range that is
// one group, and a limit no smaller than the range, keep the plan they have
// without the group-wise sort.
func TestBuildPlan_PartialSort_WholeRangeSortsWhole(t *testing.T) {
	values, counts := []any{0, 1, 2, 3}, []int{40, 40, 40, 40}
	rtx, ns, sk := groupTree(t, false, values, counts)
	for _, tc := range []struct {
		name  string
		cond  string
		limit int
		group bool
	}{
		{name: "a range of one group", cond: `{"m":{"$gte":1,"$lt":2}}`, limit: 3},
		{name: "a limit past the range", cond: `{"m":{"$gte":1,"$lt":3}}`, limit: 200},
		{name: "a limit the first group fills", cond: `{"m":{"$gte":1,"$lt":4}}`, limit: 3, group: true},
	} {
		mk := func(groupFields uint8) *PlanParams {
			p := partialSortParams(160, 40, tc.limit)
			p.Tx = rtx
			p.Filter = query.MustParseCondition(tc.cond)
			idx := &p.Indexes[0]
			idx.Sketch, idx.Ns, idx.GroupFields = sk, ns, groupFields
			idx.Bounds, idx.BoundFields = ComputeSingleFieldBounds(idx.Info, tightBounds(p.Filter, "m")), 1
			return p
		}
		plan, plain := BuildPlan(mk(1)), BuildPlan(mk(0))
		if tc.group {
			assert.Contains(t, plan.String(), fmt.Sprintf("TopK(%d,group)", tc.limit), "%s:\n%s", tc.name, plan.ExplainString())
			continue
		}
		assert.Equal(t, plain.ExplainString(), plan.ExplainString(), tc.name)
		assert.NotContains(t, plan.String(), "group", tc.name)
	}
}

// What the probe met of a range tells a scan that ends before it from one
// that reads it whole, whatever the range is rated at: an entry of the range
// behind the located group makes the scan early, and a group read to its end
// with none behind it is the range's last.
func TestGroupScan_EarlyIsWhatTheProbeMet(t *testing.T) {
	rtx, ns, sk := groupTree(t, false, []any{0, 1, 2}, []int{40, 40, 40})
	scan := func(cond string, sort string, need, pop float64) (rows float64, early bool) {
		params := &PlanParams{Tx: rtx, Sorter: query.MustParseSort(sort, "name")}
		idx := &CBOIndex{
			Info:   &IndexInfo{Name: "m", FieldNames: []string{"m"}, FieldPaths: [][]string{{"m"}}},
			Sketch: sk, Ns: ns, PartialSort: true, GroupFields: 1, ScalarProven: true,
		}
		if cond != "" {
			idx.Bounds, idx.BoundFields = ComputeSingleFieldBounds(idx.Info, tightBounds(query.MustParseCondition(cond), "m")), 1
		}
		rows, _, early = groupScan(params, idx, need, pop)
		return rows, early
	}
	// One group, in a range rated at many times its entries.
	rows, early := scan(`{"m":{"$gte":1,"$lt":2}}`, "m", 3, 1000)
	assert.Equal(t, 40.0, rows)
	assert.False(t, early)
	// The last group of the index, in either direction.
	rows, early = scan(`{"m":{"$gte":2}}`, "m", 3, 1000)
	assert.Equal(t, 40.0, rows)
	assert.False(t, early)
	rows, early = scan(`{"m":{"$lt":1}}`, "-m", 3, 1000)
	assert.Equal(t, 40.0, rows)
	assert.False(t, early)
	// Two groups, in a range rated at fewer entries than the first holds.
	rows, early = scan(`{"m":{"$gte":1}}`, "m", 3, 30)
	assert.Equal(t, 41.0, rows)
	assert.True(t, early)
	rows, early = scan(`{"m":{"$lte":1}}`, "-m", 3, 30)
	assert.Equal(t, 41.0, rows)
	assert.True(t, early)
	// The whole index: nothing bounds the entry past the group.
	rows, early = scan("", "m", 3, 30)
	assert.Equal(t, 41.0, rows)
	assert.True(t, early)
}

// A group too long to count that ends with the range is the range's last: the
// scan reads the range whole, whatever the range is rated at. "x\x00a" sorts
// behind "x", and on a descending index before it.
func TestGroupScan_LongGroupEndsTheRange(t *testing.T) {
	const heavy = 1400 // more than groupCount
	for _, desc := range []bool{false, true} {
		rtx, ns, sk := groupTree(t, desc, []any{"a", "x", "x\x00a", "z"}, []int{5, heavy, 20, 20})
		for _, tc := range []struct {
			cond, sort string
			need       float64
			early      bool
		}{
			{`{"m":{"$lte":"x"}}`, "m", 10, false},
			{`{"m":{"$lte":"x\u0000a"}}`, "m", 10, true},
			{`{"m":{"$lte":"y"}}`, "m", 10, true},
			{"", "m", 10, true},
			{`{"m":{"$gte":"x"}}`, "-m", 50, false},
			{`{"m":{"$gte":"b"}}`, "-m", 50, true},
			{"", "-m", 50, true},
		} {
			params := &PlanParams{Tx: rtx, Sorter: query.MustParseSort(tc.sort, "name")}
			idx := &CBOIndex{
				Info:   &IndexInfo{Name: "m", FieldNames: []string{"m"}, FieldPaths: [][]string{{"m"}}, Reverse: []bool{desc}},
				Sketch: sk, Ns: ns, Reverse: []bool{desc}, PartialSort: true, GroupFields: 1, ScalarProven: true,
			}
			if tc.cond != "" {
				idx.Bounds, idx.BoundFields = ComputeSingleFieldBounds(idx.Info, tightBounds(query.MustParseCondition(tc.cond), "m")), 1
			}
			rows, _, early := groupScan(params, idx, tc.need, 2*heavy)
			assert.Equal(t, tc.early, early, "%s by %s, descending index %v: %v rows", tc.cond, tc.sort, desc, rows)
			assert.InDelta(t, heavy, rows, 50, "%s by %s, descending index %v", tc.cond, tc.sort, desc)
		}
	}
}

// A range rated to hold a few rows is not located: the plan would cost more
// to price than a group-wise sort of it could save (CostGroupPlan,
// CostGroupLocate).
func TestBuildPlan_PartialSort_SmallRangeIsNotLocated(t *testing.T) {
	var values []any
	var counts []int
	for v := range 60 {
		values, counts = append(values, v), append(counts, 2)
	}
	rtx, ns, sk := groupTree(t, false, values, counts)
	mk := func(cond string) *PlanParams {
		p := partialSortParams(120, 2, 1)
		p.Tx = rtx
		p.Filter = query.MustParseCondition(cond)
		idx := &p.Indexes[0]
		idx.Sketch, idx.Ns = sk, ns
		idx.Bounds, idx.BoundFields = ComputeSingleFieldBounds(idx.Info, tightBounds(p.Filter, "m")), 1
		return p
	}
	p := mk(`{"m":{"$gte":10,"$lt":12}}`)
	plan := BuildPlan(p)
	assert.NotContains(t, plan.ExplainString(), "group", plan.ExplainString())
	assert.Empty(t, p.groupStats)

	// Six rows: a group-wise plan could save more than it costs, and less
	// than it costs to find out.
	p = mk(`{"m":{"$gte":10,"$lt":13}}`)
	plan = BuildPlan(p)
	assert.NotContains(t, plan.ExplainString(), "group", plan.ExplainString())
	assert.Empty(t, p.groupStats)

	p = mk(`{"m":{"$gte":10,"$lt":40}}`)
	plan = BuildPlan(p)
	assert.Contains(t, plan.String(), "TopK(1,group)", plan.ExplainString())
}

// Behind an equality prefix a group is a run of the pinned fields and the
// run's: the stop compares them all.
func TestBuildPlan_PartialSort_EqualityPrefix(t *testing.T) {
	params := partialSortParams(20000, 5, 50)
	params.Filter = query.MustParseCondition(`{"k":3}`)
	idx := &params.Indexes[0]
	idx.Info = &IndexInfo{Name: "km", FieldNames: []string{"k", "m"}, FieldPaths: [][]string{{"k"}, {"m"}}}
	idx.Bounds, idx.PointLookup, idx.BoundFields = mustParseBounds("k", `{"k":3}`), true, 1
	idx.SortMatchStart = 1
	// k=3 holds 5,000 entries, in runs of five by m.
	idx.Sketch = NewIndexSketch(DefaultSketchSize, 2)
	k := anyenc.AppendAnyValue(nil, 3)
	for m := range 1000 {
		for range 5 {
			idx.Sketch.Increment(0, k)
			idx.Sketch.Increment(1, anyenc.AppendAnyValue(append([]byte(nil), k...), m))
		}
	}
	plan := BuildPlan(params)
	sortIter, ok := plan.Root.(*LimitIter).Source.(*SortIter)
	require.True(t, ok, plan.String())
	assert.Equal(t, 1, sortIter.GroupFields, plan.ExplainString())
	require.NotNil(t, sortIter.Stop, plan.String())
	assert.Equal(t, 2, sortIter.Stop.Fields)
	assert.True(t, sortIter.Stop.Whole, "the two fields are the index's")
}

// Of a key read in part only its beginning is known. A bound holds it where
// that beginning is the beginning of the bound's edge too, and where it lies
// inside the bound for all the key may go on with.
func TestCutWithin(t *testing.T) {
	long := anyenc.AppendAnyValue(nil, strings.Repeat("g", 6500))
	cut := anyenc.AppendAnyValue(append([]byte(nil), long...), "d1")[:500]
	enc := func(s string) []byte { return anyenc.AppendAnyValue(nil, s) }
	for _, tc := range []struct {
		name   string
		bound  query.Bound
		within bool
	}{
		{name: "from the value itself", bound: query.Bound{Start: long, StartInclude: true}, within: true},
		{name: "the value's own point", bound: query.Bound{Start: long, End: append(append([]byte(nil), long...), 0xff), StartInclude: true, EndInclude: true}, within: true},
		{name: "up to the value", bound: query.Bound{End: long, EndInclude: true}, within: true},
		{name: "around it", bound: query.Bound{Start: enc("a"), End: enc("z"), StartInclude: true}, within: true},
		{name: "from behind it", bound: query.Bound{Start: enc("h"), StartInclude: true}},
		{name: "up to before it", bound: query.Bound{End: enc("f"), EndInclude: true}},
	} {
		b := query.Bounds{tc.bound}
		assert.Equal(t, tc.within, cutWithin(b, cut), tc.name)
		p := &groupProbe{cut: true}
		assert.Equal(t, tc.within, p.within(b, cut), tc.name)
	}
	// Read whole, the key is compared as it is.
	whole := &groupProbe{}
	b := query.Bounds{{Start: long, StartInclude: true}}
	assert.False(t, whole.within(b, cut))
	assert.True(t, whole.within(b, anyenc.AppendAnyValue(append([]byte(nil), long...), "d1")))
}
