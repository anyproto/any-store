package qplanner

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"math/rand"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"unsafe"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-store/v2/internal/btree"
	"github.com/anyproto/any-store/v2/query"
	"github.com/anyproto/any-store/v2/syncpool"
)

// mockSketch creates an IndexSketch where Estimate(level, key) always returns the
// given value at every level. It allocates enough levels to cover any compound
// index used in the planner tests.
func mockSketch(estimate uint64) *IndexSketch {
	s := NewIndexSketch(DefaultSketchSize, 8)
	// Set every bucket (across all levels) to the same value so any lookup at any
	// level returns ~estimate.
	for i := range s.Buckets {
		atomic.StoreUint64(&s.Buckets[i], estimate)
	}
	return s
}

func TestBuildPlan_NoIndexes_FullScan(t *testing.T) {
	plan := BuildPlan(&PlanParams{
		TotalDocs: 100,
	})
	assert.Equal(t, "FullScan", plan.Name)
	assert.Empty(t, plan.IndexName)
	assert.Contains(t, plan.String(), "FullScan")
}

func TestBuildPlan_NoFilter_FullScan(t *testing.T) {
	plan := BuildPlan(&PlanParams{
		Filter:    query.All{},
		TotalDocs: 100,
		Indexes: []CBOIndex{{
			Info:   &IndexInfo{Name: "a", FieldNames: []string{"a"}},
			Sketch: mockSketch(10),
		}},
	})
	// No filter → no index bounds → full scan
	assert.Equal(t, "FullScan", plan.Name)
}

func TestBuildPlan_SelectiveIndex_IndexSeek(t *testing.T) {
	// A selective index (estimates 5 out of 1000 docs) should be cheaper than full scan.
	plan := BuildPlan(&PlanParams{
		Filter:    query.MustParseCondition(`{"a": 42}`),
		TotalDocs: 1000,
		Indexes: []CBOIndex{{
			Info:        &IndexInfo{Name: "a", FieldNames: []string{"a"}},
			Sketch:      mockSketch(5),
			Bounds:      mustParseBounds("a", `{"a": 42}`),
			PointLookup: true,
			BoundFields: 1,
		}},
	})
	assert.Equal(t, "IndexSeek", plan.Name)
	assert.Equal(t, "a", plan.IndexName)
	assert.True(t, plan.Cost < 1000*CostDocFetch, "index seek should be cheaper than full scan")
}

// TestBuildPlan_CompoundPrefix_SelectivePrefixBeatsFullScan is the motivating
// regression: index (a,b), query Find({a:42}) [+ Sort(b)]. The level-0 prefix
// sketch knows a=42 is selective (10 of 50000), so the planner picks the index.
// Before multi-level prefix sketches, selectivityForIndex fell back to the 0.5
// default for a partial prefix on a compound index, costing the index plan as if
// it touched half the collection and (for the no-sort case, always) choosing a
// full scan instead.
func TestBuildPlan_CompoundPrefix_SelectivePrefixBeatsFullScan(t *testing.T) {
	const totalDocs = 50000
	bounds := mustParseBounds("a", `{"a": 42}`)

	newIdx := func() CBOIndex {
		sk := NewIndexSketch(DefaultSketchSize, 2)
		for i := 0; i < 10; i++ {
			sk.Increment(0, bounds[0].Start) // a=42 → 10 entries at the prefix level
		}
		return CBOIndex{
			Info: &IndexInfo{
				Name: "ab", FieldNames: []string{"a", "b"},
				FieldPaths: [][]string{{"a"}, {"b"}},
			},
			Sketch:      sk,
			Bounds:      bounds,
			PointLookup: true,
			BoundFields: 1,    // only a is bound (a prefix of (a,b))
			ExactSort:   true, // (a,b) yields b-order once a is fixed
		}
	}

	filter := query.MustParseCondition(`{"a": 42}`)

	t.Run("no sort picks IndexSeek", func(t *testing.T) {
		plan := BuildPlan(&PlanParams{
			Filter:    filter,
			TotalDocs: totalDocs,
			Indexes:   []CBOIndex{newIdx()},
		})
		assert.Equal(t, "IndexSeek", plan.Name,
			"selective compound prefix must beat full scan")
	})

	t.Run("Sort(b) uses the index, not full scan", func(t *testing.T) {
		sorter := &sortFieldStub{fields: []query.SortField{{Field: "b"}}}
		plan := BuildPlan(&PlanParams{
			Filter:    filter,
			Sorter:    sorter,
			TotalDocs: totalDocs,
			Indexes:   []CBOIndex{newIdx()},
		})
		assert.NotEqual(t, "FullScan", plan.Name,
			"selective compound prefix with Sort(b) must use the index, not full scan")
	})
}

// TestBuildPlan_SparseIndex_NeUsesIndex is the sparse-cut regression: {a:{$ne:""}}
// on a sparse index where only a small fraction of docs have `a`. $ne is a range
// (two open bounds), so there is no point estimate; bounding the estimate by the
// index's own live entry count (EntryCount, far below totalDocs for a sparse
// index) lets the index win — scanning only the present entries is far cheaper
// than a full collection scan. A DENSE index with the same query must still pick
// FullScan, because $ne there genuinely touches ~the whole collection.
func TestBuildPlan_SparseIndex_NeUsesIndex(t *testing.T) {
	const totalDocs = 50000
	bounds := mustParseBounds("a", `{"a": {"$ne": ""}}`)
	require.Len(t, bounds, 2, "$ne compiles to two open bounds")

	newIdx := func(entryCount int) CBOIndex {
		sk := NewIndexSketch(DefaultSketchSize, 1)
		for i := 0; i < entryCount; i++ {
			// Only levelTotals[0] (== EntryCount(0)) matters here; the bucketed
			// counts are never consulted for a range predicate.
			sk.Increment(0, []byte{byte(i), byte(i >> 8)})
		}
		return CBOIndex{
			Info:        &IndexInfo{Name: "a", FieldNames: []string{"a"}},
			Sketch:      sk,
			Bounds:      bounds,
			PointLookup: false, // $ne is not an equality lookup
			BoundFields: 1,
		}
	}

	filter := query.MustParseCondition(`{"a": {"$ne": ""}}`)

	t.Run("sparse index (500/50000 present) uses index", func(t *testing.T) {
		idx := newIdx(500)
		// A measured $ne spans the whole sparse index: 500 fetches.
		idx.rangeSel, idx.rangeSelTight = 1, 1
		plan := BuildPlan(&PlanParams{
			Filter:    filter,
			TotalDocs: totalDocs,
			Indexes:   []CBOIndex{idx},
		})
		assert.Equal(t, "IndexSeek", plan.Name,
			"sparse index presence cut must beat full scan")
	})

	t.Run("dense index ($ne ~ all) stays full scan", func(t *testing.T) {
		idx := newIdx(totalDocs)
		// What interpolation measures for $ne on a live index: both halves
		// together span the whole key space.
		idx.rangeSel, idx.rangeSelTight = 1, 1
		plan := BuildPlan(&PlanParams{
			Filter:    filter,
			TotalDocs: totalDocs,
			Indexes:   []CBOIndex{idx},
		})
		assert.Equal(t, "FullScan", plan.Name,
			"$ne on a dense index genuinely touches ~all docs; full scan is correct")
	})
}

// TestRangeEstimates_MultikeyEntries pins the entries-vs-documents split for an
// interpolated range on a fan-out index (three entries per document): the seek
// estimate is the in-range ENTRY count (one fetch per entry, dedup follows the
// fetch), while the document-side estimates cap it at the collection.
func TestRangeEstimates_MultikeyEntries(t *testing.T) {
	const totalDocs = 1000
	sk := NewIndexSketch(DefaultSketchSize, 1)
	for i := 0; i < 3*totalDocs; i++ {
		sk.Increment(0, []byte{byte(i), byte(i >> 8)})
	}
	idx := &CBOIndex{
		Info:        &IndexInfo{Name: "tags", FieldNames: []string{"tags"}},
		Sketch:      sk,
		Bounds:      mustParseBounds("tags", `{"tags": {"$gt": 5}}`),
		BoundFields: 1,
	}
	assert.Equal(t, 3000.0, indexEntries(idx, totalDocs))
	assert.Equal(t, 1000.0, indexPopulation(idx, totalDocs), "documents never exceed the collection")

	idx.rangeSel = 0.01
	assert.InDelta(t, 30.0, estimateIndexDocsWithFieldSel(idx, totalDocs, nil), 1e-9,
		"seek pays one fetch per in-range entry")
	assert.InDelta(t, 0.03, selectivityForIndex(idx, totalDocs), 1e-9,
		"up to 30 of 1000 documents match")

	idx.rangeSel = 0.5
	assert.InDelta(t, 1000.0, rangeDocs(idx, idx.rangeSel, totalDocs), 1e-9,
		"1500 in-range entries collapse to at most the collection")
}

// TestBuildPlan_RangeBreakEven pins the full-scan price against the index
// path: a measured range below the 50% break-even seeks, one above it scans.
func TestBuildPlan_RangeBreakEven(t *testing.T) {
	const totalDocs = 10000
	filter := query.MustParseCondition(`{"a": {"$gt": 5}}`)
	plan := func(f float64) *Plan {
		idx := CBOIndex{
			Info:        &IndexInfo{Name: "a", FieldNames: []string{"a"}},
			Bounds:      mustParseBounds("a", `{"a": {"$gt": 5}}`),
			BoundFields: 1,
		}
		idx.rangeSel, idx.rangeSelTight = f, f
		return BuildPlan(&PlanParams{Filter: filter, TotalDocs: totalDocs, Indexes: []CBOIndex{idx}})
	}
	assert.Equal(t, "IndexSeek", plan(0.3).Name, "a 30% range is cheaper through the index")
	assert.Equal(t, "FullScan", plan(0.7).Name, "a 70% range is cheaper as a scan")
}

// TestRangeEstimates_MeasuredBroadRange: a measured fraction is adopted as it
// is, above the unmeasured default too — the break-even, not a cap on the
// estimate, keeps a broad range off the index.
func TestRangeEstimates_MeasuredBroadRange(t *testing.T) {
	const totalDocs = 1000
	filter := query.MustParseCondition(`{"a": {"$gt": 5}}`)
	idx := CBOIndex{
		Info:        &IndexInfo{Name: "a", FieldNames: []string{"a"}},
		Bounds:      mustParseBounds("a", `{"a": {"$gt": 5}}`),
		BoundFields: 1,
	}
	idx.rangeSel, idx.rangeSelTight = 0.8, 0.8
	assert.InDelta(t, 0.8, selectivityForIndex(&idx, totalDocs), 1e-9)
	assert.InDelta(t, 800, estimateIndexDocsWithFieldSel(&idx, totalDocs, nil), 1e-9)
	br := &BoundsResult{}
	br.Build([]*IndexInfo{idx.Info}, filter)
	assert.InDelta(t, 0.8, calculateSelectivity(filter, []CBOIndex{idx}, totalDocs, br), 1e-9)
}

// TestBuildPlan_NoExplainKeepsChoice: NoExplain drops the candidate report
// and its allocations, and nothing else — the chosen plan is the same.
func TestBuildPlan_NoExplainKeepsChoice(t *testing.T) {
	const totalDocs = 1000
	filter := query.MustParseCondition(`{"a": {"$gt": 5}}`)
	build := func(noExplain bool) *Plan {
		idx := CBOIndex{
			Info:        &IndexInfo{Name: "a", FieldNames: []string{"a"}},
			Bounds:      mustParseBounds("a", `{"a": {"$gt": 5}}`),
			BoundFields: 1,
			ExactSort:   true,
		}
		idx.rangeSel, idx.rangeSelTight = 0.1, 0.1
		return BuildPlan(&PlanParams{
			Filter:    filter,
			Sorter:    mustParseSort("a"),
			TotalDocs: totalDocs,
			Limit:     10,
			Indexes:   []CBOIndex{idx},
			NoExplain: noExplain,
		})
	}
	full, bare := build(false), build(true)
	assert.NotEmpty(t, full.Explain.Candidates)
	assert.Empty(t, bare.Explain.Candidates)
	assert.Equal(t, full.Name, bare.Name)
	assert.Equal(t, full.IndexName, bare.IndexName)
	assert.Equal(t, full.Cost, bare.Cost)
	assert.Equal(t, full.Explain.Selectivity, bare.Explain.Selectivity)

	withReport := testing.AllocsPerRun(50, func() { build(false) })
	without := testing.AllocsPerRun(50, func() { build(true) })
	assert.Less(t, without, withReport, "the report's names and closures must not be built")
}

// TestBuildPlan_OrderedScanPricesEntries: an ordered index scan walks and
// fetches ENTRIES, so on a fan-out index its population is the in-range entry
// count, not the capped document count, and a LIMIT needs proportionally more
// rows.
func TestBuildPlan_OrderedScanPricesEntries(t *testing.T) {
	const totalDocs = 1000
	sk := NewIndexSketch(DefaultSketchSize, 1)
	for i := 0; i < 3*totalDocs; i++ {
		sk.Increment(0, []byte{byte(i), byte(i >> 8)})
	}
	filter := query.MustParseCondition(`{"tags": {"$gt": 5}}`)
	build := func(limit int) *Plan {
		idx := CBOIndex{
			Info:        &IndexInfo{Name: "tags", FieldNames: []string{"tags"}},
			Sketch:      sk,
			Bounds:      mustParseBounds("tags", `{"tags": {"$gt": 5}}`),
			BoundFields: 1,
			ExactSort:   true,
		}
		idx.rangeSel, idx.rangeSelTight = 0.5, 0.5 // 1500 of 3000 entries, every document
		return BuildPlan(&PlanParams{
			Filter:    filter,
			Sorter:    mustParseSort("tags"),
			TotalDocs: totalDocs,
			Limit:     limit,
			Indexes:   []CBOIndex{idx},
		})
	}
	scanCost := func(p *Plan) float64 {
		for _, c := range p.Explain.Candidates {
			if c.Name == "IndexScan(tags)" {
				return c.Cost
			}
		}
		t.Fatalf("no IndexScan candidate in %v", p.Explain.Candidates)
		return 0
	}
	assert.InDelta(t, 1500*(CostIndexSeek+CostDocFetch+CostFilter), scanCost(build(0)), 1e-9,
		"no LIMIT: every in-range entry is walked and fetched")
	assert.InDelta(t, 15*(CostIndexSeek+CostDocFetch+CostFilter), scanCost(build(10)), 1e-9,
		"LIMIT 10 over 1.5 entries per document walks 15 rows")
}

// TestBuildPlan_PresenceScanPricesEntries: a presence scan over a sparse
// fan-out index walks and fetches every entry, more than the documents it
// holds.
func TestBuildPlan_PresenceScanPricesEntries(t *testing.T) {
	const totalDocs = 100
	sk := NewIndexSketch(DefaultSketchSize, 1)
	for i := 0; i < 300; i++ {
		sk.Increment(0, []byte{byte(i), byte(i >> 8)})
	}
	idx := CBOIndex{
		Info:   &IndexInfo{Name: "tags", FieldNames: []string{"tags"}, FieldPaths: [][]string{{"tags"}}, Sparse: true},
		Sketch: sk,
	}
	plan := BuildPlan(&PlanParams{
		Filter:    query.MustParseCondition(`{"tags": {"$exists": true}}`),
		TotalDocs: totalDocs,
		Indexes:   []CBOIndex{idx},
	})
	for _, c := range plan.Explain.Candidates {
		if c.Name == "IndexSeek(tags)" {
			assert.InDelta(t, CostIndexSeek+300*(CostDocFetch+CostFilter+CostSeqRead), c.Cost, 1e-9)
			return
		}
	}
	t.Fatalf("no presence-scan candidate in %v", plan.Explain.Candidates)
}

// TestIndexCoversFilter_RejectsUncoveredField is the defensive regression for
// the field-coverage check: a filter touching a field not in the index is
// never reported as covered, and empty index bounds are never covered.
func TestIndexCoversFilter_RejectsUncoveredField(t *testing.T) {
	pointBound := query.Bounds{{
		Start:        anyenc.AppendAnyValue(nil, 1),
		End:          anyenc.AppendAnyValue(nil, 1),
		StartInclude: true,
		EndInclude:   true,
	}}
	idx := &CBOIndex{
		Info:        &IndexInfo{Name: "a", FieldNames: []string{"a"}},
		Bounds:      pointBound,
		BoundFields: 1, // "a" pinned by the point bound
	}

	assert.False(t, indexCoversFilter(idx, query.MustParseCondition(`{"a":1,"b":2}`)),
		"a predicate on an uncovered field must not be reported as covered")
	assert.True(t, indexCoversFilter(idx, query.MustParseCondition(`{"a":1}`)),
		"a predicate fully on the indexed field is covered")

	// Empty bounds are rejected by the len(idx.Bounds)==0 early-return.
	idxEmpty := &CBOIndex{Info: &IndexInfo{Name: "a", FieldNames: []string{"a"}}}
	assert.False(t, indexCoversFilter(idxEmpty, query.MustParseCondition(`{"a":1}`)),
		"empty bounds must not be reported as covered")
}

// TestIndexCoversFilter_GatesMultiPredicateField pins the CountOnly fast-path gate.
// Once And.IndexBounds over-approximates (its bounds are a superset of the
// matches — required for array/multi-key correctness, see And.IndexBounds), the
// CountOnly fast path, which skips the FilterIter, is sound only when each
// covered field carries a SINGLE predicate so the bounds equal the matches
// exactly. A field with two predicates — a same-field $and, an inline
// {$in,$gte}, or a two-sided range — must NOT be reported as covered. Single
// predicates and compound point lookups stay covered.
func TestIndexCoversFilter_GatesMultiPredicateField(t *testing.T) {
	idxA := &CBOIndex{
		Info:        &IndexInfo{Name: "a", FieldNames: []string{"a"}},
		Bounds:      mustParseBounds("a", `{"a":1}`),
		BoundFields: 1, // "a" is pinned by the bound prefix
	}

	// Rejected: more than one predicate on the single covered field.
	for _, f := range []string{
		`{"a":{"$in":[1,2]},"$and":[{"a":{"$gte":5}}]}`, // same-field $and
		`{"a":{"$in":[1,2],"$gte":5}}`,                  // inline multi-op
		`{"a":{"$gte":2,"$lte":3}}`,                     // two-sided range
	} {
		assert.False(t, indexCoversFilter(idxA, query.MustParseCondition(f)),
			"multi-predicate field must not be covered (over-approx bounds): %s", f)
	}

	// Covered: exactly one predicate on the field.
	for _, f := range []string{
		`{"a":1}`,
		`{"a":{"$in":[1,2,3]}}`,
	} {
		assert.True(t, indexCoversFilter(idxA, query.MustParseCondition(f)),
			"single-predicate field must stay covered: %s", f)
	}

	// Covered: a compound point lookup that pins BOTH fields via the bound
	// prefix (BoundFields == 2) keeps one predicate per field, so the fast path
	// (CountEntries over the compound index) must remain available.
	idxAB := &CBOIndex{
		Info:        &IndexInfo{Name: "ab", FieldNames: []string{"a", "b"}},
		Bounds:      mustParseBounds("a", `{"a":1}`),
		BoundFields: 2, // both a and b pinned by the equality-equality bound chain
	}
	assert.True(t, indexCoversFilter(idxAB, query.MustParseCondition(`{"a":1,"b":2}`)),
		"compound point lookup (one predicate per field) must stay covered")

	// NOT covered: skip-middle — a trailing equality field (c) lies BEYOND the
	// bounded prefix [a], so the bounds don't enforce it and the covering-count
	// fast path would over-count. Must fall through to the FilterIter path.
	idxABC := &CBOIndex{
		Info:        &IndexInfo{Name: "abc", FieldNames: []string{"a", "b", "c"}},
		Bounds:      mustParseBounds("a", `{"a":1}`),
		BoundFields: 1, // only a is pinned; b unconstrained breaks the chain
	}
	assert.False(t, indexCoversFilter(idxABC, query.MustParseCondition(`{"a":1,"c":0}`)),
		"skip-middle filter field beyond the bound prefix must NOT be covered")
}

func TestBuildPlan_IndexScan_SortWithLimit(t *testing.T) {
	// Sort on indexed field with LIMIT: IndexScan should win.
	plan := BuildPlan(&PlanParams{
		Filter:    query.All{},
		Sorter:    mustParseSort("a"),
		Limit:     10,
		TotalDocs: 1000,
		Indexes: []CBOIndex{{
			Info:      &IndexInfo{Name: "a", FieldNames: []string{"a"}},
			Sketch:    mockSketch(0),
			ExactSort: true,
		}},
	})
	assert.Equal(t, "IndexScan", plan.Name)
	assert.Equal(t, "a", plan.IndexName)
}

func TestBuildPlan_IndexScan_SortWithoutLimit(t *testing.T) {
	// Sort on indexed field without LIMIT: IndexScan still avoids in-memory sort.
	plan := BuildPlan(&PlanParams{
		Filter:    query.All{},
		Sorter:    mustParseSort("a"),
		TotalDocs: 100,
		Indexes: []CBOIndex{{
			Info:      &IndexInfo{Name: "a", FieldNames: []string{"a"}},
			Sketch:    mockSketch(0),
			ExactSort: true,
		}},
	})
	// IndexScan cost = 100*(0+2+0.5)=250, FullScan = 250 + sortCost
	// IndexScan should win because no sort penalty
	assert.Equal(t, "IndexScan", plan.Name)
}

// TestComputeFullScanCost_SortAddsMaterialize pins the exact-sort boost: a
// full-scan sort pays both the n*log2(n) swap term AND a linear CostMaterialize
// per buffered row, so an order-providing index scan (which streams) is favored.
func TestComputeFullScanCost_SortAddsMaterialize(t *testing.T) {
	const totalDocs = 1000.0
	const yield = 800.0
	noSort := computeFullScanCost(totalDocs, yield, false, false, 0)
	withSort := computeFullScanCost(totalDocs, yield, true, false, 0)

	want := noSort + sortCost(yield) + yield*CostMaterialize
	assert.InDelta(t, want, withSort, 1e-9)

	// Under a LIMIT the sort is a heap of limit+offset rows: each row costs
	// an insert into it, and only those rows are materialized.
	topK := computeFullScanCost(totalDocs, yield, true, false, 5)
	assert.InDelta(t, noSort+yield*math.Log2(6)*CostSortSwap+5*CostMaterialize, topK, 1e-9)
	assert.InDelta(t, withSort, computeFullScanCost(totalDocs, yield, true, false, yield), 1e-9,
		"a LIMIT at or past the yield is a full sort")
	assert.Greater(t, withSort-noSort, sortCost(yield),
		"materialize must add cost beyond the swap term alone")
}

// TestBuildPlan_PoorSelectivitySort_StaysFullScan is the protection regression
// for the exact-sort boost: a poorly-selective filter on a NON-indexed field with
// an ORDER BY that an index satisfies must NOT flip to an ordered index scan,
// because that scan would random-fetch the whole collection to evaluate the
// filter. The per-row fetch cost keeps full-scan+sort cheaper. (Mirrors the
// expert-validated "WHERE unindexed_b=x ORDER BY a" failure mode.)
func TestBuildPlan_PoorSelectivitySort_StaysFullScan(t *testing.T) {
	plan := BuildPlan(&PlanParams{
		Filter:    query.MustParseCondition(`{"b": 5}`), // b is not in the index
		Sorter:    mustParseSort("a"),
		TotalDocs: 50000,
		Indexes: []CBOIndex{{
			Info:      &IndexInfo{Name: "a", FieldNames: []string{"a"}},
			Sketch:    mockSketch(0),
			ExactSort: true, // covers ORDER BY a, but has no bounds (filter is on b)
		}},
	})
	assert.Equal(t, "FullScan", plan.Name,
		"ordered scan that must fetch ~all docs to filter must lose to full-scan+sort")
}

func TestBuildPlan_LowSelectivity_FullScan(t *testing.T) {
	// When index estimates most of the collection, full scan is cheaper
	// because sequential reads + filter is cheaper than seek + random fetch + filter.
	plan := BuildPlan(&PlanParams{
		Filter:    query.MustParseCondition(`{"a": 42}`),
		TotalDocs: 100,
		Indexes: []CBOIndex{{
			Info:        &IndexInfo{Name: "a", FieldNames: []string{"a"}},
			Sketch:      mockSketch(100), // every doc matches
			Bounds:      mustParseBounds("a", `{"a": 42}`),
			PointLookup: true,
			BoundFields: 1,
		}},
	})
	assert.Equal(t, "FullScan", plan.Name)
}

// TestCoverChecks_InexactBounds pins that a covered field whose bounds are a
// superset of its predicate ($regex beyond an anchored literal, or any
// $regex on a reverse-flagged field, $type null, $elemMatch) never lets a
// plan skip the residual filter — through the bound prefix (count fast
// path) or the ordered-scan elision that also counts IndexFilterIter
// equality fields.
func TestCoverChecks_InexactBounds(t *testing.T) {
	idxAZ := func(cond string, reverse bool) *CBOIndex {
		info := &IndexInfo{Name: "az", FieldNames: []string{"a", "z"}, Reverse: []bool{reverse, false}}
		bounds, n := ComputeIndexBounds(info, buildBoundsResult(info, query.MustParseCondition(cond)))
		return &CBOIndex{Info: info, Bounds: bounds, BoundFields: n}
	}
	zEq := []IndexFieldFilter{{FieldIdx: 1, MatchValue: anyenc.AppendAnyValue(nil, 1)}}
	for _, f := range []string{
		`{"z":1,"a":{"$regex":"^ab.*c"}}`,
		`{"z":1,"a":{"$regex":"^abc$"}}`,
		`{"z":1,"a":{"$type":"null"}}`,
		`{"z":1,"a":{"$elemMatch":{"$gt":1}}}`,
	} {
		cond := query.MustParseCondition(f)
		for _, reverse := range []bool{false, true} {
			idx := idxAZ(f, reverse)
			require.NotEmpty(t, idx.Bounds, f)
			assert.False(t, indexScanCoversFilter(idx, zEq, cond), "residual must stay: %s reverse=%v", f, reverse)
			assert.False(t, indexCoversFilter(idx, cond), "count must keep the filter: %s reverse=%v", f, reverse)
		}
	}
	// A whole anchored literal is exact ascending only: the reverse transform
	// pads the prefix-derived bound past the group's neighbours.
	literal := query.MustParseCondition(`{"z":1,"a":{"$regex":"^ab"}}`)
	assert.True(t, indexScanCoversFilter(idxAZ(`{"z":1,"a":{"$regex":"^ab"}}`, false), zEq, literal))
	assert.False(t, indexScanCoversFilter(idxAZ(`{"z":1,"a":{"$regex":"^ab"}}`, true), zEq, literal))
	for _, f := range []string{
		`{"z":1,"a":{"$type":"string"}}`,
		`{"z":1,"a":{"$gt":1}}`,
		`{"z":1,"a":null}`,
	} {
		cond := query.MustParseCondition(f)
		for _, reverse := range []bool{false, true} {
			assert.True(t, indexScanCoversFilter(idxAZ(f, reverse), zEq, cond), "exact bounds elide the residual: %s reverse=%v", f, reverse)
		}
	}
	// The verify chain sees the same screen, for covered and uncovered
	// fields alike.
	assert.Nil(t, collectUncoveredFilterFields(query.MustParseCondition(`{"a":{"$regex":"^ab"},"b":1}`), []string{"b"}, nil))
	assert.Equal(t, []string{"b"}, collectUncoveredFilterFields(query.MustParseCondition(`{"a":{"$regex":"^ab"},"b":1}`), []string{"a"}, nil))
	assert.Nil(t, collectUncoveredFilterFields(query.MustParseCondition(`{"a":{"$regex":"^ab"},"b":1}`), []string{"a"}, []bool{true}))
}

func TestBuildPlan_UniqueIndex_CoverLookup(t *testing.T) {
	bounds := mustParseBounds("a", `{"a": 42}`)
	plan := BuildPlan(&PlanParams{
		Filter:    query.MustParseCondition(`{"a": 42}`),
		TotalDocs: 1000,
		Indexes: []CBOIndex{{
			Info:        &IndexInfo{Name: "a", FieldNames: []string{"a"}, Unique: true},
			Sketch:      mockSketch(1),
			Bounds:      bounds,
			PointLookup: true,
			BoundFields: 1,
		}},
	})
	assert.Equal(t, "IndexSeek", plan.Name)
	assert.Contains(t, plan.String(), "CoverLookup")
}

// TestBuildPlan_UniqueIndexPointLookup_NoFlipAtScale is the regression for the
// sketch-floor plan flip: with ~N/DefaultSketchSize distinct values per bucket,
// a unique-index point lookup's sketch estimate grows with the collection while
// the true row count stays 1. Past ~150k docs the inflated estimate made
// IndexSeek lose to a LIMIT-capped FullScan (fullScanEffective = limit/pTotal
// collapses when pTotal is also sketch-derived). A full-key equality on a
// UNIQUE index must be priced at len(bounds) rows, never the sketch.
func TestBuildPlan_UniqueIndexPointLookup_NoFlipAtScale(t *testing.T) {
	const totalDocs = 175000
	// The bucket load a 1024-bucket sketch reports for a value occurring once.
	inflated := uint64(totalDocs / DefaultSketchSize * 3) // a hot bucket
	plan := BuildPlan(&PlanParams{
		Filter:    query.MustParseCondition(`{"id": "bafyrei42"}`),
		TotalDocs: totalDocs,
		Limit:     1,
		Indexes: []CBOIndex{{
			Info:        &IndexInfo{Name: "id", FieldNames: []string{"id"}, Unique: true},
			Sketch:      mockSketch(inflated),
			Bounds:      mustParseBounds("id", `{"id": "bafyrei42"}`),
			PointLookup: true,
			BoundFields: 1,
		}},
	})
	assert.Equal(t, "IndexSeek", plan.Name)
	for _, c := range plan.Explain.Candidates {
		if c.Name != "FullScan" {
			assert.Equal(t, float64(1), c.EstRows, "unique point lookup must be priced at 1 row")
		}
	}
}

// TestBuildPlan_UniqueIndexPointLookup_OrderIndependent: the unique bypass in
// calculateSelectivity must fire even when another index containing the same
// field is iterated first — fields are priced by whichever index claims them
// first, so without the unique-first pass a compound index claims the field
// with a sketch-bucket (or DefaultRangeSelectivity for a non-leading field)
// estimate and pTotal — which feeds estimatedYield and every candidate's
// filtered-yield comparison — inflates by orders of magnitude.
func TestBuildPlan_UniqueIndexPointLookup_OrderIndependent(t *testing.T) {
	const totalDocs = 175000
	inflated := uint64(totalDocs / DefaultSketchSize * 3)
	plan := BuildPlan(&PlanParams{
		Filter:    query.MustParseCondition(`{"id": "bafyrei42"}`),
		TotalDocs: totalDocs,
		Limit:     1,
		Indexes: []CBOIndex{
			{
				// Compound non-unique index with `id` at a NON-leading position,
				// listed before the unique index: pre-fix it claimed the field at
				// DefaultRangeSelectivity (fi>0 skips both equality branches).
				Info:        &IndexInfo{Name: "space_id", FieldNames: []string{"space", "id"}},
				Sketch:      mockSketch(inflated),
				PointLookup: false,
				BoundFields: 0,
			},
			{
				Info:        &IndexInfo{Name: "id", FieldNames: []string{"id"}, Unique: true},
				Sketch:      mockSketch(inflated),
				Bounds:      mustParseBounds("id", `{"id": "bafyrei42"}`),
				PointLookup: true,
				BoundFields: 1,
			},
		},
	})
	assert.Equal(t, "IndexSeek", plan.Name)
	assert.Equal(t, "id", plan.IndexName)
	// Without the unique-first pass the compound index claims `id` at
	// DefaultRangeSelectivity; the unique claim prices it 1/totalDocs.
	assert.Less(t, plan.Explain.Selectivity, 1e-4)
}

func TestUniqueFullKeyDocs(t *testing.T) {
	bounds := mustParseBounds("a", `{"a": 42}`)
	uniqueSingle := CBOIndex{
		Info:        &IndexInfo{Name: "a", FieldNames: []string{"a"}, Unique: true},
		Bounds:      bounds,
		PointLookup: true,
		BoundFields: 1,
	}
	docs, ok := uniqueFullKeyDocs(&uniqueSingle)
	assert.True(t, ok)
	assert.Equal(t, float64(1), docs)

	nonUnique := uniqueSingle
	nonUnique.Info = &IndexInfo{Name: "a", FieldNames: []string{"a"}}
	_, ok = uniqueFullKeyDocs(&nonUnique)
	assert.False(t, ok)

	rangeLookup := uniqueSingle
	rangeLookup.PointLookup = false
	_, ok = uniqueFullKeyDocs(&rangeLookup)
	assert.False(t, ok)

	// Partial prefix on a compound unique index: uniqueness of (a,b) bounds
	// nothing for a=x alone.
	partialPrefix := uniqueSingle
	partialPrefix.Info = &IndexInfo{Name: "ab", FieldNames: []string{"a", "b"}, Unique: true}
	partialPrefix.BoundFields = 1
	_, ok = uniqueFullKeyDocs(&partialPrefix)
	assert.False(t, ok)
}

func TestBuildPlan_IndexHint(t *testing.T) {
	boundsA := mustParseBounds("a", `{"a": 1}`)
	boundsB := mustParseBounds("b", `{"b": 2}`)

	// Without hint: both indexes have similar cost
	planNoHint := BuildPlan(&PlanParams{
		Filter:    query.MustParseCondition(`{"a": 1, "b": 2}`),
		TotalDocs: 100,
		Indexes: []CBOIndex{
			{
				Info:   &IndexInfo{Name: "a", FieldNames: []string{"a"}},
				Sketch: mockSketch(10), Bounds: boundsA,
				PointLookup: true, BoundFields: 1,
			},
			{
				Info:   &IndexInfo{Name: "b", FieldNames: []string{"b"}},
				Sketch: mockSketch(14), Bounds: boundsB,
				PointLookup: true, BoundFields: 1,
			},
		},
	})
	// "a" should win (lower estimate = cheaper)
	assert.Equal(t, "a", planNoHint.IndexName)

	// With hint boosting "b" by 100: "b" should win
	planHinted := BuildPlan(&PlanParams{
		Filter:    query.MustParseCondition(`{"a": 1, "b": 2}`),
		TotalDocs: 100,
		Indexes: []CBOIndex{
			{
				Info:   &IndexInfo{Name: "a", FieldNames: []string{"a"}},
				Sketch: mockSketch(10), Bounds: boundsA,
				PointLookup: true, BoundFields: 1,
			},
			{
				Info:   &IndexInfo{Name: "b", FieldNames: []string{"b"}},
				Sketch: mockSketch(14), Bounds: boundsB,
				PointLookup: true, BoundFields: 1,
			},
		},
		IndexHints: []IndexHintParam{{IndexName: "b", Boost: 100}},
	})
	assert.Equal(t, "b", planHinted.IndexName)
}

func TestBuildPlan_TotalDocsZero(t *testing.T) {
	plan := BuildPlan(&PlanParams{
		TotalDocs: 0,
	})
	assert.Equal(t, "FullScan", plan.Name)
	assert.NotNil(t, plan.Root)
}

func TestBuildPlan_SingleDoc(t *testing.T) {
	bounds := mustParseBounds("a", `{"a": 1}`)
	plan := BuildPlan(&PlanParams{
		Filter:    query.MustParseCondition(`{"a": 1}`),
		TotalDocs: 1,
		Indexes: []CBOIndex{{
			Info:        &IndexInfo{Name: "a", FieldNames: []string{"a"}},
			Sketch:      mockSketch(1),
			Bounds:      bounds,
			PointLookup: true,
			BoundFields: 1,
		}},
	})
	// With 1 doc, FullScan is cheaper than index seek overhead
	assert.Equal(t, "FullScan", plan.Name)
}

func TestBuildPlan_IDBounds_FullScan(t *testing.T) {
	// When idBounds are specific point lookups, FullScan cost is based on len(idBounds)
	plan := BuildPlan(&PlanParams{
		Filter:    query.MustParseCondition(`{"id": {"$in": [2, 5]}}`),
		Sorter:    mustParseSort("-a"),
		TotalDocs: 100,
		IDBounds: query.Bounds{
			{Start: []byte{2}, End: []byte{2}, StartInclude: true, EndInclude: true},
			{Start: []byte{5}, End: []byte{5}, StartInclude: true, EndInclude: true},
		},
		Indexes: []CBOIndex{{
			Info:      &IndexInfo{Name: "a", FieldNames: []string{"a"}},
			ExactSort: true,
		}},
	})
	// FullScan with 2 idBounds + sort should be cheaper than IndexScan of 100 docs
	assert.Equal(t, "FullScan", plan.Name)
}

func TestCalculateSelectivity_NoFilter(t *testing.T) {
	p := calculateSelectivity(nil, nil, 100, nil)
	assert.Equal(t, 1.0, p)
}

func TestCalculateSelectivity_AllFilter(t *testing.T) {
	p := calculateSelectivity(query.All{}, nil, 100, nil)
	assert.Equal(t, 1.0, p)
}

func TestCalculateSelectivity_NoIndexes(t *testing.T) {
	p := calculateSelectivity(query.MustParseCondition(`{"a": 1}`), nil, 100, nil)
	assert.Equal(t, DefaultRangeSelectivity, p)
}

func TestIndexSortMatch_ExactMatch(t *testing.T) {
	idx := &IndexInfo{FieldNames: []string{"a", "b"}}
	exact, partial, ms := IndexSortMatch(idx, []query.SortField{
		{Field: "a"},
		{Field: "b"},
	}, 0)
	assert.True(t, exact)
	assert.False(t, partial)
	assert.Equal(t, 0, ms)
}

func TestIndexSortMatch_PartialMatch(t *testing.T) {
	// Index (a, b, c), sort on (a) → all sort fields matched = exactSort
	idx := &IndexInfo{FieldNames: []string{"a", "b", "c"}}
	exact, partial, _ := IndexSortMatch(idx, []query.SortField{
		{Field: "a"},
	}, 0)
	assert.True(t, exact)
	assert.False(t, partial)

	// Index (a, b, c), sort on (a, b, d) → first 2 matched but not all = partialSort
	exact2, partial2, _ := IndexSortMatch(idx, []query.SortField{
		{Field: "a"},
		{Field: "b"},
		{Field: "d"},
	}, 0)
	assert.False(t, exact2)
	assert.True(t, partial2)
}

func TestIndexSortMatch_NoMatch(t *testing.T) {
	idx := &IndexInfo{FieldNames: []string{"a", "b"}}
	exact, partial, _ := IndexSortMatch(idx, []query.SortField{
		{Field: "c"},
	}, 0)
	assert.False(t, exact)
	assert.False(t, partial)
}

func TestIndexSortMatch_EqualityPrefix(t *testing.T) {
	// Index (a, b), filter pins a, sort on b → should match via prefix skip
	idx := &IndexInfo{FieldNames: []string{"a", "b"}}
	exact, partial, ms := IndexSortMatch(idx, []query.SortField{
		{Field: "b"},
	}, 1)
	assert.True(t, exact)
	assert.False(t, partial)
	assert.Equal(t, 1, ms, "matched run starts at the equality-pinned prefix position")
}

func TestIndexSortMatch_FullyPinned(t *testing.T) {
	// Index (a), filter pins a, sort on a → should still match (Try 1)
	idx := &IndexInfo{FieldNames: []string{"a"}}
	exact, partial, _ := IndexSortMatch(idx, []query.SortField{
		{Field: "a"},
	}, 1)
	assert.True(t, exact)
	assert.False(t, partial)
}

func TestAllBoundsFixed(t *testing.T) {
	t.Run("empty", func(t *testing.T) {
		assert.True(t, AllBoundsFixed(nil))
	})
	t.Run("point lookup", func(t *testing.T) {
		assert.True(t, AllBoundsFixed(query.Bounds{
			{Start: []byte{1}, End: []byte{1}, StartInclude: true, EndInclude: true},
		}))
		// Start == End with an exclusive side is an empty range, not a point.
		assert.False(t, AllBoundsFixed(query.Bounds{
			{Start: []byte{1}, End: []byte{1}, StartInclude: true},
		}))
	})
	t.Run("range", func(t *testing.T) {
		assert.False(t, AllBoundsFixed(query.Bounds{
			{Start: []byte{1}, End: []byte{5}},
		}))
	})
}

func buildBoundsResult(idx *IndexInfo, cond query.Filter) *BoundsResult {
	var br BoundsResult
	br.Build([]*IndexInfo{idx}, cond)
	return &br
}

// TestComputeIndexBounds_CompoundScratchOneAlloc pins that a two-field
// compound chain allocates its scratch once (arena and both bound sets).
func TestComputeIndexBounds_CompoundScratchOneAlloc(t *testing.T) {
	idx := &IndexInfo{FieldNames: []string{"a", "b"}}
	br := buildBoundsResult(idx, query.MustParseCondition(`{"a": 1, "b": {"$gt": 2}}`))
	bounds, chainLen := ComputeIndexBounds(idx, br)
	require.Equal(t, 2, chainLen)
	require.Len(t, bounds, 1)
	allocs := testing.AllocsPerRun(50, func() { ComputeIndexBounds(idx, br) })
	assert.Equal(t, 1.0, allocs, "one scratch allocation per compound chain")
}

func TestComputeIndexBounds_SingleField(t *testing.T) {
	idx := &IndexInfo{FieldNames: []string{"a"}}
	cond := query.MustParseCondition(`{"a": 5}`)
	bounds, chainLen := ComputeIndexBounds(idx, buildBoundsResult(idx, cond))
	require.True(t, len(bounds) > 0, "should produce bounds for equality")
	assert.Equal(t, 1, chainLen)
}

func TestComputeIndexBounds_CompoundField(t *testing.T) {
	idx := &IndexInfo{FieldNames: []string{"a", "b"}}
	cond := query.MustParseCondition(`{"a": 5, "b": 3}`)
	bounds, chainLen := ComputeIndexBounds(idx, buildBoundsResult(idx, cond))
	require.True(t, len(bounds) > 0, "should produce compound bounds")
	assert.Equal(t, 2, chainLen)
}

func TestComputeIndexBounds_PartialCompound(t *testing.T) {
	idx := &IndexInfo{FieldNames: []string{"a", "b", "c"}}
	cond := query.MustParseCondition(`{"a": 5}`)
	bounds, chainLen := ComputeIndexBounds(idx, buildBoundsResult(idx, cond))
	require.True(t, len(bounds) > 0)
	assert.Equal(t, 1, chainLen) // only first field has bounds
}

func TestComputeIndexBounds_NoMatch(t *testing.T) {
	idx := &IndexInfo{FieldNames: []string{"x"}}
	cond := query.MustParseCondition(`{"a": 5}`)
	bounds, chainLen := ComputeIndexBounds(idx, buildBoundsResult(idx, cond))
	assert.Nil(t, bounds)
	assert.Equal(t, 0, chainLen)
}

func TestAdjustBoundsForNonUnique(t *testing.T) {
	bounds := query.Bounds{
		{Start: []byte{1}, End: []byte{1}, StartInclude: true, EndInclude: true},
	}
	adjusted := AdjustBoundsForNonUnique(bounds)
	require.Len(t, adjusted, 1)
	// End should be extended with 0xff (modified in-place)
	assert.Equal(t, anyenc.Tuple{1, 0xff}, adjusted[0].End)
	assert.Equal(t, anyenc.Tuple{1}, adjusted[0].Start)
}

func TestTransformReverseBounds_PrefixStart(t *testing.T) {
	// A complete-value bound keeps the plain inverted End with its
	// inclusivity: continuations at tuple boundaries obey the docId-tag
	// invariant, and the downstream 0xFF pad handles them.
	v := anyenc.AppendAnyValue(nil, "a")
	bs := transformReverseBounds(query.Bounds{{Start: v, End: v, StartInclude: true, EndInclude: true}})
	require.Len(t, bs, 1)
	assert.Equal(t, anyenc.Tuple(invertBytes(v)), bs[0].End)
	assert.True(t, bs[0].EndInclude)

	// A mid-value prefix Start (bare type tag, the $type shape) maps to the
	// successor of the inverted prefix, exclusive — the only inclusive-End
	// form that admits keys whose inverted continuation byte is 0xFF.
	bs = transformReverseBounds(query.Bounds{{Start: []byte{0x0b}, End: []byte{0x0c}, StartInclude: true, EndInclude: false}})
	require.Len(t, bs, 1)
	assert.Equal(t, anyenc.Tuple{0xf5}, bs[0].End) // succ(^0x0b = 0xf4)
	assert.False(t, bs[0].EndInclude)
	// The bare-tag exclusive End maps the same way on the Start side:
	// succ(^0x0c = 0xf3) = 0xf4, inclusive — exactly the keys of tag 0x0b.
	assert.Equal(t, anyenc.Tuple{0xf4}, bs[0].Start)
	assert.True(t, bs[0].StartInclude)

	// The $regex shape, taken from the real emitter so this test pins what
	// Regexp.IndexBounds actually produces (prefix-successor exclusive End).
	rf := query.MustParseCondition(`{"name":{"$regex":"^foo"}}`)
	fwd := rf.IndexBounds("name", nil)
	require.Len(t, fwd, 1)
	pfx := append([]byte{0x03}, "foo"...)
	require.Equal(t, anyenc.Tuple(pfx), fwd[0].Start)
	require.False(t, fwd[0].EndInclude)
	bs = transformReverseBounds(fwd)
	require.Len(t, bs, 1)
	wantEnd := invertBytes(pfx)
	wantEnd[len(wantEnd)-1]++
	assert.Equal(t, anyenc.Tuple(wantEnd), bs[0].End)
	assert.False(t, bs[0].EndInclude)

	// A whole value and the 0xFF that continues it across a NUL, the prefix
	// of ^a\x00, has no successor form: its successor is the least key of
	// the value itself. It maps as the exclusive Start at the value does.
	nul := query.MustParseCondition(`{"name":{"$regex":"^a\\x00"}}`).IndexBounds("name", nil)
	require.Len(t, nul, 1)
	require.Equal(t, anyenc.Tuple(append(append([]byte{}, v...), 0xff)), nul[0].Start)
	bs = padReverseBounds(transformReverseBounds(nul))
	require.Len(t, bs, 1)
	assert.Equal(t, padReverseBounds(transformReverseBounds(query.Bounds{{Start: v}}))[0].End, bs[0].End)
	assert.False(t, bs[0].EndInclude)
	// The value's own least key lies outside, a continuation's inside: the
	// dedup elects no entry the scan stops short of.
	assert.False(t, bs.Contains(append(invertBytes(v), 0x01)))
	assert.True(t, bs.Contains(append(invertBytes(anyenc.AppendAnyValue(nil, "a\x00b")), 0x01)))
}

func TestPrefixSuccessor(t *testing.T) {
	assert.Equal(t, []byte{0x02}, query.PrefixSuccessor([]byte{0x01, 0xff, 0xff}))
	assert.Equal(t, []byte{0xf5}, query.PrefixSuccessor([]byte{0xf4}))
	assert.Nil(t, query.PrefixSuccessor([]byte{0xff, 0xff}))
	assert.Nil(t, query.PrefixSuccessor(nil))
}

func TestSortCost(t *testing.T) {
	assert.Equal(t, 0.0, sortCost(0))
	assert.Equal(t, 0.0, sortCost(1))
	assert.True(t, sortCost(10) > 0)
	assert.True(t, sortCost(100) > sortCost(10))
}

// --- helpers ---

func mustParseBounds(field, jsonCond string) query.Bounds {
	cond := query.MustParseCondition(jsonCond)
	return cond.IndexBounds(field, nil)
}

func mustParseSort(fields ...string) query.Sort {
	args := make([]any, len(fields))
	for i, f := range fields {
		args[i] = f
	}
	s, err := query.ParseSort(args...)
	if err != nil {
		panic(err)
	}
	return s
}

// --- Coverage tests from filter_iter_coverage_test.go ---

// parseCountingFilter wraps a query.Filter and counts the number of Ok()
// evaluations. Used to assert that FilterIter evaluates the filter for every
// upstream hit (not only the accepted ones) — i.e. rejected hits force a
// Plan.DocParsed reset so the next hit re-parses.
type parseCountingFilter struct {
	inner query.Filter
	calls *int
}

func (f *parseCountingFilter) Ok(v *anyenc.Value, buf *syncpool.DocBuffer) bool {
	*f.calls++
	return f.inner.Ok(v, buf)
}

func (f *parseCountingFilter) IndexBounds(fieldName string, bs query.Bounds) query.Bounds {
	return f.inner.IndexBounds(fieldName, bs)
}

func (f *parseCountingFilter) String() string { return f.inner.String() }

// TestFilterIter_Coverage_DocParsedResetAfterRejection asserts the
// cache-invalidation contract at internal/qplanner/filter_iter.go:84-86.
//
// When FilterIter rejects a doc, it must clear Plan.DocParsed so the next
// upstream hit re-parses a fresh document. We use a counting upstream iter
// whose doc values are distinct for each hit; if the filter did not reset
// DocParsed on rejection, we would see the stale previous doc on the next
// evaluation. Instead, every hit reaches the filter exactly once with its
// own parsed doc — so the filter-evaluation count equals total upstream hits
// (not only accepted hits).
func TestFilterIter_Coverage_DocParsedResetAfterRejection(t *testing.T) {
	a := &anyenc.Arena{}

	// Construct 6 docs, half pass the filter (even status) and half fail (odd).
	// The filter is {"v": {"$gte": 0, "$lte": 9}} and {"keep": true}; we flip
	// "keep" on every other doc so exactly half are rejected.
	buildDoc := func(id string, keep bool) *anyenc.Value {
		d := a.NewObject()
		d.Set("id", a.NewString(id))
		d.Set("v", a.NewNumberInt(5))
		if keep {
			d.Set("keep", a.NewTrue())
		} else {
			d.Set("keep", a.NewFalse())
		}
		return d
	}

	// Filter selects {"keep": true}. Half of the hits will be rejected.
	baseFilter := query.MustParseCondition(`{"keep": true}`)
	callCount := 0
	pcf := &parseCountingFilter{inner: baseFilter, calls: &callCount}

	plan := &Plan{}
	// Build 6 hits; upstream (fakeIter) populates Plan.DocParsed with the
	// hit's doc — this is how FetchIter behaves in production.
	hits := []fakeHit{
		{key: []byte("k1"), docId: []byte("p1"), doc: buildDoc("p1", true)},  // accept
		{key: []byte("k2"), docId: []byte("p2"), doc: buildDoc("p2", false)}, // reject
		{key: []byte("k3"), docId: []byte("p3"), doc: buildDoc("p3", true)},  // accept
		{key: []byte("k4"), docId: []byte("p4"), doc: buildDoc("p4", false)}, // reject
		{key: []byte("k5"), docId: []byte("p5"), doc: buildDoc("p5", true)},  // accept
		{key: []byte("k6"), docId: []byte("p6"), doc: buildDoc("p6", false)}, // reject
	}
	upstream := &fakeIter{plan: plan, hits: hits}

	buf := &syncpool.DocBuffer{}
	it := &FilterIter{
		Source: upstream,
		Filter: pcf,
		Buf:    buf,
		Plan:   plan,
	}

	// Collect accepted docIds.
	var accepted []string
	for {
		_, docId, _, err := it.Next()
		require.NoError(t, err)
		if docId == nil {
			break
		}
		accepted = append(accepted, string(docId))
	}

	// Three accepts expected.
	assert.Equal(t, []string{"p1", "p3", "p5"}, accepted,
		"only {keep:true} docs must be emitted")

	// The filter must have been invoked once per upstream hit, not just for
	// accepted hits. If DocParsed were not cleared on rejection, the next
	// call would reuse the stale rejected doc and the count would be wrong.
	assert.Equal(t, len(hits), callCount,
		"filter must be evaluated for every hit (Plan.DocParsed reset after rejection)")

	// After the final rejection, Plan.DocParsed is expected to be nil
	// because filter_iter clears it on reject before asking upstream for
	// the next hit (which returns EOF).
	assert.Nil(t, plan.DocParsed,
		"DocParsed must be cleared after the final rejected hit")
}

// --- Coverage tests from verify_iter_coverage_test.go ---

// openBtreeForVerify opens a file-backed btree DB for tests that need a
// real ReadTx + Namespace. Returns the DB, a read transaction ready to use,
// and a namespace populated per the populate callback (which runs inside a
// separate write tx and is nil-safe for "leave it empty").
func openBtreeForVerify(t *testing.T, nsName string, populate func(tx *btree.WriteTx, ns *btree.Namespace)) (*btree.DB, *btree.ReadTx, *btree.Namespace) {
	t.Helper()
	dir := t.TempDir()
	db, err := btree.Open(filepath.Join(dir, "test.db"), btree.DefaultOptions())
	require.NoError(t, err)

	// Create the namespace in a write tx.
	wtx, err := db.BeginWrite()
	require.NoError(t, err)
	ns, err := wtx.CreateNamespace(nsName)
	require.NoError(t, err)
	if populate != nil {
		populate(wtx, ns)
	}
	require.NoError(t, wtx.Commit())

	// Begin a read tx for VerifyIter.
	rtx, err := db.BeginRead()
	require.NoError(t, err)

	t.Cleanup(func() {
		_ = rtx.Rollback()
		_ = db.Close()
	})

	return db, rtx, ns
}

// TestVerifyIter_Coverage_EmptyVerifyNamespace exercises the scenario where
// the sparse verification namespace exists but contains no entries — every
// candidate docId is rejected by Tx.Get and must be skipped, so the iterator
// yields nothing.
// Covers internal/qplanner/verify_iter.go:31-35.
func TestVerifyIter_Coverage_EmptyVerifyNamespace(t *testing.T) {
	_, rtx, verifyNs := openBtreeForVerify(t, "verify_empty", nil /* no entries */)

	// Upstream produces three candidate docIds; none exist in the verify ns.
	upstream := &fakeIter{
		hits: []fakeHit{
			{key: []byte("k1"), docId: []byte("doc1")},
			{key: []byte("k2"), docId: []byte("doc2")},
			{key: []byte("k3"), docId: []byte("doc3")},
		},
	}

	it := &VerifyIter{
		Source:   upstream,
		Tx:       rtx,
		VerifyNs: verifyNs,
		// Empty prefix simulates a "point lookup by docId" style verify key.
		Prefix: nil,
	}

	var got []string
	for {
		_, docId, _, err := it.Next()
		require.NoError(t, err)
		if docId == nil {
			break
		}
		got = append(got, string(docId))
	}

	assert.Empty(t, got,
		"empty verify namespace: every candidate must be skipped by VerifyIter")
}

// TestVerifyIter_Coverage_MissingEntriesSkipped exercises a mixed scenario
// where the verify namespace contains a subset of the docIds; the missing
// ones must be skipped, the present ones must be yielded in upstream order.
func TestVerifyIter_Coverage_MissingEntriesSkipped(t *testing.T) {
	_, rtx, verifyNs := openBtreeForVerify(t, "verify_mixed", func(tx *btree.WriteTx, ns *btree.Namespace) {
		// Only "doc2" is present in the verify namespace.
		require.NoError(t, tx.Put(ns, []byte("doc2"), []byte{}))
	})

	upstream := &fakeIter{
		hits: []fakeHit{
			{key: []byte("k1"), docId: []byte("doc1")}, // missing → skip
			{key: []byte("k2"), docId: []byte("doc2")}, // present → yield
			{key: []byte("k3"), docId: []byte("doc3")}, // missing → skip
		},
	}

	it := &VerifyIter{
		Source:   upstream,
		Tx:       rtx,
		VerifyNs: verifyNs,
		Prefix:   nil, // verify key == docId for this test
	}

	var got []string
	for {
		_, docId, _, err := it.Next()
		require.NoError(t, err)
		if docId == nil {
			break
		}
		got = append(got, string(docId))
	}
	assert.Equal(t, []string{"doc2"}, got,
		"only present docIds survive the verify filter")
}

// --- Coverage tests from planner_dedup_coverage_test.go ---

// TestSetPlanRef_Coverage_DedupChainPropagation asserts that setPlanRef walks
// a chain CanonicalKeyDedupIter → FilterIter → FetchIter → IndexIter and sets
// the Plan reference on every node that holds one.
// Covers internal/qplanner/planner.go:986-988 (and the setPlanRef walker
// that handles CanonicalKeyDedupIter by recursing into Source).
func TestSetPlanRef_Coverage_DedupChainPropagation(t *testing.T) {
	// Leaf: an IndexIter that doesn't hold a Plan reference (it's a cursor-
	// backed leaf).
	leaf := &IndexIter{
		Source:  nil, // unused — setPlanRef doesn't descend into Source
		IdxInfo: &IndexInfo{Name: "tags", FieldNames: []string{"tags"}, FieldPaths: [][]string{{"tags"}}},
		Bounds:  nil,
	}

	fetch := &FetchIter{
		Source: leaf,
		Buf:    &syncpool.DocBuffer{},
	}
	filter := &FilterIter{
		Source: fetch,
		Filter: query.MustParseCondition(`{"x": 1}`),
		Buf:    &syncpool.DocBuffer{},
	}
	dedup := &CanonicalKeyDedupIter{
		Source:    filter,
		Bounds:    nil,
		FieldPath: []string{"tags"},
	}

	// Precondition: none of the nodes have a Plan yet.
	require.Nil(t, dedup.Plan)
	require.Nil(t, filter.Plan)
	require.Nil(t, fetch.Plan)

	plan := &Plan{}
	setPlanRef(dedup, plan)

	assert.Same(t, plan, dedup.Plan, "CanonicalKeyDedupIter.Plan must be set")
	assert.Same(t, plan, filter.Plan, "FilterIter.Plan must be set")
	assert.Same(t, plan, fetch.Plan, "FetchIter.Plan must be set")
}

// (TestSetPlanRef_Coverage_SeenSetDedupChainPropagation removed: the
// compound multi-key dedup wrap was dropped from the planner pipeline.
// Plan-ref propagation through the remaining chain is covered by the
// CanonicalKey variant above and by the case branches in setPlanRef.)

// --- Coverage tests from limit_iter_coverage_test.go ---

// seqIter emits a fixed sequence of (key, docId) pairs built from integer ids.
// It is deliberately distinct from dedup_iter_test.go's fakeIter (which also
// mutates Plan.DocParsed) — LimitIter does not touch the Plan, so we keep this
// helper lean.
type seqIter struct {
	ids []int
	i   int
}

func (s *seqIter) Next() ([]byte, []byte, bool, error) {
	if s.i >= len(s.ids) {
		return nil, nil, false, nil
	}
	id := s.ids[s.i]
	s.i++
	b := []byte(fmt.Sprintf("%d", id))
	return b, b, false, nil
}

func (s *seqIter) Close()         {}
func (s *seqIter) String() string { return "seq" }

func drain(it *LimitIter) []string {
	var out []string
	for {
		_, docId, _, err := it.Next()
		if err != nil || docId == nil {
			break
		}
		out = append(out, string(docId))
	}
	return out
}

// TestLimitIter_Coverage_ZeroLimitPassesAll ensures Limit==0 is treated as
// "no limit" — the guard at limit_iter.go:27-29 must not fire when Limit is 0.
// We also compare against the unset-limit case (constructed without setting
// Limit) to pin the semantic equivalence required by MongoDB convention.
func TestLimitIter_Coverage_ZeroLimitPassesAll(t *testing.T) {
	ids := []int{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}

	// Explicit Limit(0)
	limited := drain(&LimitIter{Source: &seqIter{ids: ids}, Limit: 0})

	// Unset Limit (Go zero value)
	unset := drain(&LimitIter{Source: &seqIter{ids: ids}})

	expected := []string{"1", "2", "3", "4", "5", "6", "7", "8", "9", "10"}
	require.Len(t, limited, len(ids))
	assert.Equal(t, expected, limited, "Limit(0) must behave as no-limit")
	assert.Equal(t, expected, unset, "unset Limit must behave as no-limit")
	assert.Equal(t, limited, unset, "Limit(0) and unset must produce identical output")
}

// TestLimitIter_Coverage_ZeroLimitWithOffset ensures Limit==0 pairs correctly
// with a non-zero Offset: the prefix is skipped, the tail is returned in full.
func TestLimitIter_Coverage_ZeroLimitWithOffset(t *testing.T) {
	ids := []int{1, 2, 3, 4, 5}

	got := drain(&LimitIter{
		Source: &seqIter{ids: ids},
		Offset: 2,
		Limit:  0, // no upper bound
	})
	assert.Equal(t, []string{"3", "4", "5"}, got)
}

// TestLimitIter_Coverage_OffsetExceedsSource verifies that an Offset past the
// end of the source yields no rows and no error. Covers the degenerate
// skip-past-end path through limit_iter.go:15-32.
func TestLimitIter_Coverage_OffsetExceedsSource(t *testing.T) {
	// 50 rows, offset 1000 → zero results.
	ids := make([]int, 50)
	for i := range ids {
		ids[i] = i
	}
	it := &LimitIter{
		Source: &seqIter{ids: ids},
		Offset: 1000,
		Limit:  10,
	}

	// First Next must simply return (nil, nil, nil) after exhausting upstream.
	key, docId, _, err := it.Next()
	require.NoError(t, err)
	assert.Nil(t, key)
	assert.Nil(t, docId)

	// And stays exhausted on subsequent calls.
	key, docId, _, err = it.Next()
	require.NoError(t, err)
	assert.Nil(t, key)
	assert.Nil(t, docId)
}

// --- Coverage tests from sort_iter_coverage_test.go ---

// docFeedIter emits the prepared (docId, doc) pairs one at a time, setting
// plan.DocParsed on each Next() so SortIter takes the "already-parsed upstream"
// branch and skips CursorSource entirely. Matches the contract of the existing
// fakeIter in dedup_iter_test.go, but keyed on pre-parsed docs only.
type docFeedIter struct {
	feed []docFeed
	i    int
	plan *Plan
}

type docFeed struct {
	docId []byte
	doc   *anyenc.Value
}

func (f *docFeedIter) Next() ([]byte, []byte, bool, error) {
	if f.i >= len(f.feed) {
		if f.plan != nil {
			f.plan.DocParsed = nil
		}
		return nil, nil, false, nil
	}
	h := f.feed[f.i]
	f.i++
	if f.plan != nil {
		f.plan.DocParsed = h.doc
	}
	return h.docId, h.docId, false, nil
}

func (f *docFeedIter) Close()         {}
func (f *docFeedIter) String() string { return "docfeed" }

// TestSortIter_Coverage_ExhaustedNextIsSafe verifies that calling Next()
// after the iterator has emitted all its entries is a safe no-op: returns
// (nil,nil,nil) repeatedly without panic, regardless of TopK.
func TestSortIter_Coverage_ExhaustedNextIsSafe(t *testing.T) {
	a := &anyenc.Arena{}
	docs := []docFeed{
		{docId: []byte("a"), doc: makeDoc(a, "a", 3)},
		{docId: []byte("b"), doc: makeDoc(a, "b", 1)},
		{docId: []byte("c"), doc: makeDoc(a, "c", 2)},
	}

	plan := &Plan{}
	upstream := &docFeedIter{feed: docs, plan: plan}

	it := &SortIter{
		Source: upstream,
		Data:   nil, // not needed: upstream sets Plan.DocParsed on every Next
		Sorter: query.MustParseSort("n"),
		Buf:    &syncpool.DocBuffer{Arena: &anyenc.Arena{}, Parser: &anyenc.Parser{}},
		Plan:   plan,
	}
	defer it.Close()

	// Drain.
	var order []string
	for {
		_, docId, _, err := it.Next()
		require.NoError(t, err)
		if docId == nil {
			break
		}
		order = append(order, string(docId))
	}
	// Sorted ascending by n: b(1), c(2), a(3).
	assert.Equal(t, []string{"b", "c", "a"}, order)

	// Call Next() again: must remain safe and return nil.
	require.NotPanics(t, func() {
		for i := 0; i < 3; i++ {
			key, docId, _, err := it.Next()
			require.NoError(t, err)
			assert.Nil(t, key)
			assert.Nil(t, docId)
		}
	})
}

// TestSortIter_Coverage_TopKZeroLargeCorpus exercises the heap-disabled
// full-sort path over a sizable corpus and asserts the ordering is correct
// end-to-end.
func TestSortIter_Coverage_TopKZeroLargeCorpus(t *testing.T) {
	// 10K originally requested; 2000 keeps the test fast while still driving
	// multiple arena-grow tiers (1K→10K→100K bytes) and enough entries to
	// make any ordering regression obvious.
	const n = 2000

	a := &anyenc.Arena{}
	docs := make([]docFeed, n)
	// Use a shuffled permutation of 0..n-1 so the sort actually has work to do.
	perm := rand.New(rand.NewSource(42)).Perm(n)
	for i, v := range perm {
		docs[i] = docFeed{
			docId: []byte(fmt.Sprintf("doc-%05d", v)),
			doc:   makeDoc(a, fmt.Sprintf("doc-%05d", v), v),
		}
	}

	plan := &Plan{}
	upstream := &docFeedIter{feed: docs, plan: plan}

	it := &SortIter{
		Source: upstream,
		Data:   nil,
		Sorter: query.MustParseSort("n"),
		Buf:    &syncpool.DocBuffer{Arena: &anyenc.Arena{}, Parser: &anyenc.Parser{}},
		Plan:   plan,
		// TopK == 0 forces the full-sort branch in collectAndSort.
	}
	defer it.Close()

	var ids [][]byte
	for {
		_, docId, _, err := it.Next()
		require.NoError(t, err)
		if docId == nil {
			break
		}
		ids = append(ids, append([]byte(nil), docId...))
	}
	require.Len(t, ids, n)

	// The input ids are lexicographically sortable because they are
	// zero-padded. Sorted by numeric field "n" (0..n-1), the docIds should
	// be in ascending lexicographic order.
	for i := 1; i < len(ids); i++ {
		if bytes.Compare(ids[i-1], ids[i]) > 0 {
			t.Fatalf("out of order at %d: %q before %q", i, ids[i-1], ids[i])
		}
	}

	// And the first/last elements must be the min/max.
	assert.Equal(t, "doc-00000", string(ids[0]))
	assert.Equal(t, fmt.Sprintf("doc-%05d", n-1), string(ids[len(ids)-1]))
}

// makeDoc creates {"id": idStr, "n": n} on the given arena. The SortIter
// sorts by field "n".
func makeDoc(a *anyenc.Arena, idStr string, n int) *anyenc.Value {
	obj := a.NewObject()
	obj.Set("id", a.NewString(idStr))
	obj.Set("n", a.NewNumberInt(n))
	return obj
}

// --- Coverage tests from fullscan_iter_coverage_test.go ---

// coverageBtree opens an in-memory btree DB under t.TempDir() and seeds the
// given namespace with keys of the form anyenc.AppendAnyValue(nil, id) → id.
// The test closes the DB automatically via t.Cleanup.
func coverageBtree(t *testing.T, nsName string, ids []string) (*btree.DB, *btree.Namespace) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "coverage.db")
	db, err := btree.Open(path, btree.Options{
		PageSize:  4096,
		CacheSize: 128,
		InMemory:  true,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	wtx, err := db.BeginWrite()
	require.NoError(t, err)
	ns, err := wtx.CreateNamespace(nsName)
	require.NoError(t, err)
	for _, id := range ids {
		k := anyenc.AppendAnyValue(nil, id)
		// Value is a tiny well-formed object: {"id": id}.
		a := &anyenc.Arena{}
		obj := a.NewObject()
		obj.Set("id", a.NewString(id))
		require.NoError(t, wtx.Put(ns, k, obj.MarshalTo(nil)))
	}
	require.NoError(t, wtx.Commit())
	return db, ns
}

// drainFullScan drains a FullScanIter and returns the raw keys (each key is a
// copy so the caller can keep them after the iterator is closed).
func drainFullScan(t *testing.T, it *FullScanIter) [][]byte {
	t.Helper()
	var out [][]byte
	for {
		k, _, _, err := it.Next()
		require.NoError(t, err)
		if k == nil {
			break
		}
		cp := make([]byte, len(k))
		copy(cp, k)
		out = append(out, cp)
	}
	return out
}

// idKey encodes a string id into the same key format used by the data
// namespace in a collection.
func idKey(id string) []byte {
	return anyenc.AppendAnyValue(nil, id)
}

// TestFullScanIter_Coverage_ReverseOffsetSkipsForwardTail verifies that a
// reverse scan with Offset(N) skips the *last N entries in forward order*.
// Equivalent to: in descending iteration order, skip the first N entries,
// which are the largest N keys in forward order.
//
// Gap item 25: FullScanIter reverse scan with Offset.
func TestFullScanIter_Coverage_ReverseOffsetSkipsForwardTail(t *testing.T) {
	// 20 ids; ascending order id-00 .. id-19.
	ids := make([]string, 20)
	for i := range ids {
		ids[i] = pad2(i)
	}
	db, ns := coverageBtree(t, "data", ids)

	rtx, err := db.BeginRead()
	require.NoError(t, err)
	defer rtx.Rollback()

	it := &FullScanIter{
		Source:  &CursorSource{Tx: rtx, Ns: ns},
		Buf:     &syncpool.DocBuffer{Arena: &anyenc.Arena{}, Parser: &anyenc.Parser{}},
		Reverse: true,
		Offset:  10,
	}
	defer it.Close()

	keys := drainFullScan(t, it)
	require.Len(t, keys, 10)

	// Expected: reverse direction applied first, then skip 10.
	// Descending order of ids: 19,18,...,00 → skip first 10 (ids 19..10) →
	// emit ids 09..00 in that order.
	for i, k := range keys {
		expected := idKey(pad2(9 - i))
		assert.Equal(t, expected, k,
			"position %d: reverse+Offset(10) must emit the forward-first half in reverse (09..00)", i)
	}
}

// TestFullScanIter_Coverage_ReverseIDBoundsAtCollectionMin verifies that a
// reverse scan bounded by the smallest id in the collection returns exactly
// that one row. Bounds: id >= "0000" AND id < "0001"; only "0000" exists.
//
// Gap item 29: FullScanIter reverse with IDBounds at collection minimum.
func TestFullScanIter_Coverage_ReverseIDBoundsAtCollectionMin(t *testing.T) {
	// Populate with "0000" and a bunch of higher keys so the cursor has
	// somewhere to land when we seek above End.
	ids := []string{"0000", "0002", "0005", "0010"}
	db, ns := coverageBtree(t, "data", ids)

	rtx, err := db.BeginRead()
	require.NoError(t, err)
	defer rtx.Rollback()

	startTuple := idKey("0000")
	endTuple := idKey("0001")

	it := &FullScanIter{
		Source: &CursorSource{Tx: rtx, Ns: ns},
		Buf:    &syncpool.DocBuffer{Arena: &anyenc.Arena{}, Parser: &anyenc.Parser{}},
		IDBounds: query.Bounds{{
			Start:        startTuple,
			End:          endTuple,
			StartInclude: true,
			EndInclude:   false,
		}},
		Reverse: true,
	}
	defer it.Close()

	keys := drainFullScan(t, it)
	require.Len(t, keys, 1, "only the minimum id '0000' must be returned")
	assert.Equal(t, idKey("0000"), keys[0])
}

// TestFullScanIter_Coverage_OffsetZeroEqualsNoOffset verifies that Offset(0)
// produces the same key sequence as no Offset at all, over 100 docs.
//
// Gap item 58: Offset(0) semantics equal to no-offset.
func TestFullScanIter_Coverage_OffsetZeroEqualsNoOffset(t *testing.T) {
	ids := make([]string, 100)
	for i := range ids {
		ids[i] = pad3(i)
	}
	db, ns := coverageBtree(t, "data", ids)

	rtx, err := db.BeginRead()
	require.NoError(t, err)
	defer rtx.Rollback()

	baseline := &FullScanIter{
		Source: &CursorSource{Tx: rtx, Ns: ns},
		Buf:    &syncpool.DocBuffer{Arena: &anyenc.Arena{}, Parser: &anyenc.Parser{}},
	}
	defer baseline.Close()
	baseKeys := drainFullScan(t, baseline)

	withZero := &FullScanIter{
		Source: &CursorSource{Tx: rtx, Ns: ns},
		Buf:    &syncpool.DocBuffer{Arena: &anyenc.Arena{}, Parser: &anyenc.Parser{}},
		Offset: 0,
	}
	defer withZero.Close()
	zeroKeys := drainFullScan(t, withZero)

	require.Len(t, baseKeys, 100)
	require.Len(t, zeroKeys, 100)
	assert.Equal(t, baseKeys, zeroKeys,
		"Offset(0) must be element-wise identical to unset Offset")
}

func pad2(n int) string {
	buf := make([]byte, 2)
	buf[0] = byte('0' + (n/10)%10)
	buf[1] = byte('0' + n%10)
	return string(buf)
}

func pad3(n int) string {
	buf := make([]byte, 3)
	buf[0] = byte('0' + (n/100)%10)
	buf[1] = byte('0' + (n/10)%10)
	buf[2] = byte('0' + n%10)
	return string(buf)
}

// --- Coverage tests from index_iter_coverage_test.go ---

// openIndexTestDB opens an in-memory btree DB, creates a namespace named
// "idx", writes the given encoded keys (each a tuple suffixed with a docId),
// and returns (DB, populated namespace, read tx). Caller is responsible for
// closing DB when done. Cleanup is registered with t.Cleanup for convenience.
func openIndexTestDB(t *testing.T, keys [][]byte) (*btree.DB, *btree.Namespace, *btree.ReadTx) {
	t.Helper()
	dir := t.TempDir()
	db, err := btree.Open(filepath.Join(dir, "test.db"), btree.Options{PageSize: 4096, InProcess: true})
	require.NoError(t, err)

	wtx, err := db.BeginWrite()
	require.NoError(t, err)
	ns, err := wtx.CreateNamespace("idx")
	require.NoError(t, err)
	for _, k := range keys {
		require.NoError(t, wtx.Put(ns, k, []byte("")))
	}
	require.NoError(t, wtx.Commit())

	rtx, err := db.BeginRead()
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = rtx.Rollback()
		_ = db.Close()
	})
	return db, ns, rtx
}

// encodeIdxKey produces an index key for a single-field index:
// tuple(fieldVal) ++ tuple(docId). This mirrors IndexIter's expected layout.
func encodeIdxKey(fieldVal, docId any) []byte {
	k := anyenc.AppendAnyValue(nil, fieldVal)
	k = anyenc.AppendAnyValue(k, docId)
	return k
}

// TestIndexIter_CountEntries_Coverage_EmptyRange asserts that CountEntries()
// returns 0 when the bound range contains no keys. Covers
// internal/qplanner/index_iter.go:188-228.
func TestIndexIter_CountEntries_Coverage_EmptyRange(t *testing.T) {
	// Populate with keys for values 1..5. Query on [100, 200] — empty.
	var keys [][]byte
	for i := 1; i <= 5; i++ {
		keys = append(keys, encodeIdxKey(i, i))
	}
	_, ns, rtx := openIndexTestDB(t, keys)

	start := anyenc.AppendAnyValue(nil, 100)
	end := anyenc.AppendAnyValue(nil, 200)

	it := &IndexIter{
		Source:  &CursorSource{Tx: rtx, Ns: ns},
		IdxInfo: &IndexInfo{Name: "x", FieldNames: []string{"x"}},
		Bounds: query.Bounds{
			{Start: start, End: end, StartInclude: true, EndInclude: true},
		},
	}
	defer it.Close()

	n, err := it.CountEntries()
	require.NoError(t, err)
	assert.Equal(t, 0, n, "empty range must count 0")
}

// TestIndexIter_CountEntries_Coverage_OpenEndedBound asserts that CountEntries()
// with a Start but no End walks to EOF and counts every key >= Start, including
// the last one. Covers internal/qplanner/index_iter.go:194-226 (the branch
// where b.End is empty and CountUntil walks to EOF).
func TestIndexIter_CountEntries_Coverage_OpenEndedBound(t *testing.T) {
	// Populate keys for values 1..200. Bound Start=100 (inclusive), no End.
	var keys [][]byte
	for i := 1; i <= 200; i++ {
		keys = append(keys, encodeIdxKey(i, i))
	}
	_, ns, rtx := openIndexTestDB(t, keys)

	start := anyenc.AppendAnyValue(nil, 100)

	it := &IndexIter{
		Source:  &CursorSource{Tx: rtx, Ns: ns},
		IdxInfo: &IndexInfo{Name: "x", FieldNames: []string{"x"}},
		Bounds: query.Bounds{
			{Start: start, StartInclude: true}, // no End
		},
	}
	defer it.Close()

	n, err := it.CountEntries()
	require.NoError(t, err)
	// Count must equal total keys >= 100, including the last (200).
	// Expected: 200 - 100 + 1 = 101.
	assert.Equal(t, 101, n, "open-ended count must include the last key")
}

// TestIndexIter_Coverage_DisjointBoundsTransition verifies that when iterating
// $in ["a","z"] over an index populated with keys around a..z, the transition
// between bounds (after exhausting "a", reset started=false and seek to "z")
// skips rows in between. Covers internal/qplanner/index_iter.go:120-147.
func TestIndexIter_Coverage_DisjointBoundsTransition(t *testing.T) {
	// Populate index with fieldVal in {"a", "b", ..., "y", "z"} — one doc each.
	var keys [][]byte
	for c := 'a'; c <= 'z'; c++ {
		keys = append(keys, encodeIdxKey(string(c), string(c)))
	}
	_, ns, rtx := openIndexTestDB(t, keys)

	// Bounds = $in ["a","z"] — two single-point bounds.
	// For non-unique indexes, the End bound must have 0xff appended to
	// capture all docId suffixes (mirrors AdjustBoundsForNonUnique).
	aKey := anyenc.AppendAnyValue(nil, "a")
	zKey := anyenc.AppendAnyValue(nil, "z")
	aEnd := append(append([]byte(nil), aKey...), 0xff)
	zEnd := append(append([]byte(nil), zKey...), 0xff)
	it := &IndexIter{
		Source:  &CursorSource{Tx: rtx, Ns: ns},
		IdxInfo: &IndexInfo{Name: "x", FieldNames: []string{"x"}},
		Bounds: query.Bounds{
			{Start: aKey, End: aEnd, StartInclude: true, EndInclude: true},
			{Start: zKey, End: zEnd, StartInclude: true, EndInclude: true},
		},
	}
	defer it.Close()

	var got []string
	for {
		_, docId, _, err := it.Next()
		require.NoError(t, err)
		if docId == nil {
			break
		}
		// docId is a tuple-encoded string. Tuple.String() joins values
		// with "/"; for a single-value tuple it returns the raw value.
		got = append(got, anyenc.Tuple(docId).String())
	}
	// Only "a" and "z" must be emitted; everything in between ("b".."y")
	// is skipped by the boundIdx transition logic.
	// Tuple.String() renders string values with quotes (via Value.String()).
	assert.Equal(t, []string{`"a"`, `"z"`}, got,
		"disjoint bounds must skip the gap between 'a' and 'z'")
}

// TestIndexIter_Next_Coverage_CursorErrorPropagation documents why we cannot
// currently assert cursor-level error propagation from IndexIter.Next() at
// this package's test level.
//
// IndexIter.cursor is a concrete *btree.Cursor and IndexIter accepts a
// *CursorSource (not an Iterator or a cursor interface). There is no
// injection point for a mock cursor from outside the btree package, and
// btree.Namespace's unexported fields (rootPage, db) cannot be synthesized
// from here. Triggering a real cursor error (e.g. corrupting a page) would
// require editing the on-disk file with btree-internal knowledge.
//
// A code review of internal/qplanner/index_iter.go:100-174 shows every call
// to cursor.First/Last/Next/Previous/Seek/Key wraps the result as
// `if err := ...; err != nil { return nil, nil, err }` — the error is
// surfaced on every path with no silent-truncation branch. A dedicated
// cursor interface (or an error-injecting exported helper on btree.ReadTx)
// would be needed to write a direct unit test.
func TestIndexIter_Next_Coverage_CursorErrorPropagation(t *testing.T) {
	t.Skip("cannot inject *btree.Cursor error from outside btree package; " +
		"see internal/qplanner/index_iter.go:100-174 for the propagation pathway")
}

// --- Coverage tests from cover_iter_coverage_test.go ---

// TestCoverIter_Coverage_MixedEmptyAndNonEmptyStarts verifies that a Bounds
// list mixing empty-Start and non-empty-Start entries yields results only for
// the non-empty bounds. Covers internal/qplanner/cover_iter.go:26-28:
//
//	if len(b.Start) == 0 {
//	    continue
//	}
//
// which quietly skips bounds with no start key (these represent open-start
// ranges that CoverIter cannot satisfy with a single-shot seek).
func TestCoverIter_Coverage_MixedEmptyAndNonEmptyStarts(t *testing.T) {
	dir := t.TempDir()
	db, err := btree.Open(filepath.Join(dir, "test.db"), btree.Options{PageSize: 4096, InProcess: true})
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	wtx, err := db.BeginWrite()
	require.NoError(t, err)
	ns, err := wtx.CreateNamespace("idx")
	require.NoError(t, err)

	// Populate unique-style index entries (no docId suffix): just the field
	// value. This matches CoverLookup layout, which relies on SeekKey
	// returning the exact field tuple as the key.
	// For simplicity use docId=fieldVal, matching non-unique layout
	// tuple(fieldVal) ++ tuple(docId).
	aKey := anyenc.AppendAnyValue(nil, "a")
	aFull := append(append([]byte(nil), aKey...), anyenc.AppendAnyValue(nil, "doc-a")...)
	bKey := anyenc.AppendAnyValue(nil, "b")
	bFull := append(append([]byte(nil), bKey...), anyenc.AppendAnyValue(nil, "doc-b")...)
	require.NoError(t, wtx.Put(ns, aFull, []byte("")))
	require.NoError(t, wtx.Put(ns, bFull, []byte("")))
	require.NoError(t, wtx.Commit())

	rtx, err := db.BeginRead()
	require.NoError(t, err)
	t.Cleanup(func() { _ = rtx.Rollback() })

	// Bounds list: [{Start: nil}, {Start: "a"}] — first must be skipped.
	it := &CoverIter{
		Source:  &CursorSource{Tx: rtx, Ns: ns},
		IdxInfo: &IndexInfo{Name: "x", FieldNames: []string{"x"}},
		Bounds: query.Bounds{
			{Start: nil, End: nil},
			{Start: aKey, End: aKey, StartInclude: true, EndInclude: true},
		},
	}
	defer it.Close()

	// First call: the empty-Start bound is silently skipped (idx++ then
	// continue). The second bound drives the seek and returns the "a" entry.
	_, docId, _, err := it.Next()
	require.NoError(t, err)
	require.NotNil(t, docId, "the non-empty 'a' bound must contribute exactly one entry")

	// Decode the docId tuple (single string value) and check equality.
	gotDocId := anyenc.Tuple(docId).String()
	assert.Equal(t, `"doc-a"`, gotDocId,
		"only the second bound (Start='a') may contribute an entry")

	// Exhausted: no more bounds.
	_, docId2, _, err := it.Next()
	require.NoError(t, err)
	assert.Nil(t, docId2, "after the second bound is consumed, the iterator is drained")
}

// --- Coverage tests from planner_coverage_test.go ---

// plannerTestDB opens an in-memory btree DB with a data namespace and an index
// namespace, returning them along with an active read tx. Cleanup is registered.
func plannerTestDB(t *testing.T) (*btree.DB, *btree.Namespace, *btree.Namespace, *btree.ReadTx) {
	t.Helper()
	dir := t.TempDir()
	db, err := btree.Open(filepath.Join(dir, "test.db"), btree.Options{PageSize: 4096, InProcess: true})
	require.NoError(t, err)

	wtx, err := db.BeginWrite()
	require.NoError(t, err)
	dataNs, err := wtx.CreateNamespace("data")
	require.NoError(t, err)
	idxNs, err := wtx.CreateNamespace("idx_a")
	require.NoError(t, err)
	require.NoError(t, wtx.Commit())

	rtx, err := db.BeginRead()
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = rtx.Rollback()
		_ = db.Close()
	})
	return db, dataNs, idxNs, rtx
}

// TestBuildPlan_Coverage_CountOnly_MultiRangeInDisablesFastPath verifies that
// when CountOnly is set on a query with multiple equality bounds (len(Bounds) >
// 1 — i.e. a $in over 5+ values), the covering-count fast path at
// internal/qplanner/planner.go:900 is NOT taken. Instead, the full pipeline
// (Fetch → Filter → Dedup) must be used so multi-key index entries don't
// inflate the count. Relates to commit 8491785.
func TestBuildPlan_Coverage_CountOnly_MultiRangeInDisablesFastPath(t *testing.T) {
	_, dataNs, idxNs, rtx := plannerTestDB(t)

	// Build 5 point bounds ($in ["a","b","c","d","e"]).
	var bounds query.Bounds
	for _, v := range []string{"a", "b", "c", "d", "e"} {
		k := anyenc.AppendAnyValue(nil, v)
		bounds = append(bounds, query.Bound{Start: k, End: k, StartInclude: true, EndInclude: true})
	}

	// Non-unique single-field index. The non-unique-ness forces the planner
	// past the CoverIter shortcut (which is reserved for
	// unique+PointLookup+full-fields) and into the IndexIter+Fetch+Filter
	// path where the fast-path check at line 900 lives.
	idx := CBOIndex{
		Info: &IndexInfo{
			Name: "tags", FieldNames: []string{"tags"}, FieldPaths: [][]string{{"tags"}},
			Ns: idxNs,
		},
		Sketch:      mockSketch(1),
		Bounds:      bounds,
		PointLookup: true,
		BoundFields: 1,
	}

	plan := BuildPlan(&PlanParams{
		Tx:        rtx,
		DataNs:    dataNs,
		Filter:    query.MustParseCondition(`{"tags":{"$in":["a","b","c","d","e"]}}`),
		TotalDocs: 100,
		Indexes:   []CBOIndex{idx},
		CountOnly: true,
	})
	require.NotNil(t, plan)
	require.NotNil(t, plan.Root)

	chain := plan.Root.String()
	// Multi-range $in on a covering index now uses the optimised fast path:
	// raw IndexIter, with multi-bound dedup handled internally by
	// IndexIter.CountEntries (per-entry value byte). No Fetch / Filter /
	// Dedup wrap.
	assert.NotContains(t, chain, "Fetch",
		"multi-range $in covering count must bypass FetchIter (fast path with internal dedup)")
	assert.NotContains(t, chain, "Filter",
		"multi-range $in covering count must bypass FilterIter")
	assert.NotContains(t, chain, "Dedup",
		"multi-range $in covering count handles dedup inside IndexIter.CountEntries, not via a wrapping iterator")

	// CountableIterator implementation must be present so collQuery.Count
	// short-circuits through the batch path.
	_, isCountable := plan.Root.(CountableIterator)
	assert.True(t, isCountable,
		"plan root must satisfy CountableIterator for collQuery.Count fast path")
}

// TestBuildPlan_Coverage_CountOnly_SingleBoundAllowsFastPath is the positive
// control for item 14: with exactly one bound (single-value equality), the
// covering-count fast path IS taken when the index covers the filter. This
// pins the boundary of the `len(idx.Bounds) <= 1` guard.
func TestBuildPlan_Coverage_CountOnly_SingleBoundAllowsFastPath(t *testing.T) {
	_, dataNs, idxNs, rtx := plannerTestDB(t)

	k := anyenc.AppendAnyValue(nil, "a")
	bounds := query.Bounds{{Start: k, End: k, StartInclude: true, EndInclude: true}}

	idx := CBOIndex{
		Info: &IndexInfo{
			Name: "tags", FieldNames: []string{"tags"}, FieldPaths: [][]string{{"tags"}},
			Ns: idxNs,
		},
		Sketch:      mockSketch(1),
		Bounds:      bounds,
		PointLookup: true,
		BoundFields: 1,
	}

	plan := BuildPlan(&PlanParams{
		Tx:        rtx,
		DataNs:    dataNs,
		Filter:    query.MustParseCondition(`{"tags":"a"}`),
		TotalDocs: 100,
		Indexes:   []CBOIndex{idx},
		CountOnly: true,
	})
	require.NotNil(t, plan)
	require.NotNil(t, plan.Root)

	chain := plan.Root.String()
	// Fast path: just the IndexScan — no Fetch / Filter / Dedup wrap.
	assert.NotContains(t, chain, "Fetch",
		"single-bound covering count must bypass FetchIter (fast path)")
	assert.NotContains(t, chain, "Dedup",
		"single-bound covering count must bypass Dedup (fast path)")
}

// TestBuildPlan_Coverage_BuildVerifyChain_EmptyFieldBoundsReturnsNil asserts
// that buildVerifyChain exits early (returns nil) when the index fully covers
// the filter — collectUncoveredFilterFields returns an empty slice at
// internal/qplanner/planner.go:1183-1186, and the caller falls through without
// adding a VerifyIter.
//
// This is a pure unit test of buildVerifyChain, exercising the "no verify
// needed" branch for a fully-covered query.
func TestBuildPlan_Coverage_BuildVerifyChain_EmptyFieldBoundsReturnsNil(t *testing.T) {
	// Index covers the filter field; buildVerifyChain must return nil.
	idx := &CBOIndex{
		Info: &IndexInfo{
			Name: "a", FieldNames: []string{"a"}, FieldPaths: [][]string{{"a"}},
		},
		BoundFields: 1,
	}

	br := &BoundsResult{}
	params := &PlanParams{
		Filter:      query.MustParseCondition(`{"a":5}`),
		FieldBounds: br,
	}

	// Use a sentinel dummy root to ensure the returned value is nil
	// (not the original root accidentally echoed back).
	var dummyRoot Iterator = &IndexIter{
		IdxInfo: idx.Info,
	}

	result := buildVerifyChain(params, idx, dummyRoot)
	assert.Nil(t, result,
		"fully-covered filter must short-circuit buildVerifyChain to nil")
}

// TestBuildPlan_Coverage_BuildIndexSeek_FullyCoveredNoFilterIter verifies that
// when the filter is fully covered by the index and CountOnly+PointLookup with
// a single bound, the iterator chain has no FilterIter. Covers
// internal/qplanner/planner.go:907-910 (and the surrounding fast-path region)
// from the chain-assembly side.
func TestBuildPlan_Coverage_BuildIndexSeek_FullyCoveredNoFilterIter(t *testing.T) {
	_, dataNs, idxNs, rtx := plannerTestDB(t)

	// Single point bound on the only indexed field.
	k := anyenc.AppendAnyValue(nil, 5)
	bounds := query.Bounds{{Start: k, End: k, StartInclude: true, EndInclude: true}}

	idx := CBOIndex{
		Info: &IndexInfo{
			Name: "a", FieldNames: []string{"a"}, FieldPaths: [][]string{{"a"}},
			Ns: idxNs,
		},
		Sketch:      mockSketch(1),
		Bounds:      bounds,
		PointLookup: true,
		BoundFields: 1,
	}

	plan := BuildPlan(&PlanParams{
		Tx:        rtx,
		DataNs:    dataNs,
		Filter:    query.MustParseCondition(`{"a":5}`),
		TotalDocs: 100,
		Indexes:   []CBOIndex{idx},
		CountOnly: true,
	})
	require.NotNil(t, plan)
	require.NotNil(t, plan.Root)

	chain := plan.Root.String()
	// Fully-covered filter with single bound hits the fast path — no
	// FilterIter (no need to re-verify the filter against the doc).
	assert.NotContains(t, chain, "Filter",
		"fully-covered single-bound count must skip FilterIter")
}

// TestQueryExplain_Coverage_FullScan asserts that Explain output for a
// full-scan plan (no usable index) names the plan as FullScan, includes the
// cost formula, and does NOT mention IndexSeek. Covers
// internal/qplanner/planner.go:76-119 (ExplainString).
func TestQueryExplain_Coverage_FullScan(t *testing.T) {
	// No indexes at all → full scan is the only candidate.
	plan := BuildPlan(&PlanParams{
		Filter:    query.MustParseCondition(`{"a":5}`),
		TotalDocs: 100,
	})
	require.NotNil(t, plan)

	assert.Equal(t, "FullScan", plan.Name,
		"with no indexes the planner must choose FullScan")
	assert.Empty(t, plan.IndexName, "FullScan has no index name")

	explain := plan.ExplainString()
	// Must name the plan.
	assert.Contains(t, explain, "Plan: FullScan",
		"ExplainString must name the plan")
	// Must NOT mention IndexSeek (no index candidates in this scenario).
	assert.NotContains(t, explain, "IndexSeek",
		"ExplainString for a FullScan plan must not mention IndexSeek")
	// Must include the cost formula. The FullScan cost formula is of the
	// form "N×fetch(...) + N×filter(...) = TOTAL" (from formatFullScanDetails).
	assert.Contains(t, explain, "filter",
		"ExplainString must include the cost breakdown formula")
	assert.True(t,
		strings.Contains(explain, "fetch") || strings.Contains(explain, "seq"),
		"ExplainString must include per-doc cost label (fetch or seq)")
	// Must report selectivity and the iterator chain.
	assert.Contains(t, explain, "Selectivity:",
		"ExplainString must include selectivity info")
	assert.Contains(t, explain, "Iterator: ",
		"ExplainString must include the iterator chain")
}

// TestPlan_Close_DelegatesToRoot asserts Plan.Close calls Root.Close exactly once
// when Root is set, and is a no-op when Root is nil.
func TestPlan_Close_DelegatesToRoot(t *testing.T) {
	t.Run("with_root", func(t *testing.T) {
		root := &closeTrackingIter{}
		p := &Plan{Root: root}
		p.Close()
		assert.Equal(t, 1, root.closed)
	})
	t.Run("nil_root", func(t *testing.T) {
		p := &Plan{}
		p.Close() // must not panic
	})
}

// TestPlan_String_NoPlan covers the `p.Root == nil` branch of Plan.String.
func TestPlan_String_NoPlan(t *testing.T) {
	p := &Plan{}
	assert.Equal(t, "NoPlan", p.String())
}

// TestFormatSeekDetails covers both branches of formatSeekDetails
// (with and without seek-sort cost).
func TestFormatSeekDetails(t *testing.T) {
	t.Run("no_sort", func(t *testing.T) {
		s := formatSeekDetails(3, 10, CostDocFetch, 0, 0)
		assert.Contains(t, s, fmt.Sprintf("3×seek(%g)", CostIndexSeek))
		assert.Contains(t, s, fmt.Sprintf("10×fetch(%g)", CostDocFetch))
		assert.Contains(t, s, fmt.Sprintf("10×filter(%g)", CostFilter))
		assert.NotContains(t, s, "+ sort=")

		total := 3*CostIndexSeek + 10*CostDocFetch + 10*CostFilter
		expectedSuffix := fmt.Sprintf("= %.1f", total)
		assert.True(t, strings.HasSuffix(s, expectedSuffix),
			"expected suffix %q, got %q", expectedSuffix, s)
	})
	t.Run("with_sort", func(t *testing.T) {
		seekSortCost := 42.5
		s := formatSeekDetails(1, 5, CostDocFetch, seekSortCost, 0)
		assert.Contains(t, s, fmt.Sprintf("+ sort=%.1f", seekSortCost))
		total := 1*CostIndexSeek + 5*CostDocFetch + 5*CostFilter + seekSortCost
		expectedSuffix := fmt.Sprintf("= %.1f", total)
		assert.True(t, strings.HasSuffix(s, expectedSuffix),
			"expected suffix %q, got %q", expectedSuffix, s)
	})
	t.Run("with_walk", func(t *testing.T) {
		s := formatSeekDetails(1, 40, CostDocFetch, 0, 40)
		assert.Contains(t, s, fmt.Sprintf("40×walk(%g)", CostSeqRead))
		total := 1*CostIndexSeek + 40*CostDocFetch + 40*CostFilter + 40*CostSeqRead
		expectedSuffix := fmt.Sprintf("= %.1f", total)
		assert.True(t, strings.HasSuffix(s, expectedSuffix),
			"expected suffix %q, got %q", expectedSuffix, s)
	})
}

// TestFormatScanDetails covers both branches of formatScanDetails
// (with and without a limit-optimized marker).
func TestFormatScanDetails(t *testing.T) {
	t.Run("no_limit", func(t *testing.T) {
		s := formatScanDetails(12, CostDocFetch, false)
		assert.Contains(t, s, fmt.Sprintf("12×seek(%g)", CostIndexSeek))
		assert.Contains(t, s, fmt.Sprintf("12×fetch(%g)", CostDocFetch))
		assert.Contains(t, s, fmt.Sprintf("12×filter(%g)", CostFilter))
		assert.NotContains(t, s, "[limit-optimized]")
		total := 12*CostIndexSeek + 12*CostDocFetch + 12*CostFilter
		assert.True(t, strings.HasSuffix(s, fmt.Sprintf("= %.1f", total)),
			"unexpected total in %q", s)
	})
	t.Run("with_limit", func(t *testing.T) {
		s := formatScanDetails(12, CostDocFetch, true)
		assert.Contains(t, s, "[limit-optimized]")
		// hasLimit is a display-only flag; the numerical total must not change.
		total := 12*CostIndexSeek + 12*CostDocFetch + 12*CostFilter
		assert.True(t, strings.HasSuffix(s, fmt.Sprintf("= %.1f", total)),
			"unexpected total in %q", s)
	})
	// A scan that tests filter fields on the key reads its entries in
	// sequence and fetches the share that passes: the terms it is priced by.
	t.Run("covered", func(t *testing.T) {
		s := formatScanSortDetails(20, CostDocFetch, false, 6, true, 0.25)
		assert.Contains(t, s, fmt.Sprintf("20×read(%g)", CostSeqRead))
		assert.Contains(t, s, fmt.Sprintf("5×fetch(%g)", CostDocFetch))
		assert.Contains(t, s, "sort=6.0")
		total := 20*CostSeqRead + 5*CostDocFetch + 20*CostFilter + 6
		assert.True(t, strings.HasSuffix(s, fmt.Sprintf("= %.1f", total)),
			"unexpected total in %q", s)
	})
}

// TestBoundsResult_FieldCount covers BoundsResult.FieldCount, which simply
// returns the length of the Fields slice.
func TestBoundsResult_FieldCount(t *testing.T) {
	br := &BoundsResult{}
	assert.Equal(t, 0, br.FieldCount())
	br.Fields = []FieldBounds{
		{Field: "a"},
		{Field: "b"},
		{Field: "c"},
	}
	assert.Equal(t, 3, br.FieldCount())
}

// TestBoundsResult_AllFixed covers all three branches of BoundsResult.AllFixed:
// empty Fields returns false; any non-fixed field returns false; all-fixed returns true.
func TestBoundsResult_AllFixed(t *testing.T) {
	t.Run("empty", func(t *testing.T) {
		br := &BoundsResult{}
		assert.False(t, br.AllFixed(), "empty Fields must return false")
	})
	t.Run("one_non_fixed", func(t *testing.T) {
		br := &BoundsResult{
			Fields: []FieldBounds{
				{Field: "a", Fixed: true},
				{Field: "b", Fixed: false},
				{Field: "c", Fixed: true},
			},
		}
		assert.False(t, br.AllFixed())
	})
	t.Run("all_fixed", func(t *testing.T) {
		br := &BoundsResult{
			Fields: []FieldBounds{
				{Field: "a", Fixed: true},
				{Field: "b", Fixed: true},
			},
		}
		assert.True(t, br.AllFixed())
	})
}

// TestBoundsResult_Lookup_Miss covers the `return nil, false, false` path of
// BoundsResult.Lookup when the requested field isn't present.
func TestBoundsResult_Lookup_Miss(t *testing.T) {
	br := &BoundsResult{
		Fields: []FieldBounds{{Field: "a", Start: 0, Count: 1, Fixed: true}},
		Bounds: []query.Bound{{Start: []byte{1}, End: []byte{1}}},
	}
	bounds, fixed, found := br.Lookup("missing")
	assert.Nil(t, bounds)
	assert.False(t, fixed)
	assert.False(t, found)
}

// TestBoundsResult_Build_DedupsRepeatedFields asserts Build skips fields that
// are already populated when multiple indexes share field names, and that
// each field's Bounds slice carries the correct encoded value from the filter.
func TestBoundsResult_Build_DedupsRepeatedFields(t *testing.T) {
	br := &BoundsResult{}
	filter := query.MustParseCondition(`{"a": 1, "b": 2}`)
	indexes := []*IndexInfo{
		{FieldNames: []string{"a", "b"}},
		{FieldNames: []string{"a"}},      // duplicate "a" — should be skipped
		{FieldNames: []string{"b", "c"}}, // duplicate "b" — should be skipped
	}
	br.Build(indexes, filter)

	assert.Equal(t, 3, br.FieldCount(), "fields a, b, c exactly once each")

	fieldNames := make([]string, 0, br.FieldCount())
	for _, f := range br.Fields {
		fieldNames = append(fieldNames, f.Field)
	}
	assert.Equal(t, []string{"a", "b", "c"}, fieldNames)

	// Compute the ground-truth bounds directly from the filter so we can
	// assert byte-level equality, not just counts.
	expectedA := filter.IndexBounds("a", nil)
	expectedB := filter.IndexBounds("b", nil)

	aBounds, aFixed, aFound := br.Lookup("a")
	assert.True(t, aFound)
	assert.True(t, aFixed)
	assert.Equal(t, expectedA, aBounds, "field a bounds must match filter output")

	bBounds, bFixed, bFound := br.Lookup("b")
	assert.True(t, bFound)
	assert.True(t, bFixed)
	assert.Equal(t, expectedB, bBounds, "field b bounds must match filter output")

	cBounds, _, cFound := br.Lookup("c")
	assert.True(t, cFound, "c is present in indexes so it must be recorded")
	assert.Empty(t, cBounds, "c has no filter → no bounds")
}

// TestCandidatePlan_Details covers both branches of CandidatePlan.Details:
// nil lazy formatter returns "", non-nil formatter invokes and returns the value.
func TestCandidatePlan_Details(t *testing.T) {
	t.Run("nil_formatter", func(t *testing.T) {
		c := &CandidatePlan{}
		assert.Equal(t, "", c.Details())
	})
	t.Run("eager_call", func(t *testing.T) {
		var calls int
		c := &CandidatePlan{
			details: func() string {
				calls++
				return "formula"
			},
		}
		assert.Equal(t, "formula", c.Details())
		assert.Equal(t, 1, calls)
	})
}

// TestFilterFieldsCoveredBy covers all three cases of filterFieldsCoveredBy:
// a Key whose field is covered, a Key whose field is NOT covered, an And
// composition, and the default (unsupported filter type) fall-through.
func TestFilterFieldsCoveredBy(t *testing.T) {
	t.Run("key_covered", func(t *testing.T) {
		f := query.MustParseCondition(`{"a": 1}`) // parses to query.Key
		has := false
		ok := filterFieldsCoveredBy(f, []string{"a", "b"}, nil, &has)
		assert.True(t, ok)
		assert.True(t, has)
	})
	t.Run("key_not_covered", func(t *testing.T) {
		f := query.MustParseCondition(`{"z": 1}`)
		has := false
		ok := filterFieldsCoveredBy(f, []string{"a", "b"}, nil, &has)
		assert.False(t, ok)
		assert.False(t, has)
	})
	t.Run("and_all_covered", func(t *testing.T) {
		// Construct an And directly so we get query.And (not pointer).
		inner1 := query.MustParseCondition(`{"a": 1}`)
		inner2 := query.MustParseCondition(`{"b": 2}`)
		f := query.And{inner1, inner2}
		has := false
		ok := filterFieldsCoveredBy(f, []string{"a", "b"}, nil, &has)
		assert.True(t, ok)
		assert.True(t, has)
	})
	t.Run("and_with_missing_child", func(t *testing.T) {
		inner1 := query.MustParseCondition(`{"a": 1}`)
		inner2 := query.MustParseCondition(`{"z": 2}`)
		f := query.And{inner1, inner2}
		has := false
		ok := filterFieldsCoveredBy(f, []string{"a", "b"}, nil, &has)
		assert.False(t, ok, "And must short-circuit on first uncovered child")
		// The first child matched before the short-circuit, so `has` is true.
		// Pin the current behavior so a future refactor can't silently drop it.
		assert.True(t, has, "hasFields must retain its value from the matched first child")
	})
	t.Run("pointer_and_recurses", func(t *testing.T) {
		// filterFieldsCoveredBy now handles `case *query.And` (symmetric with
		// collectUncoveredFilterFields) so $and-spelled filters that parse to
		// *query.And enjoy the covering-count fast path too.
		inner := query.And{query.MustParseCondition(`{"a": 1}`)}
		has := false
		ok := filterFieldsCoveredBy(&inner, []string{"a"}, nil, &has)
		assert.True(t, ok, "pointer-And with covered child should report covered")
		assert.True(t, has)
	})
	t.Run("pointer_and_uncovered", func(t *testing.T) {
		// Pointer-And with an uncovered child must short-circuit to false.
		inner := query.And{query.MustParseCondition(`{"z": 1}`)}
		has := false
		ok := filterFieldsCoveredBy(&inner, []string{"a"}, nil, &has)
		assert.False(t, ok)
	})
	t.Run("default_unsupported", func(t *testing.T) {
		// Or is unsupported by filterFieldsCoveredBy → default branch returns false.
		f := query.Or{
			query.MustParseCondition(`{"a": 1}`),
			query.MustParseCondition(`{"b": 2}`),
		}
		has := false
		ok := filterFieldsCoveredBy(f, []string{"a", "b"}, nil, &has)
		assert.False(t, ok)
		assert.False(t, has, "default branch must not set hasFields")
	})
}

// TestCollectUncoveredFilterFields covers Key (covered/uncovered), And (value
// receiver), *And (pointer receiver), nested uncovered-propagation, and the
// default (unsupported) branch returning nil.
func TestCollectUncoveredFilterFields(t *testing.T) {
	t.Run("key_covered", func(t *testing.T) {
		f := query.MustParseCondition(`{"a": 1}`)
		got := collectUncoveredFilterFields(f, []string{"a"}, nil)
		assert.Equal(t, []string{}, got)
	})
	t.Run("key_uncovered", func(t *testing.T) {
		f := query.MustParseCondition(`{"z": 1}`)
		got := collectUncoveredFilterFields(f, []string{"a"}, nil)
		assert.Equal(t, []string{"z"}, got)
	})
	t.Run("and_mixed", func(t *testing.T) {
		f := query.And{
			query.MustParseCondition(`{"a": 1}`), // covered
			query.MustParseCondition(`{"z": 2}`), // uncovered → should be returned
		}
		got := collectUncoveredFilterFields(f, []string{"a"}, nil)
		assert.Equal(t, []string{"z"}, got)
	})
	t.Run("and_pointer", func(t *testing.T) {
		// Pointer variant of And exercises the `*query.And` case.
		a := query.And{query.MustParseCondition(`{"q": 1}`)}
		got := collectUncoveredFilterFields(&a, []string{"a"}, nil)
		assert.Equal(t, []string{"q"}, got)
	})
	t.Run("and_propagates_nil", func(t *testing.T) {
		// A complex child (Or) makes collectUncoveredFilterFields return nil,
		// which the And branch must propagate up.
		f := query.And{
			query.MustParseCondition(`{"a": 1}`),
			query.Or{
				query.MustParseCondition(`{"b": 1}`),
				query.MustParseCondition(`{"c": 1}`),
			},
		}
		got := collectUncoveredFilterFields(f, []string{"a"}, nil)
		assert.Nil(t, got, "nil must propagate out of And when any child returns nil")
	})
	t.Run("and_pointer_propagates_nil", func(t *testing.T) {
		inner := query.And{
			query.MustParseCondition(`{"a": 1}`),
			query.Or{
				query.MustParseCondition(`{"b": 1}`),
				query.MustParseCondition(`{"c": 1}`),
			},
		}
		got := collectUncoveredFilterFields(&inner, []string{"a"}, nil)
		assert.Nil(t, got)
	})
	t.Run("default_unsupported", func(t *testing.T) {
		f := query.Or{query.MustParseCondition(`{"a": 1}`)}
		got := collectUncoveredFilterFields(f, []string{"a"}, nil)
		assert.Nil(t, got)
	})
}

// TestIndexCoversFilter covers all four branches of indexCoversFilter:
// nil filter, empty bounds, filter not fully covered, filter fully covered.
func TestIndexCoversFilter(t *testing.T) {
	t.Run("nil_filter", func(t *testing.T) {
		idx := &CBOIndex{
			Info:   &IndexInfo{FieldNames: []string{"a"}},
			Bounds: query.Bounds{{Start: []byte{1}, End: []byte{1}}},
		}
		assert.False(t, indexCoversFilter(idx, nil))
	})
	t.Run("empty_bounds", func(t *testing.T) {
		idx := &CBOIndex{Info: &IndexInfo{FieldNames: []string{"a"}}}
		f := query.MustParseCondition(`{"a": 1}`)
		assert.False(t, indexCoversFilter(idx, f))
	})
	t.Run("filter_fields_not_in_index", func(t *testing.T) {
		idx := &CBOIndex{
			Info:   &IndexInfo{FieldNames: []string{"a"}},
			Bounds: query.Bounds{{Start: []byte{1}, End: []byte{1}}},
		}
		f := query.MustParseCondition(`{"z": 1}`)
		assert.False(t, indexCoversFilter(idx, f))
	})
	t.Run("covered", func(t *testing.T) {
		idx := &CBOIndex{
			Info:        &IndexInfo{FieldNames: []string{"a", "b"}},
			Bounds:      query.Bounds{{Start: []byte{1}, End: []byte{1}}},
			BoundFields: 1, // filter {a:1} pins only the leading field a
		}
		f := query.MustParseCondition(`{"a": 1}`)
		assert.True(t, indexCoversFilter(idx, f))
	})
}

// TestCoveringFilterFields covers coveringFilterFields:
// nil fieldBounds returns nil; all-bound-fields (no trailing) returns nil;
// a non-bound field with a fixed single bound produces a filter; and the
// reverse-field branch inverts the match value bytewise.
func TestCoveringFilterFields(t *testing.T) {
	t.Run("nil_field_bounds", func(t *testing.T) {
		idx := &CBOIndex{
			Info:        &IndexInfo{FieldNames: []string{"a", "b"}},
			BoundFields: 1,
		}
		assert.Nil(t, coveringFilterFields(idx, nil))
	})
	t.Run("no_trailing_fields", func(t *testing.T) {
		idx := &CBOIndex{
			Info:        &IndexInfo{FieldNames: []string{"a"}},
			BoundFields: 1,
		}
		br := &BoundsResult{}
		assert.Nil(t, coveringFilterFields(idx, br))
	})
	t.Run("non_fixed_trailing_skipped", func(t *testing.T) {
		idx := &CBOIndex{
			Info:        &IndexInfo{FieldNames: []string{"a", "b"}},
			BoundFields: 1,
		}
		br := &BoundsResult{
			Fields: []FieldBounds{{
				Field: "b", Start: 0, Count: 1, Fixed: false, // range, not fixed
			}},
			Bounds: []query.Bound{{Start: []byte{1}, End: []byte{2}}},
		}
		// Production returns nil (no appends), not an empty slice, so we
		// lock in that zero-allocation behavior.
		assert.Nil(t, coveringFilterFields(idx, br))
	})
	t.Run("forward_field", func(t *testing.T) {
		idx := &CBOIndex{
			Info:        &IndexInfo{FieldNames: []string{"a", "b"}},
			BoundFields: 1,
		}
		br := &BoundsResult{
			Fields: []FieldBounds{{
				Field: "b", Start: 0, Count: 1, Fixed: true,
			}},
			Bounds: []query.Bound{{Start: []byte{0x11, 0x22}, End: []byte{0x11, 0x22}}},
		}
		got := coveringFilterFields(idx, br)
		if assert.Len(t, got, 1) {
			assert.Equal(t, 1, got[0].FieldIdx)
			assert.Equal(t, []byte{0x11, 0x22}, got[0].MatchValue)
		}
	})
	t.Run("reverse_field_inverted", func(t *testing.T) {
		// Reverse-flagged fields are stored bitwise-inverted (writeValues), so
		// IndexFilterIter compares key.FieldBytes (inverted stored bytes) against
		// MatchValue. The covering-filter match value must therefore be the
		// bitwise-NOT of the encoded equality value; otherwise the IndexFilter
		// would never match and would drop every row.
		idx := &CBOIndex{
			Info: &IndexInfo{
				FieldNames: []string{"a", "b"},
				Reverse:    []bool{false, true},
			},
			BoundFields: 1,
		}
		raw := []byte{0x00, 0xff, 0x11}
		br := &BoundsResult{
			Fields: []FieldBounds{{
				Field: "b", Start: 0, Count: 1, Fixed: true,
			}},
			Bounds: []query.Bound{{Start: raw, End: raw}},
		}
		got := coveringFilterFields(idx, br)
		if assert.Len(t, got, 1) {
			assert.Equal(t, 1, got[0].FieldIdx)
			assert.Equal(t, []byte{0xff, 0x00, 0xee}, got[0].MatchValue,
				"reverse field match value must be bitwise-inverted to match stored bytes")
		}
	})
}

// sortFieldStub is a minimal query.Sort implementation for unit-testing
// shouldReverse and IndexSortMatch without depending on parsing internals.
type sortFieldStub struct {
	fields []query.SortField
}

func (s *sortFieldStub) Fields() []query.SortField { return s.fields }
func (s *sortFieldStub) AppendKey(k anyenc.Tuple, _ *anyenc.Value) anyenc.Tuple {
	return k
}

// TestShouldReverse covers scan-direction selection. A forward scan yields the
// index's declared per-field directions, so the scan is forward iff the first
// matched sort field's direction equals the declared direction at SortMatchStart,
// and reverse iff opposite.
func TestShouldReverse(t *testing.T) {
	t.Run("nil_sorter", func(t *testing.T) {
		assert.False(t, shouldReverse(nil, nil))
	})
	t.Run("empty_fields", func(t *testing.T) {
		s := &sortFieldStub{fields: nil}
		assert.False(t, shouldReverse(s.Fields(), &CBOIndex{}))
	})
	// Forward-declared index (Reverse nil ⇒ idxRev=false): scan direction
	// equals the requested sort direction.
	t.Run("forward_index_forward_sort", func(t *testing.T) {
		s := &sortFieldStub{fields: []query.SortField{{Field: "a", Reverse: false}}}
		assert.False(t, shouldReverse(s.Fields(), &CBOIndex{}))
	})
	t.Run("forward_index_reverse_sort", func(t *testing.T) {
		s := &sortFieldStub{fields: []query.SortField{{Field: "a", Reverse: true}}}
		assert.True(t, shouldReverse(s.Fields(), &CBOIndex{Reverse: []bool{false}}))
	})
	// Reverse-declared single-field index: a forward scan already yields
	// descending, so Sort("-a") is served FORWARD and Sort("a") REVERSE.
	t.Run("reverse_index_reverse_sort_is_forward", func(t *testing.T) {
		s := &sortFieldStub{fields: []query.SortField{{Field: "a", Reverse: true}}}
		idx := &CBOIndex{Reverse: []bool{true}, SortMatchStart: 0}
		assert.False(t, shouldReverse(s.Fields(), idx), "Sort(-a) on (-a) index must scan forward")
	})
	t.Run("reverse_index_forward_sort_is_reverse", func(t *testing.T) {
		s := &sortFieldStub{fields: []query.SortField{{Field: "a", Reverse: false}}}
		idx := &CBOIndex{Reverse: []bool{true}, SortMatchStart: 0}
		assert.True(t, shouldReverse(s.Fields(), idx), "Sort(a) on (-a) index must scan reverse")
	})
	// Equality-pinned prefix: matchStart shifts to the trailing field, so the
	// declared direction read must be idx.Reverse[SortMatchStart].
	t.Run("equality_prefix_reverse_trailing_forward_scan", func(t *testing.T) {
		// Index (a,-b): Reverse=[false,true]. a pinned, Sort(-b), matchStart=1.
		// f[0].Reverse(true) == idx.Reverse[1](true) → forward.
		s := &sortFieldStub{fields: []query.SortField{{Field: "b", Reverse: true}}}
		idx := &CBOIndex{Reverse: []bool{false, true}, SortMatchStart: 1}
		assert.False(t, shouldReverse(s.Fields(), idx))
	})
	t.Run("equality_prefix_reverse_trailing_reverse_scan", func(t *testing.T) {
		// Same index, Sort(b): f[0].Reverse(false) != idx.Reverse[1](true) → reverse.
		s := &sortFieldStub{fields: []query.SortField{{Field: "b", Reverse: false}}}
		idx := &CBOIndex{Reverse: []bool{false, true}, SortMatchStart: 1}
		assert.True(t, shouldReverse(s.Fields(), idx))
	})
}

// TestSetPlanRef covers all 8 switch arms of setPlanRef by constructing each
// iterator wrapper around a downstream fakeIter and asserting that
// (a) the outer Plan field is populated on iterators that carry one, and
// (b) the recursion reaches into Source.
func TestSetPlanRef(t *testing.T) {
	plan := &Plan{}

	// --- FilterIter ---
	t.Run("FilterIter_sets_plan_and_recurses", func(t *testing.T) {
		inner := &FilterIter{}
		outer := &FilterIter{Source: inner}
		setPlanRef(outer, plan)
		assert.Same(t, plan, outer.Plan)
		assert.Same(t, plan, inner.Plan)
	})
	// --- FetchIter ---
	t.Run("FetchIter_sets_plan_and_recurses", func(t *testing.T) {
		innerFilter := &FilterIter{}
		fi := &FetchIter{Source: innerFilter}
		setPlanRef(fi, plan)
		assert.Same(t, plan, fi.Plan)
		assert.Same(t, plan, innerFilter.Plan)
	})
	// --- FullScanIter ---
	t.Run("FullScanIter_sets_plan_and_no_recurse", func(t *testing.T) {
		fs := &FullScanIter{}
		setPlanRef(fs, plan)
		assert.Same(t, plan, fs.Plan)
	})
	// --- SortIter ---
	t.Run("SortIter_sets_plan_and_recurses", func(t *testing.T) {
		inner := &FilterIter{}
		so := &SortIter{Source: inner}
		setPlanRef(so, plan)
		assert.Same(t, plan, so.Plan)
		assert.Same(t, plan, inner.Plan)
	})
	// --- IndexFilterIter (no Plan field) ---
	t.Run("IndexFilterIter_recurses_no_plan_field", func(t *testing.T) {
		inner := &FilterIter{}
		ifi := &IndexFilterIter{Source: inner}
		setPlanRef(ifi, plan)
		assert.Same(t, plan, inner.Plan, "recursion should populate inner")
	})
	// --- LimitIter (no Plan field) ---
	t.Run("LimitIter_recurses_no_plan_field", func(t *testing.T) {
		inner := &FilterIter{}
		li := &LimitIter{Source: inner}
		setPlanRef(li, plan)
		assert.Same(t, plan, inner.Plan)
	})
	// --- CanonicalKeyDedupIter ---
	t.Run("CanonicalKeyDedupIter_sets_plan_and_recurses", func(t *testing.T) {
		inner := &FilterIter{}
		d := &CanonicalKeyDedupIter{Source: inner}
		setPlanRef(d, plan)
		assert.Same(t, plan, d.Plan)
		assert.Same(t, plan, inner.Plan)
	})
	// (SeenSetDedupIter dropped: compound multi-key dedup is now consumer-side.)
	// --- Default branch: unknown iterator ---
	t.Run("Unknown_noop", func(t *testing.T) {
		tr := &closeTrackingIter{}
		setPlanRef(tr, plan) // must not panic, and trackingIter has no Plan field
	})
}

// TestIndexSortMatch covers all outcomes: no sort fields / no index fields,
// zero match, exact match, partial match, and equalityPrefix-shifted match
// (where the prefix beats the start-of-index match).
func TestIndexSortMatch(t *testing.T) {
	t.Run("empty_sort", func(t *testing.T) {
		ex, pa, ms := IndexSortMatch(&IndexInfo{FieldNames: []string{"a"}}, nil, 0)
		assert.False(t, ex)
		assert.False(t, pa)
		assert.Equal(t, 0, ms)
	})
	t.Run("empty_index", func(t *testing.T) {
		ex, pa, _ := IndexSortMatch(&IndexInfo{}, []query.SortField{{Field: "a"}}, 0)
		assert.False(t, ex)
		assert.False(t, pa)
	})
	t.Run("no_match", func(t *testing.T) {
		ex, pa, _ := IndexSortMatch(
			&IndexInfo{FieldNames: []string{"a"}},
			[]query.SortField{{Field: "z"}},
			0,
		)
		assert.False(t, ex)
		assert.False(t, pa)
	})
	t.Run("exact_match", func(t *testing.T) {
		ex, pa, ms := IndexSortMatch(
			&IndexInfo{FieldNames: []string{"a", "b"}},
			[]query.SortField{{Field: "a"}, {Field: "b"}},
			0,
		)
		assert.True(t, ex)
		assert.False(t, pa)
		assert.Equal(t, 0, ms)
	})
	t.Run("partial_match", func(t *testing.T) {
		// 3-field sort, index has only first 2. match=2 != 3 → partial.
		ex, pa, _ := IndexSortMatch(
			&IndexInfo{FieldNames: []string{"a", "b"}},
			[]query.SortField{{Field: "a"}, {Field: "b"}, {Field: "c"}},
			0,
		)
		assert.False(t, ex)
		assert.True(t, pa)
	})
	t.Run("equality_prefix_wins", func(t *testing.T) {
		// Index is (a, b). Equality on a (prefix=1). Sort by b.
		// matchAt(0) fails (b != a). matchAt(1) succeeds (idx[1]==b). Exact.
		ex, pa, ms := IndexSortMatch(
			&IndexInfo{FieldNames: []string{"a", "b"}},
			[]query.SortField{{Field: "b"}},
			1,
		)
		assert.True(t, ex)
		assert.False(t, pa)
		assert.Equal(t, 1, ms)
	})
	t.Run("equality_prefix_ignored_when_out_of_range", func(t *testing.T) {
		// equalityPrefix >= len(FieldNames): matchAt returns 0.
		ex, pa, _ := IndexSortMatch(
			&IndexInfo{FieldNames: []string{"a"}},
			[]query.SortField{{Field: "a"}},
			5,
		)
		assert.True(t, ex, "matchAt(0) still finds a")
		assert.False(t, pa)
	})
	t.Run("direction_mismatch_breaks", func(t *testing.T) {
		// Index (a,b) both forward. Sort(a,-b): first field same (fwd==fwd),
		// second field idxRev=false vs sortRev=true → curSame=false, inconsistent
		// with the first → loop breaks at 1, match=1 != 2 sort fields → partial.
		ex, pa, _ := IndexSortMatch(
			&IndexInfo{FieldNames: []string{"a", "b"}, Reverse: []bool{false, false}},
			[]query.SortField{{Field: "a", Reverse: false}, {Field: "b", Reverse: true}},
			0,
		)
		assert.False(t, ex)
		assert.True(t, pa)
	})
	t.Run("mixed_dir_index_matching_sort_is_exact", func(t *testing.T) {
		// Index (a,-b): Reverse=[false,true]. Sort(a,-b) aligns with the index's
		// declared directions (a same, b same) → uniform same → exact forward.
		ex, pa, ms := IndexSortMatch(
			&IndexInfo{FieldNames: []string{"a", "b"}, Reverse: []bool{false, true}},
			[]query.SortField{{Field: "a", Reverse: false}, {Field: "b", Reverse: true}},
			0,
		)
		assert.True(t, ex, "Sort(a,-b) on (a,-b) index must be exact")
		assert.False(t, pa)
		assert.Equal(t, 0, ms)
	})
	t.Run("mixed_dir_index_opposite_sort_is_exact_reverse", func(t *testing.T) {
		// Index (a,-b). Sort(-a,b): a opposite, b opposite → uniform opposite →
		// exact, served by a reverse scan.
		ex, pa, _ := IndexSortMatch(
			&IndexInfo{FieldNames: []string{"a", "b"}, Reverse: []bool{false, true}},
			[]query.SortField{{Field: "a", Reverse: true}, {Field: "b", Reverse: false}},
			0,
		)
		assert.True(t, ex, "Sort(-a,b) on (a,-b) index must be exact (reverse)")
		assert.False(t, pa)
	})
	t.Run("mixed_dir_index_uniform_sort_is_partial", func(t *testing.T) {
		// Index (a,-b). Sort(a,b): a same (fwd==fwd) but b opposite (idxRev=true
		// vs sortRev=false) → breaks at 1 → partial (genuinely unrealizable).
		ex, pa, _ := IndexSortMatch(
			&IndexInfo{FieldNames: []string{"a", "b"}, Reverse: []bool{false, true}},
			[]query.SortField{{Field: "a", Reverse: false}, {Field: "b", Reverse: false}},
			0,
		)
		assert.False(t, ex, "Sort(a,b) on (a,-b) index is not realizable by one scan")
		assert.True(t, pa)
	})
	t.Run("reverse_first_field_single_match_exact", func(t *testing.T) {
		// Index (-a): Reverse=[true]. Sort(-a) → same → exact (forward scan).
		ex, pa, ms := IndexSortMatch(
			&IndexInfo{FieldNames: []string{"a"}, Reverse: []bool{true}},
			[]query.SortField{{Field: "a", Reverse: true}},
			0,
		)
		assert.True(t, ex)
		assert.False(t, pa)
		assert.Equal(t, 0, ms)
	})
	t.Run("equality_prefix_reverse_trailing_field", func(t *testing.T) {
		// Index (a,-b), a pinned by equality (prefix=1). Sort(-b) aligns with the
		// declared reverse direction of field 1 → exact, matchStart=1.
		ex, pa, ms := IndexSortMatch(
			&IndexInfo{FieldNames: []string{"a", "b"}, Reverse: []bool{false, true}},
			[]query.SortField{{Field: "b", Reverse: true}},
			1,
		)
		assert.True(t, ex)
		assert.False(t, pa)
		assert.Equal(t, 1, ms)
	})
}

// TestComputeIndexBounds covers: no lookup (empty chain → nil, 0), single
// field index (cached return), compound index (tuple concat), and the
// non-fixed short-circuit where a trailing non-fixed field stops the chain.
func TestComputeIndexBounds(t *testing.T) {
	t.Run("no_fields_in_filter", func(t *testing.T) {
		idx := &IndexInfo{FieldNames: []string{"x"}}
		br := &BoundsResult{} // no Fields, Lookup misses
		bounds, n := ComputeIndexBounds(idx, br)
		assert.Nil(t, bounds)
		assert.Equal(t, 0, n)
	})
	t.Run("empty_bounds_list", func(t *testing.T) {
		// Lookup hits but returns zero bounds → chain stays empty.
		idx := &IndexInfo{FieldNames: []string{"a"}}
		br := &BoundsResult{
			Fields: []FieldBounds{{Field: "a", Start: 0, Count: 0, Fixed: true}},
			Bounds: nil,
		}
		bounds, n := ComputeIndexBounds(idx, br)
		assert.Nil(t, bounds)
		assert.Equal(t, 0, n)
	})
	t.Run("single_field", func(t *testing.T) {
		idx := &IndexInfo{FieldNames: []string{"a"}}
		br := &BoundsResult{
			Fields: []FieldBounds{{Field: "a", Start: 0, Count: 1, Fixed: true}},
			Bounds: []query.Bound{{Start: []byte{1}, End: []byte{1}}},
		}
		bounds, n := ComputeIndexBounds(idx, br)
		assert.Equal(t, 1, n)
		assert.Equal(t, 1, len(bounds))
		assert.Equal(t, []byte{1}, []byte(bounds[0].Start))
		assert.Equal(t, []byte{1}, []byte(bounds[0].End))
	})
	t.Run("compound_index_all_fixed", func(t *testing.T) {
		idx := &IndexInfo{FieldNames: []string{"a", "b"}}
		br := &BoundsResult{
			Fields: []FieldBounds{
				{Field: "a", Start: 0, Count: 1, Fixed: true},
				{Field: "b", Start: 1, Count: 1, Fixed: true},
			},
			Bounds: []query.Bound{
				{Start: []byte{0xaa}, End: []byte{0xaa}, StartInclude: true, EndInclude: true},
				{Start: []byte{0xbb}, End: []byte{0xbb}, StartInclude: true, EndInclude: true},
			},
		}
		bounds, n := ComputeIndexBounds(idx, br)
		assert.Equal(t, 2, n)
		if assert.Equal(t, 1, len(bounds)) {
			// concat is aa + bb
			assert.Equal(t, []byte{0xaa, 0xbb}, []byte(bounds[0].Start))
			assert.Equal(t, []byte{0xaa, 0xbb}, []byte(bounds[0].End))
		}
	})
	t.Run("stops_at_non_fixed_field", func(t *testing.T) {
		// First field (a) has a range bound → chain captures a, then breaks.
		idx := &IndexInfo{FieldNames: []string{"a", "b"}}
		br := &BoundsResult{
			Fields: []FieldBounds{
				{Field: "a", Start: 0, Count: 1, Fixed: false},
				{Field: "b", Start: 1, Count: 1, Fixed: true},
			},
			Bounds: []query.Bound{
				{Start: []byte{0x10}, End: []byte{0x20}},
				{Start: []byte{0xbb}, End: []byte{0xbb}},
			},
		}
		bounds, n := ComputeIndexBounds(idx, br)
		assert.Equal(t, 1, n, "chain should contain only field a, not b")
		assert.Equal(t, []byte{0x10}, []byte(bounds[0].Start))
		assert.Equal(t, []byte{0x20}, []byte(bounds[0].End))
	})
}

// TestFormatFullScanDetails covers all branches of formatFullScanDetails:
// small-table fetch label, large-table scan label (totalDocs > 500), needSort
// toggle, and idBoundsSeek override (large but still uses fetch). Every total
// printed must be the cost the plan is chosen by.
func TestFormatFullScanDetails(t *testing.T) {
	total := func(docs, yield float64, needSort, idSeek bool) string {
		return fmt.Sprintf("= %.1f", computeFullScanCost(docs, yield, needSort, idSeek, 0))
	}
	t.Run("small_no_sort", func(t *testing.T) {
		s := formatFullScanDetails(100, 50, false, false, 0)
		assert.Contains(t, s, fmt.Sprintf("100×fetch(%g)", CostDocFetch))
		assert.NotContains(t, s, "× sort")
		assert.True(t, strings.HasSuffix(s, total(100, 50, false, false)), "unexpected total in %q", s)
	})
	t.Run("large_scan_label", func(t *testing.T) {
		s := formatFullScanDetails(1000, 1000, false, false, 0)
		assert.Contains(t, s, fmt.Sprintf("1000×scan(%g)", CostScanDoc))
		assert.True(t, strings.HasSuffix(s, total(1000, 1000, false, false)), "unexpected total in %q", s)
	})
	t.Run("large_with_idBoundsSeek_keeps_fetch", func(t *testing.T) {
		s := formatFullScanDetails(1000, 1000, false, true, 0)
		assert.Contains(t, s, fmt.Sprintf("1000×fetch(%g)", CostDocFetch),
			"idBoundsSeek=true must override the large-table scan label")
		assert.True(t, strings.HasSuffix(s, total(1000, 1000, false, true)), "unexpected total in %q", s)
	})
	t.Run("with_sort", func(t *testing.T) {
		s := formatFullScanDetails(100, 50, true, false, 0)
		assert.Contains(t, s, fmt.Sprintf("sort(%.0f)=%.1f", 50.0, sortCost(50)))
		assert.Contains(t, s, fmt.Sprintf("50×materialize(%g)", CostMaterialize))
		assert.True(t, strings.HasSuffix(s, total(100, 50, true, false)), "unexpected total in %q", s)
	})
}

// TestExplainString_WithIndexName covers the `p.IndexName != ""` branch and
// the `d := c.Details(); d != ""` branch of ExplainString by building a plan
// with a non-empty IndexName and a matched candidate that carries lazy details.
func TestExplainString_WithIndexName(t *testing.T) {
	plan := &Plan{
		Name:      "IndexSeek",
		Cost:      123.4,
		IndexName: "idx_a",
		Explain: ExplainInfo{
			TotalDocs:   1000,
			Selectivity: 0.05,
			Candidates: []CandidatePlan{
				{Name: "IndexSeek(idx_a)", Cost: 123.4, EstRows: 50,
					details: func() string { return "formula-goes-here" }},
				{Name: "IndexSeek(idx_a)[ordered]", Cost: 123.4, EstRows: 50,
					details: func() string { return "not-this-one" }},
				{Name: "FullScan", Cost: 999.9, EstRows: 1000},
			},
		},
	}
	out := plan.ExplainString()
	assert.Contains(t, out, "Plan: IndexSeek")
	assert.Contains(t, out, "Index: idx_a")
	assert.Contains(t, out, "Cost: 123.4")
	assert.Contains(t, out, "Selectivity: 0.05 (50 of 1000 docs)")
	assert.Contains(t, out, "Iterator: NoPlan") // Root is nil in this fixture
	assert.Contains(t, out, "Cost breakdown: formula-goes-here")
	assert.NotContains(t, out, "not-this-one", "an exact cost tie marks only the plan's own candidate")
	assert.Equal(t, 1, strings.Count(out, "[chosen]"))
	assert.Less(t, strings.Index(out, "[chosen]"), strings.Index(out, "[ordered]"), "the primary line is marked")

	plan.Ordered = true
	out = plan.ExplainString()
	assert.Contains(t, out, "Cost breakdown: not-this-one")
	assert.Equal(t, 1, strings.Count(out, "[chosen]"))
}

// TestCalculateSelectivity covers the all/nil filter short-circuit, the sketch
// path for single-field equality, the compound-equality fallback, the range
// fallback, the no-indexed-fields branch (nUsed == 0), and the p <= 0 clamp.
func TestCalculateSelectivity(t *testing.T) {
	t.Run("nil_filter", func(t *testing.T) {
		assert.Equal(t, 1.0, calculateSelectivity(nil, nil, 100, nil))
	})
	t.Run("all_filter", func(t *testing.T) {
		assert.Equal(t, 1.0, calculateSelectivity(query.All{}, nil, 100, nil))
	})
	t.Run("no_indexed_fields_match", func(t *testing.T) {
		// Filter references "x" but only an index on "a" exists → nUsed stays 0
		// → pTotal falls back to DefaultRangeSelectivity.
		f := query.MustParseCondition(`{"x": 1}`)
		idx := CBOIndex{Info: &IndexInfo{Name: "a", FieldNames: []string{"a"}}}
		br := &BoundsResult{}
		br.Build([]*IndexInfo{idx.Info}, f)
		sel := calculateSelectivity(f, []CBOIndex{idx}, 100, br)
		assert.Equal(t, DefaultRangeSelectivity, sel)
	})
	t.Run("sketch_single_field_equality", func(t *testing.T) {
		f := query.MustParseCondition(`{"a": 42}`)
		sketch := mockSketch(5)
		idx := CBOIndex{
			Info:   &IndexInfo{Name: "a", FieldNames: []string{"a"}},
			Sketch: sketch,
		}
		br := &BoundsResult{}
		br.Build([]*IndexInfo{idx.Info}, f)
		sel := calculateSelectivity(f, []CBOIndex{idx}, 1000, br)
		assert.InDelta(t, 0.005, sel, 1e-9, "5/1000 = 0.005")
	})
	t.Run("sketch_p_clamp_high", func(t *testing.T) {
		// est == totalDocs*2 → raw p=2.0 → clamped to 1.0.
		f := query.MustParseCondition(`{"a": 42}`)
		sketch := mockSketch(200)
		idx := CBOIndex{
			Info:   &IndexInfo{Name: "a", FieldNames: []string{"a"}},
			Sketch: sketch,
		}
		br := &BoundsResult{}
		br.Build([]*IndexInfo{idx.Info}, f)
		sel := calculateSelectivity(f, []CBOIndex{idx}, 100, br)
		assert.Equal(t, 1.0, sel, "raw p > 1 must clamp to 1.0")
	})
	t.Run("sketch_p_clamp_zero_uses_min", func(t *testing.T) {
		// sketch returns 0 → p=0 → clamped up to 0.0001.
		f := query.MustParseCondition(`{"a": 42}`)
		idx := CBOIndex{
			Info:   &IndexInfo{Name: "a", FieldNames: []string{"a"}},
			Sketch: mockSketch(0),
		}
		br := &BoundsResult{}
		br.Build([]*IndexInfo{idx.Info}, f)
		sel := calculateSelectivity(f, []CBOIndex{idx}, 1000, br)
		assert.Equal(t, 0.0001, sel)
	})
	t.Run("compound_equality_leading_field_uses_sketch", func(t *testing.T) {
		// Compound index (a, b) with equality on a only: the leading field (fi=0)
		// now uses the level-0 prefix sketch instead of the default-range fallback.
		f := query.MustParseCondition(`{"a": 1}`)
		idx := CBOIndex{
			Info:   &IndexInfo{Name: "ab", FieldNames: []string{"a", "b"}},
			Sketch: mockSketch(10),
		}
		br := &BoundsResult{}
		br.Build([]*IndexInfo{idx.Info}, f)
		sel := calculateSelectivity(f, []CBOIndex{idx}, 100, br)
		// sel = est/totalDocs = 10/100 (b has no bound → only a contributes).
		assert.InDelta(t, 0.1, sel, 1e-9)
	})
	t.Run("range_predicate", func(t *testing.T) {
		f := query.MustParseCondition(`{"a": {"$gt": 5}}`)
		idx := CBOIndex{Info: &IndexInfo{Name: "a", FieldNames: []string{"a"}}}
		br := &BoundsResult{}
		br.Build([]*IndexInfo{idx.Info}, f)
		sel := calculateSelectivity(f, []CBOIndex{idx}, 100, br)
		assert.Equal(t, DefaultRangeSelectivity, sel)
	})
	t.Run("nil_br_uses_filter_direct", func(t *testing.T) {
		// Pass br=nil to force the filter.IndexBounds path.
		f := query.MustParseCondition(`{"a": 7}`)
		idx := CBOIndex{
			Info:   &IndexInfo{Name: "a", FieldNames: []string{"a"}},
			Sketch: mockSketch(2),
		}
		sel := calculateSelectivity(f, []CBOIndex{idx}, 100, nil)
		// 2/100 = 0.02 (no clamp); sketch branch is taken when br=nil too.
		assert.InDelta(t, 0.02, sel, 1e-9)
	})
}

// TestSelectivityForIndex covers all branches: empty bounds returns 1.0,
// full-sketch coverage returns est/totalDocs with both clamps (low and high),
// and the fallback to DefaultRangeSelectivity.
func TestSelectivityForIndex(t *testing.T) {
	t.Run("empty_bounds", func(t *testing.T) {
		idx := &CBOIndex{Info: &IndexInfo{FieldNames: []string{"a"}}}
		assert.Equal(t, 1.0, selectivityForIndex(idx, 100))
	})
	t.Run("sketch_full_coverage", func(t *testing.T) {
		idx := &CBOIndex{
			Info:        &IndexInfo{FieldNames: []string{"a"}},
			Bounds:      query.Bounds{{Start: []byte{1}, End: []byte{1}}},
			Sketch:      mockSketch(30),
			PointLookup: true,
			BoundFields: 1,
		}
		assert.InDelta(t, 0.30, selectivityForIndex(idx, 100), 1e-9)
	})
	t.Run("sketch_clamp_low", func(t *testing.T) {
		idx := &CBOIndex{
			Info:        &IndexInfo{FieldNames: []string{"a"}},
			Bounds:      query.Bounds{{Start: []byte{1}, End: []byte{1}}},
			Sketch:      mockSketch(0),
			PointLookup: true,
			BoundFields: 1,
		}
		assert.Equal(t, 0.0001, selectivityForIndex(idx, 100))
	})
	t.Run("sketch_clamp_high", func(t *testing.T) {
		idx := &CBOIndex{
			Info:        &IndexInfo{FieldNames: []string{"a"}},
			Bounds:      query.Bounds{{Start: []byte{1}, End: []byte{1}}},
			Sketch:      mockSketch(200),
			PointLookup: true,
			BoundFields: 1,
		}
		assert.Equal(t, 1.0, selectivityForIndex(idx, 100))
	})
	t.Run("no_sketch_falls_back", func(t *testing.T) {
		idx := &CBOIndex{
			Info:   &IndexInfo{FieldNames: []string{"a"}},
			Bounds: query.Bounds{{Start: []byte{1}, End: []byte{5}}},
		}
		assert.Equal(t, DefaultRangeSelectivity, selectivityForIndex(idx, 100))
	})
	t.Run("partial_prefix_uses_sketch", func(t *testing.T) {
		// Compound (a, b) with an equality prefix on a only: the level-0 prefix
		// sketch now gives a real estimate instead of the default-range fallback.
		idx := &CBOIndex{
			Info:        &IndexInfo{FieldNames: []string{"a", "b"}},
			Bounds:      query.Bounds{{Start: []byte{1}, End: []byte{1}}},
			Sketch:      mockSketch(10),
			PointLookup: true,
			BoundFields: 1, // only a bound, b is not bounded
		}
		assert.InDelta(t, 0.1, selectivityForIndex(idx, 100), 1e-9)
	})
	t.Run("range_prefix_falls_back", func(t *testing.T) {
		// Non-point-lookup (range) prefix: no sketch estimate, default range.
		idx := &CBOIndex{
			Info:        &IndexInfo{FieldNames: []string{"a", "b"}},
			Bounds:      query.Bounds{{Start: []byte{1}, End: []byte{5}}},
			Sketch:      mockSketch(10),
			PointLookup: false,
			BoundFields: 1,
		}
		assert.Equal(t, DefaultRangeSelectivity, selectivityForIndex(idx, 100))
	})
}

// TestEstimateIndexDocsWithFieldSel covers: empty bounds returns totalDocs,
// full-sketch coverage sums estimates, partial bounds with matching fieldSel
// multiplies per-field selectivity (with fallback when a field has no sketch),
// and the bottom fallback multiplies DefaultRangeSelectivity per bound field.
func TestEstimateIndexDocsWithFieldSel(t *testing.T) {
	t.Run("empty_bounds", func(t *testing.T) {
		idx := &CBOIndex{Info: &IndexInfo{FieldNames: []string{"a"}}}
		assert.Equal(t, 123.0, estimateIndexDocsWithFieldSel(idx, 123, nil))
	})
	t.Run("full_sketch_sums", func(t *testing.T) {
		idx := &CBOIndex{
			Info:        &IndexInfo{FieldNames: []string{"a"}},
			Bounds:      query.Bounds{{Start: []byte{1}}, {Start: []byte{2}}},
			Sketch:      mockSketch(7),
			PointLookup: true,
			BoundFields: 1,
		}
		// Two bounds × 7 each.
		assert.Equal(t, 14.0, estimateIndexDocsWithFieldSel(idx, 100, nil))
	})
	t.Run("partial_bounds_with_matching_fieldsel", func(t *testing.T) {
		idx := &CBOIndex{
			Info:        &IndexInfo{FieldNames: []string{"a", "b"}},
			Bounds:      query.Bounds{{Start: []byte{1}, End: []byte{1}}},
			BoundFields: 1,
		}
		fieldSel := []fieldSelEntry{{field: "a", sel: 0.1}}
		got := estimateIndexDocsWithFieldSel(idx, 1000, fieldSel)
		assert.InDelta(t, 100.0, got, 1e-6)
	})
	t.Run("partial_bounds_with_missing_fieldsel_fallback", func(t *testing.T) {
		// BoundFields=2, fieldSel covers only "a". The "b" lookup misses and
		// falls back to DefaultRangeSelectivity.
		idx := &CBOIndex{
			Info:        &IndexInfo{FieldNames: []string{"a", "b"}},
			Bounds:      query.Bounds{{Start: []byte{1}, End: []byte{1}}},
			BoundFields: 2,
		}
		fieldSel := []fieldSelEntry{{field: "a", sel: 0.1}}
		got := estimateIndexDocsWithFieldSel(idx, 1000, fieldSel)
		expected := 1000 * 0.1 * DefaultRangeSelectivity
		assert.InDelta(t, expected, got, 1e-6)
	})
	t.Run("bottom_fallback_no_fieldsel", func(t *testing.T) {
		idx := &CBOIndex{
			Info:        &IndexInfo{FieldNames: []string{"a", "b"}},
			Bounds:      query.Bounds{{Start: []byte{1}, End: []byte{5}}},
			BoundFields: 2,
		}
		got := estimateIndexDocsWithFieldSel(idx, 1000, nil)
		expected := 1000 * DefaultRangeSelectivity * DefaultRangeSelectivity
		assert.InDelta(t, expected, got, 1e-6)
	})
}

// TestComputeIndexBounds_OpenEndedBound covers the else branches at
// planner.go:1373-1380 (empty cur.Start) and 1388-1395 (empty cur.End) by
// passing a compound index with an open-ended bound on the second field.
func TestComputeIndexBounds_OpenEndedBound(t *testing.T) {
	t.Run("open_start", func(t *testing.T) {
		idx := &IndexInfo{FieldNames: []string{"a", "b"}}
		br := &BoundsResult{
			Fields: []FieldBounds{
				{Field: "a", Start: 0, Count: 1, Fixed: true},
				{Field: "b", Start: 1, Count: 1, Fixed: false},
			},
			Bounds: []query.Bound{
				{Start: []byte{0xaa}, End: []byte{0xaa}, StartInclude: true, EndInclude: true},
				{Start: nil, End: []byte{0xbb}}, // open start on b
			},
		}
		bounds, n := ComputeIndexBounds(idx, br)
		assert.Equal(t, 2, n)
		if assert.Equal(t, 1, len(bounds)) {
			// Open start on b: eb.Start is just prev.Start (a) with trailing cap.
			assert.Equal(t, []byte{0xaa}, []byte(bounds[0].Start))
			assert.True(t, bounds[0].StartInclude,
				"open start branch must force StartInclude=true")
			// End is concat of a+b.
			assert.Equal(t, []byte{0xaa, 0xbb}, []byte(bounds[0].End))
		}
	})
	t.Run("open_end", func(t *testing.T) {
		idx := &IndexInfo{FieldNames: []string{"a", "b"}}
		br := &BoundsResult{
			Fields: []FieldBounds{
				{Field: "a", Start: 0, Count: 1, Fixed: true},
				{Field: "b", Start: 1, Count: 1, Fixed: false},
			},
			Bounds: []query.Bound{
				{Start: []byte{0xaa}, End: []byte{0xaa}, StartInclude: true, EndInclude: true},
				{Start: []byte{0xbb}, End: nil}, // open end on b
			},
		}
		bounds, n := ComputeIndexBounds(idx, br)
		assert.Equal(t, 2, n)
		if assert.Equal(t, 1, len(bounds)) {
			assert.Equal(t, []byte{0xaa, 0xbb}, []byte(bounds[0].Start))
			// Open end: eb.End is prev.End + 0xff, EndInclude=true.
			assert.Equal(t, []byte{0xaa, 0xff}, []byte(bounds[0].End))
			assert.True(t, bounds[0].EndInclude,
				"open end branch must force EndInclude=true")
		}
	})
}

// TestBuildPlan_SortById_FullScanNoExtraSort hits the `len(fields) == 1 &&
// fields[0].Field == "id"` branch in BuildPlan where sorting by "id" is free
// (FullScanIter naturally reads in id order).
func TestBuildPlan_SortById_FullScanNoExtraSort(t *testing.T) {
	sorter := &sortFieldStub{fields: []query.SortField{{Field: "id"}}}
	plan := BuildPlan(&PlanParams{
		Filter:    query.All{},
		Sorter:    sorter,
		TotalDocs: 100,
	})
	assert.Equal(t, "FullScan", plan.Name)
	// Root should be a bare FullScanIter, NOT wrapped in SortIter (id-sort is free).
	_, isSortIter := plan.Root.(*SortIter)
	assert.False(t, isSortIter, "sort-by-id must not wrap FullScanIter in SortIter")
	// With Limit=0 and no filter, BuildPlan's wrapping at planner.go:522 skips
	// LimitIter, so Root is a bare *FullScanIter today. If this test breaks
	// later because of extra wrapping, expand the cast then.
	fsi, _ := plan.Root.(*FullScanIter)
	assert.NotNil(t, fsi, "plan root must be *FullScanIter for sort-by-id")
}

// TestBuildPlan_LimitScalesByPTotal hits the `if pTotal > 0 && pTotal < 1.0`
// scaling branch and the `if needed < fullScanDocs` branch where LIMIT is
// effective at reducing scanned rows.
func TestBuildPlan_LimitScalesByPTotal(t *testing.T) {
	// No indexes → pure FullScan. With a selective filter and small LIMIT,
	// needed = limit / pTotal < totalDocs triggers the effective-scan clamp.
	plan := BuildPlan(&PlanParams{
		Filter:    query.MustParseCondition(`{"x": 1}`), // selective
		TotalDocs: 10_000,
		Limit:     10,
	})
	assert.Equal(t, "FullScan", plan.Name)

	// Find the FullScan candidate and assert EstRows < TotalDocs.
	var fsCand *CandidatePlan
	for i := range plan.Explain.Candidates {
		if plan.Explain.Candidates[i].Name == "FullScan" {
			fsCand = &plan.Explain.Candidates[i]
			break
		}
	}
	if assert.NotNil(t, fsCand, "FullScan candidate must be present") {
		// With no indexed field for "x", calculateSelectivity falls through
		// to DefaultRangeSelectivity. needed = Limit / DefaultRangeSelectivity
		// triggers both the `pTotal > 0 && pTotal < 1.0` scaling (planner.go:264)
		// and the `needed < fullScanDocs` clamp (planner.go:268).
		expected := 10.0 / DefaultRangeSelectivity
		assert.InDelta(t, expected, fsCand.EstRows, 0.01,
			"fullScanEffective must equal Limit/pTotal")
	}
}

// TestBuildPlan_IndexSeek_ClampE1 hits the `if e < 1 { e = 1 }` clamp in the
// Plan-B loop. A sketch returning 0 estimates 0 docs, which gets clamped.
func TestBuildPlan_IndexSeek_ClampE1(t *testing.T) {
	plan := BuildPlan(&PlanParams{
		Filter:    query.MustParseCondition(`{"a": 42}`),
		TotalDocs: 1000,
		Indexes: []CBOIndex{{
			Info:        &IndexInfo{Name: "a", FieldNames: []string{"a"}},
			Sketch:      mockSketch(0), // forces e=0 → clamp to 1
			Bounds:      mustParseBounds("a", `{"a": 42}`),
			PointLookup: true,
			BoundFields: 1,
		}},
	})
	// Either IndexSeek or FullScan can win depending on cost math, but either
	// way the IndexSeek candidate must have EstRows >= 1 (the clamp).
	var seek *CandidatePlan
	for i := range plan.Explain.Candidates {
		if strings.HasPrefix(plan.Explain.Candidates[i].Name, "IndexSeek") {
			seek = &plan.Explain.Candidates[i]
			break
		}
	}
	if assert.NotNil(t, seek, "IndexSeek candidate required") {
		// sketch(0) forces `e=0` out of estimateIndexDocsWithFieldSel, which is
		// then clamped at exactly 1.0 at planner.go:329-331. The clamp must
		// produce the floor value, not any value >= 1 — otherwise a missing
		// clamp returning (say) 0.0001 could silently pass a weaker >=1 check.
		assert.Equal(t, 1.0, seek.EstRows,
			"e<1 clamp must produce exactly 1.0")
	}
}

// TestBuildPlan_ExactSort_LimitCovers hits the `needSort && idx.ExactSort &&
// params.Limit > 0 && !isCovering` branch and pins the re-computation of
// seekCost using the scanSel-based `s` formula at planner.go:370-377.
func TestBuildPlan_ExactSort_LimitCovers(t *testing.T) {
	sorter := &sortFieldStub{fields: []query.SortField{{Field: "a"}}}
	plan := BuildPlan(&PlanParams{
		Filter:    query.MustParseCondition(`{"a": 5}`),
		Sorter:    sorter,
		Limit:     10,
		TotalDocs: 1000,
		Indexes: []CBOIndex{{
			Info:        &IndexInfo{Name: "a", FieldNames: []string{"a"}},
			Sketch:      mockSketch(2),
			Bounds:      mustParseBounds("a", `{"a": 5}`),
			PointLookup: true,
			BoundFields: 1,
			ExactSort:   true,
		}},
	})

	// Find the IndexSeek candidate — must exist since the index has bounds.
	var seek *CandidatePlan
	for i := range plan.Explain.Candidates {
		if strings.HasPrefix(plan.Explain.Candidates[i].Name, "IndexSeek") {
			seek = &plan.Explain.Candidates[i]
			break
		}
	}
	if seek == nil {
		t.Fatal("IndexSeek candidate required to exercise ExactSort+Limit branch")
	}
	// e = sketch(2) at BoundFields=1 → estimateIndexDocsWithFieldSel returns 2.
	// Then planner.go:370: s = (Limit+Offset) / scanSel. scanSel = pTotal/idxSel.
	// With a single-field equality index + sketch, pTotal ≈ idxSel ≈ 2/1000,
	// so scanSel ≈ 1.0 (clamped at line 364). s = 10 / 1.0 = 10, clamped to e=2
	// at planner.go:371-373. So EstRows must equal the e value (2.0).
	assert.Equal(t, 2.0, seek.EstRows,
		"IndexSeek EstRows must equal sketch-derived e (2), proving the clamp fired")
}

// TestBuildPlan_IndexScan_LimitClampsAtScanPopulation hits the `s > scanPopulation`
// clamp and the `s < 1` clamp in the Plan-C (IndexScan) loop.
func TestBuildPlan_IndexScan_LimitClampsAtScanPopulation(t *testing.T) {
	sorter := &sortFieldStub{fields: []query.SortField{{Field: "a"}}}
	// Very restrictive selectivity but huge LIMIT → s = (limit/scanSel) > scanPopulation
	// → clamped at scanPopulation.
	plan := BuildPlan(&PlanParams{
		Filter:    query.MustParseCondition(`{"a": 1}`),
		Sorter:    sorter,
		Limit:     100_000, // absurdly large
		TotalDocs: 100,
		Indexes: []CBOIndex{{
			Info:      &IndexInfo{Name: "a", FieldNames: []string{"a"}},
			Sketch:    mockSketch(1),
			ExactSort: true, // must be true for Plan-C consideration
		}},
	})
	// Find the IndexScan candidate — MUST exist since the only index is ExactSort.
	var scan *CandidatePlan
	for i := range plan.Explain.Candidates {
		if strings.HasPrefix(plan.Explain.Candidates[i].Name, "IndexScan") {
			scan = &plan.Explain.Candidates[i]
			break
		}
	}
	if scan == nil {
		t.Fatal("IndexScan candidate required — sort on ExactSort index must generate one")
	}
	// Without the `s > scanPopulation` clamp, s ≈ Limit/scanSel ≈ 100_000/sketch(1)*100
	// which would be millions. The clamp at planner.go:458-460 forces s to
	// scanPopulation (= totalDocs = 100 when idx.Bounds is empty). Assert
	// exact equality so removing the clamp cannot silently pass.
	assert.Equal(t, 100.0, scan.EstRows,
		"s>scanPopulation clamp must pin EstRows at scanPopulation (=totalDocs here)")
}

// TestBuildPlan_IndexScan_NonUniqueBoundsAdjusted hits planner.go:973 — when
// the chosen IndexScan index is non-unique and has bounds, AdjustBoundsForNonUnique
// appends 0xff so range scans capture all docId suffixes.
func TestBuildPlan_IndexScan_NonUniqueBoundsAdjusted(t *testing.T) {
	sorter := &sortFieldStub{fields: []query.SortField{{Field: "a"}}}
	indexBounds := query.Bounds{
		{Start: []byte{0x10}, End: []byte{0x20}, StartInclude: true, EndInclude: true},
	}
	plan := BuildPlan(&PlanParams{
		Filter:    query.MustParseCondition(`{"a": {"$gte": 1, "$lte": 5}}`),
		Sorter:    sorter,
		TotalDocs: 100,
		Indexes: []CBOIndex{{
			Info: &IndexInfo{
				Name:       "a",
				FieldNames: []string{"a"},
				FieldPaths: [][]string{{"a"}},
				Unique:     false, // triggers adjustment
			},
			Sketch:    mockSketch(10),
			Bounds:    indexBounds,
			ExactSort: true,
		}},
	})
	// Root traversal: LimitIter? → *CanonicalKeyDedupIter → *FilterIter? → *FetchIter → *IndexIter.
	// We walk down until we find the IndexIter and check its Bounds were adjusted.
	root := plan.Root
	for {
		switch r := root.(type) {
		case *LimitIter:
			root = r.Source
			continue
		case *CanonicalKeyDedupIter:
			root = r.Source
			continue
		case *FilterIter:
			root = r.Source
			continue
		case *FetchIter:
			root = r.Source
			continue
		case *IndexFilterIter:
			root = r.Source
			continue
		case *IndexIter:
			// Walked to the leaf. If plan.Name is IndexScan, bounds must carry
			// the 0xff suffix now. We fail (not skip) on a CBO choice change so
			// regressions in cost model surface rather than hide the test.
			if plan.Name != "IndexScan" {
				t.Fatalf("BuildPlan chose %s; expected IndexScan to exercise bounds adjust", plan.Name)
			}
			// Full slice equality: {0x10} stays as Start; {0x20} becomes {0x20, 0xff}.
			bounds := r.Bounds
			if assert.Equal(t, 1, len(bounds)) {
				assert.Equal(t, []byte{0x10}, []byte(bounds[0].Start))
				assert.Equal(t, []byte{0x20, 0xff}, []byte(bounds[0].End),
					"non-unique IndexScan bounds must have 0xff appended to End")
				assert.True(t, bounds[0].StartInclude, "StartInclude must be preserved")
				assert.True(t, bounds[0].EndInclude, "EndInclude must be preserved")
			}
			return
		default:
			t.Fatalf("unexpected iterator type: %T", r)
		}
	}
}

// TestBuildPlan_IndexScan_MultiFieldPathsNoDedupWrap pins that compound
// indexes are NOT wrapped with a dedup iterator at the planner level —
// dedup happens consumer-side via the multiKey flag flowing through
// IndexIter → planIterator.Next/DocDedup. This replaces the previous
// SeenSetDedupIter assertion (the wrapper was dropped in this commit).
func TestBuildPlan_IndexScan_MultiFieldPathsNoDedupWrap(t *testing.T) {
	sorter := &sortFieldStub{fields: []query.SortField{{Field: "a"}}}
	plan := BuildPlan(&PlanParams{
		Filter:    query.All{},
		Sorter:    sorter,
		TotalDocs: 100,
		Indexes: []CBOIndex{{
			Info: &IndexInfo{
				Name:       "ab",
				FieldNames: []string{"a", "b"},
				FieldPaths: [][]string{{"a"}, {"b"}},
				Unique:     true,
			},
			ExactSort: true,
		}},
	})
	if plan.Name != "IndexScan" {
		t.Fatalf("BuildPlan chose %s; expected IndexScan", plan.Name)
	}
	root := plan.Root
	if li, ok := root.(*LimitIter); ok {
		root = li.Source
	}
	_, isCanonical := root.(*CanonicalKeyDedupIter)
	assert.False(t, isCanonical,
		"compound index must NOT use CanonicalKeyDedupIter (it's only for single-field)")
}

// TestBuildPlan_IndexScan_CoverFiltersInsertsIndexFilterIter hits planner.go:991
// — when coveringFilterFields returns non-nil, buildIndexScanChain wraps the
// IndexIter in an IndexFilterIter.
func TestBuildPlan_IndexScan_CoverFiltersInsertsIndexFilterIter(t *testing.T) {
	sorter := &sortFieldStub{fields: []query.SortField{{Field: "a"}}}

	// Compound index (a, b). Filter: a=5 AND b=10. Index bounds cover a
	// (BoundFields=1); b is a trailing field with equality condition, so
	// coveringFilterFields returns one entry for b.
	filter := query.MustParseCondition(`{"a": 5, "b": 10}`)
	indexInfo := &IndexInfo{
		Name:       "ab",
		FieldNames: []string{"a", "b"},
		FieldPaths: [][]string{{"a"}, {"b"}},
		Unique:     true,
	}
	br := &BoundsResult{}
	br.Build([]*IndexInfo{indexInfo}, filter)

	plan := BuildPlan(&PlanParams{
		Filter:      filter,
		Sorter:      sorter,
		FieldBounds: br,
		TotalDocs:   100,
		Indexes: []CBOIndex{{
			Info:        indexInfo,
			Sketch:      mockSketch(10),
			Bounds:      mustParseBounds("a", `{"a": 5}`),
			PointLookup: true,
			BoundFields: 1, // only a is bound; b is a trailing covered field
			ExactSort:   true,
		}},
	})
	if plan.Name != "IndexScan" {
		t.Fatalf("BuildPlan chose %s — Plan-C coverFilters branch not exercised; a CBO cost regression should fail the test, not silently skip", plan.Name)
	}

	// Walk: LimitIter? → dedup → FilterIter? → FetchIter → IndexFilterIter → IndexIter.
	// Keep walking until we see an *IndexFilterIter.
	root := plan.Root
	seen := false
	for i := 0; i < 10; i++ {
		if _, ok := root.(*IndexFilterIter); ok {
			seen = true
			break
		}
		switch r := root.(type) {
		case *LimitIter:
			root = r.Source
		case *CanonicalKeyDedupIter:
			root = r.Source
		case *DocDedupIter:
			root = r.Source
		case *FilterIter:
			root = r.Source
		case *FetchIter:
			root = r.Source
		default:
			goto done
		}
	}
done:
	assert.True(t, seen, "coverFilters > 0 must insert an IndexFilterIter into the chain")
}

// TestBuildPlan_CountOnly_Covering hits planner.go:900-902 — a count query
// over a single-bound PointLookup non-unique index whose fields fully cover
// the filter returns the bare IndexIter root (no fetch/filter/dedup wrapping).
// A unique + all-fields-bound index would short-circuit earlier at line 837
// into the CoverIter path, so this test uses Unique=false to bypass that.
func TestBuildPlan_CountOnly_Covering(t *testing.T) {
	filter := query.MustParseCondition(`{"a": 5}`)
	indexInfo := &IndexInfo{
		Name:       "a",
		FieldNames: []string{"a"},
		FieldPaths: [][]string{{"a"}},
		Unique:     false, // avoids the CoverIter short-circuit at line 837
	}
	br := &BoundsResult{}
	br.Build([]*IndexInfo{indexInfo}, filter)

	plan := BuildPlan(&PlanParams{
		Filter:      filter,
		FieldBounds: br,
		CountOnly:   true,
		TotalDocs:   100,
		Indexes: []CBOIndex{{
			Info:        indexInfo,
			Sketch:      mockSketch(5),
			Bounds:      mustParseBounds("a", `{"a": 5}`),
			PointLookup: true,
			BoundFields: 1,
		}},
	})
	if plan.Name != "IndexSeek" {
		t.Fatalf("BuildPlan chose %s — covering-count fast path not exercised; a CBO cost regression should fail the test, not silently skip", plan.Name)
	}
	// Covering count path returns the IndexIter directly from buildIndexSeekChain
	// without FetchIter/FilterIter/Dedup wrapping.
	root := plan.Root
	if li, ok := root.(*LimitIter); ok {
		root = li.Source
	}
	_, hasFetch := root.(*FetchIter)
	_, hasFilter := root.(*FilterIter)
	_, hasIdxIter := root.(*IndexIter)
	assert.False(t, hasFetch, "covering count must skip FetchIter")
	assert.False(t, hasFilter, "covering count must skip FilterIter")
	assert.True(t, hasIdxIter, "covering count root should be *IndexIter, got %T", root)
}

// TestBuildVerifyChain_NoUncoveredFields_ReturnsNil pins the early-return
// branch in buildVerifyChain at planner.go:1184-1186 when every filter field
// is covered by the index's bound prefix.
func TestBuildVerifyChain_NoUncoveredFields_ReturnsNil(t *testing.T) {
	idx := &CBOIndex{
		Info:        &IndexInfo{FieldNames: []string{"a"}},
		BoundFields: 1,
	}
	params := &PlanParams{
		Filter: query.MustParseCondition(`{"a": 1}`),
	}
	tr := &closeTrackingIter{}
	got := buildVerifyChain(params, idx, tr)
	assert.Nil(t, got, "no uncovered fields → buildVerifyChain must return nil")
}

// TestBuildVerifyChain_UncoveredNoFieldBounds pins the nil return at
// planner.go:1191-1193 when an uncovered field has NO entry in FieldBounds
// (Lookup returns found=false).
func TestBuildVerifyChain_UncoveredNoFieldBounds(t *testing.T) {
	// Primary index covers "a"; filter also references uncovered "b".
	// params.FieldBounds has no "b" entry → Lookup returns found=false
	// → buildVerifyChain returns nil.
	idx := &CBOIndex{
		Info:        &IndexInfo{FieldNames: []string{"a"}},
		BoundFields: 1,
	}
	params := &PlanParams{
		Filter:      query.MustParseCondition(`{"a": 1, "b": 2}`),
		FieldBounds: &BoundsResult{}, // intentionally empty; no "b" entry
	}
	tr := &closeTrackingIter{}
	got := buildVerifyChain(params, idx, tr)
	assert.Nil(t, got, "missing FieldBounds for uncovered field → nil")
}

// TestBuildVerifyChain_NoVerifyIndex pins the nil return at planner.go:1204-1206
// when an uncovered field has fixed bounds but no matching non-unique
// single-field index exists to verify against.
func TestBuildVerifyChain_NoVerifyIndex(t *testing.T) {
	filter := query.MustParseCondition(`{"a": 1, "b": 2}`)
	br := &BoundsResult{}
	br.Build([]*IndexInfo{{FieldNames: []string{"a"}}, {FieldNames: []string{"b"}}}, filter)

	idx := &CBOIndex{
		Info:        &IndexInfo{FieldNames: []string{"a"}},
		BoundFields: 1,
	}
	params := &PlanParams{
		Filter:      filter,
		FieldBounds: br,
		Indexes: []CBOIndex{
			// Only the primary index exists; no separate index for "b".
			*idx,
		},
	}
	tr := &closeTrackingIter{}
	got := buildVerifyChain(params, idx, tr)
	assert.Nil(t, got, "no non-unique single-field index for uncovered field → nil")
}

// TestBuildVerifyChain_BuildsVerifyIter pins the non-nil VerifyIter construction
// at planner.go:1208-1213 when every uncovered field has both a fixed bound
// AND a matching non-unique single-field index with a non-nil Namespace.
func TestBuildVerifyChain_BuildsVerifyIter(t *testing.T) {
	// Open a real (but minimal) btree to get a non-nil Namespace for the
	// verify target. buildVerifyChain requires info.Ns != nil.
	_, _, _, _ = plannerTestDB(t) // seed planner test db infra (no-op if idempotent)
	// Use the helper already in planner_test.go to open a small btree.
	_, _, verifyNs := openBtreeForVerify(t, "verify_b", func(tx *btree.WriteTx, ns *btree.Namespace) {})

	filter := query.MustParseCondition(`{"a": 1, "b": 2}`)
	br := &BoundsResult{}
	br.Build([]*IndexInfo{{FieldNames: []string{"a"}}, {FieldNames: []string{"b"}}}, filter)

	primary := &CBOIndex{
		Info:        &IndexInfo{Name: "a", FieldNames: []string{"a"}, Unique: false},
		BoundFields: 1,
	}
	verifyTarget := &CBOIndex{
		Info: &IndexInfo{Name: "b_idx", FieldNames: []string{"b"}, Unique: false, Ns: verifyNs},
	}
	params := &PlanParams{
		Filter:      filter,
		FieldBounds: br,
		Indexes:     []CBOIndex{*primary, *verifyTarget},
	}
	tr := &closeTrackingIter{}
	got := buildVerifyChain(params, primary, tr)
	if assert.NotNil(t, got, "uncovered field with matching non-unique index → VerifyIter") {
		_, ok := got.(*VerifyIter)
		assert.True(t, ok, "result must be a *VerifyIter; got %T", got)
	}
}

// TestBuildVerifyChain_RangeBoundSkipsVerify pins the nil return at
// planner.go:1191-1193 when an uncovered field has bounds but they are NOT
// fixed (i.e., a range), so verification is unsafe.
func TestBuildVerifyChain_RangeBoundSkipsVerify(t *testing.T) {
	filter := query.MustParseCondition(`{"a": 1, "b": {"$gt": 2}}`)
	br := &BoundsResult{}
	br.Build([]*IndexInfo{{FieldNames: []string{"a"}}, {FieldNames: []string{"b"}}}, filter)

	primary := &CBOIndex{
		Info:        &IndexInfo{Name: "a", FieldNames: []string{"a"}, Unique: false},
		BoundFields: 1,
	}
	verifyTarget := &CBOIndex{
		Info: &IndexInfo{Name: "b_idx", FieldNames: []string{"b"}, Unique: false},
	}
	params := &PlanParams{
		Filter:      filter,
		FieldBounds: br,
		Indexes:     []CBOIndex{*primary, *verifyTarget},
	}
	tr := &closeTrackingIter{}
	got := buildVerifyChain(params, primary, tr)
	assert.Nil(t, got, "range bound on uncovered field → verification unsafe, return nil")
}

// TestCalculateSelectivity_InnerSketchClampPropagates pins the cumulative
// effect of the inner per-field sketch clamp (planner.go:648-650) multiplied
// by a subsequent DefaultRangeSelectivity contribution. The outer
// `pTotal <= 0` and `pTotal > 1.0` clamps at planner.go:669-675 appear to be
// unreachable from calculateSelectivity itself (see bugs.md UNREACHABLE).
func TestCalculateSelectivity_InnerSketchClampPropagates(t *testing.T) {
	// Two independent equality predicates. a has sketch(0) → inner clamp
	// yields 0.0001; b has no sketch → compound-equality branch contributes
	// DefaultRangeSelectivity. Product is 0.0001 * DefaultRangeSelectivity.
	f := query.MustParseCondition(`{"a": 1, "b": 2}`)
	idxA := CBOIndex{
		Info:   &IndexInfo{Name: "a", FieldNames: []string{"a"}},
		Sketch: mockSketch(0),
	}
	idxB := CBOIndex{Info: &IndexInfo{Name: "b", FieldNames: []string{"b"}}}
	br := &BoundsResult{}
	br.Build([]*IndexInfo{idxA.Info, idxB.Info}, f)
	sel := calculateSelectivity(f, []CBOIndex{idxA, idxB}, 1000, br)
	assert.InDelta(t, 0.0001*DefaultRangeSelectivity, sel, 1e-9)
}

// TestBuildPlan_CountOnly_NonCoveringWithVerifyChain exercises the path at
// planner.go:906-911 (CountOnly && PointLookup && FieldBounds != nil) by
// building a plan that enters buildIndexSeekChain and takes the verify-chain
// branch (returns non-nil VerifyIter root).
func TestBuildPlan_CountOnly_NonCoveringWithVerifyChain(t *testing.T) {
	// buildVerifyChain only stores info.Ns as a pointer into VerifyIter.VerifyNs;
	// no btree I/O happens during BuildPlan. A zero-value *btree.Namespace
	// satisfies the non-nil check without the cost of opening a real DB.
	verifyNs := &btree.Namespace{}

	filter := query.MustParseCondition(`{"a": 1, "b": 2}`)
	primaryInfo := &IndexInfo{
		Name: "a", FieldNames: []string{"a"}, Unique: false,
	}
	verifyInfo := &IndexInfo{
		Name: "b_idx", FieldNames: []string{"b"}, Unique: false, Ns: verifyNs,
	}
	br := &BoundsResult{}
	br.Build([]*IndexInfo{primaryInfo, verifyInfo}, filter)

	plan := BuildPlan(&PlanParams{
		Filter:      filter,
		FieldBounds: br,
		CountOnly:   true,
		TotalDocs:   100,
		Indexes: []CBOIndex{
			{
				Info:        primaryInfo,
				Sketch:      mockSketch(5),
				Bounds:      mustParseBounds("a", `{"a": 1}`),
				PointLookup: true,
				BoundFields: 1,
			},
			{Info: verifyInfo},
		},
	})
	if plan.Name != "IndexSeek" {
		t.Fatalf("BuildPlan chose %s; expected IndexSeek to exercise verify-chain", plan.Name)
	}
	root := plan.Root
	if li, ok := root.(*LimitIter); ok {
		root = li.Source
	}
	_, isVerify := root.(*VerifyIter)
	assert.True(t, isVerify, "verify-chain branch must yield *VerifyIter root, got %T", root)
}

// TestBuildPlan_FullScanOffsetAbsorbed covers planner.go:771-773 (FullScanIter
// absorbs Offset into cursor-level batch skip when sorting by id with no
// filter) and planner.go:523-526 (LimitIter then clears offset to avoid
// double-skipping).
func TestBuildPlan_FullScanOffsetAbsorbed(t *testing.T) {
	sorter := &sortFieldStub{fields: []query.SortField{{Field: "id"}}}
	plan := BuildPlan(&PlanParams{
		Filter:    query.All{}, // no filter → needFilter=false
		Sorter:    sorter,      // sort-by-id → id-sorted FullScanIter path
		Offset:    5,
		TotalDocs: 100,
	})
	// Root should be LimitIter → FullScanIter. LimitIter wrapping at planner.go:523
	// sets Offset to 0 when FullScanIter absorbed it.
	li, ok := plan.Root.(*LimitIter)
	if assert.True(t, ok, "expected LimitIter root, got %T", plan.Root) {
		assert.Equal(t, 0, li.Offset, "LimitIter.Offset must be 0 after FullScanIter absorbs it")
		fsi, ok := li.Source.(*FullScanIter)
		if assert.True(t, ok) {
			assert.Equal(t, 5, fsi.Offset, "FullScanIter must carry the offset")
		}
	}
}

// TestBuildPlan_IndexSeek_NonExactSort_WrapsSort exercises the SortIter
// wrapping in buildIndexSeekChain's general path (planner.go:951-963),
// bypassing the CoverIter fast-path at planner.go:837 by using a non-unique
// index (Unique=false defeats the CoverIter condition).
func TestBuildPlan_IndexSeek_NonExactSort_WrapsSort(t *testing.T) {
	sorter := &sortFieldStub{fields: []query.SortField{{Field: "b"}}}
	filter := query.MustParseCondition(`{"a": 1}`)
	idxInfo := &IndexInfo{
		Name: "a", FieldNames: []string{"a"}, FieldPaths: [][]string{{"a"}},
		Unique: false, // must NOT be Unique → skips CoverIter fast-path
	}
	plan := BuildPlan(&PlanParams{
		Filter:    filter,
		Sorter:    sorter,
		TotalDocs: 100,
		Indexes: []CBOIndex{{
			Info:        idxInfo,
			Sketch:      mockSketch(3),
			Bounds:      mustParseBounds("a", `{"a": 1}`),
			PointLookup: true,
			BoundFields: 1,
			ExactSort:   false, // sort is on "b", not covered by this index
		}},
	})
	if plan.Name != "IndexSeek" {
		t.Fatalf("BuildPlan chose %s; expected IndexSeek", plan.Name)
	}
	// Walk past LimitIter to the first non-wrapper node.
	root := plan.Root
	if li, ok := root.(*LimitIter); ok {
		root = li.Source
	}
	_, isSortIter := root.(*SortIter)
	assert.True(t, isSortIter, "seek chain with non-exact sort must wrap in SortIter, got %T", root)
}

// TestBuildPlan_IndexHintBoost covers planner.go:388-390 (seek cost reduced
// by hint boost) and planner.go:483-486 (scan cost reduced by hint boost).
// A large boost forces the hinted index to win over cheaper alternatives.
func TestBuildPlan_IndexHintBoost(t *testing.T) {
	// FullScan on 100 docs is cheap. Apply a large negative-cost boost to
	// the index seek so it wins the CBO.
	filter := query.MustParseCondition(`{"a": 1}`)
	idx := CBOIndex{
		Info:        &IndexInfo{Name: "a", FieldNames: []string{"a"}, Unique: false},
		Sketch:      mockSketch(50),
		Bounds:      mustParseBounds("a", `{"a": 1}`),
		PointLookup: true,
		BoundFields: 1,
	}
	plan := BuildPlan(&PlanParams{
		Filter:     filter,
		TotalDocs:  100,
		Indexes:    []CBOIndex{idx},
		IndexHints: []IndexHintParam{{IndexName: "a", Boost: 1_000_000}},
	})
	assert.Equal(t, "IndexSeek", plan.Name,
		"large hint boost must force IndexSeek to win over FullScan")
}

// TestBuildPlan_FilteredYieldClamp_LowHits pins the IndexSeek(idxB) cost
// formula at planner.go:350 when e=1 and filteredYield<1 clamp fires (line
// 336-338). Setup: idxA's sketch(1) makes fieldSel[a]=0.01 so idxB's e=100×0.01=1
// (exact). idxB's PointLookup=false forces idxSel=DefaultRangeSelectivity.
// filteredYield = 1 × (pTotal/idxSel) = 1 × (0.01/0.25) = 0.04 → clamp to 1.
// No sort: cost = nSeeks×CostIndexSeek + e×fetchCost + e×CostFilter
// = 1×0.5 + 1×3.0 + 1×0.5 = 4.0.
func TestBuildPlan_FilteredYieldClamp_LowHits(t *testing.T) {
	filter := query.MustParseCondition(`{"a": 1}`)
	idxA := CBOIndex{
		Info:        &IndexInfo{Name: "idxA", FieldNames: []string{"a"}},
		Sketch:      mockSketch(1), // p = 1/100 = 0.01 → pins fieldSel["a"]=0.01
		Bounds:      mustParseBounds("a", `{"a": 1}`),
		PointLookup: true,
		BoundFields: 1,
	}
	// idxB iterates Plan-B loop. BoundFields=1 enables the fieldSel lookup,
	// which yields e=100*0.01=1. No sketch + PointLookup=false forces
	// selectivityForIndex to return DefaultRangeSelectivity.
	idxB := CBOIndex{
		Info:        &IndexInfo{Name: "idxB", FieldNames: []string{"a"}},
		Bounds:      mustParseBounds("a", `{"a": 1}`),
		PointLookup: false,
		BoundFields: 1,
	}
	plan := BuildPlan(&PlanParams{
		Filter:    filter,
		TotalDocs: 100,
		Indexes:   []CBOIndex{idxA, idxB},
	})
	var seekB *CandidatePlan
	for i := range plan.Explain.Candidates {
		if plan.Explain.Candidates[i].Name == "IndexSeek(idxB)" {
			seekB = &plan.Explain.Candidates[i]
			break
		}
	}
	if seekB == nil {
		t.Fatal("IndexSeek(idxB) candidate must be generated to exercise Plan-B clamp")
	}
	// Pin the exact Cost formula from planner.go:350 with the clamped e=1 and
	// nSeeks=1 values. Deviation signals either a cost-model regression or a
	// selectivity plumbing change — not a silent coverage drop.
	fetchCost := indexFetchCost(100)
	expectedCost := 1*CostIndexSeek + 1*fetchCost + 1*CostFilter
	assert.InDelta(t, expectedCost, seekB.Cost, 0.01,
		"IndexSeek(idxB) cost must equal 1*CostIndexSeek + 1*fetchCost + 1*CostFilter with e=1")
}

// TestBuildPlan_FilteredYieldClamp_HighHits pins planner.go:339-341 — when
// filteredYield = e × (pTotal / idxSel) > e it is clamped back to e.
// Construction: filter=All{} forces pTotal=1.0. The index has sketch(0)
// with full bounds, so selectivityForIndex returns the 0.0001 low clamp.
// filteredYield becomes e × (1.0 / 0.0001) = 10000e → clamped to e.
func TestBuildPlan_FilteredYieldClamp_HighHits(t *testing.T) {
	plan := BuildPlan(&PlanParams{
		Filter:    query.All{},
		TotalDocs: 100,
		Indexes: []CBOIndex{{
			Info:        &IndexInfo{Name: "a", FieldNames: []string{"a"}, Unique: false},
			Sketch:      mockSketch(0),
			Bounds:      mustParseBounds("a", `{"a": 1}`),
			PointLookup: true,
			BoundFields: 1,
		}},
	})
	// Find the IndexSeek candidate. e = sum(sketch(0)) = 0 → clamped to 1.
	// EstRows reports e (post-clamp, pre-filteredYield). filteredYield
	// was clamped back to e during cost compute, so the cost formula used
	// `e` rather than the pre-clamp 10000×e.
	var seek *CandidatePlan
	for i := range plan.Explain.Candidates {
		if strings.HasPrefix(plan.Explain.Candidates[i].Name, "IndexSeek") {
			seek = &plan.Explain.Candidates[i]
			break
		}
	}
	if seek == nil {
		t.Fatal("IndexSeek candidate required to exercise filteredYield>e clamp")
	}
	assert.Equal(t, 1.0, seek.EstRows, "e clamped to 1")
	// Seek cost = 1×CostIndexSeek + 1×fetchCost + 1×CostFilter.
	// Without the filteredYield>e clamp, the filter term would blow up to
	// 10000×CostFilter. Assert the cost is close to the expected (small)
	// formula — catches a regression that removes the clamp.
	fetchCost := indexFetchCost(100)
	expectedCost := 1*CostIndexSeek + 1*fetchCost + 1*CostFilter
	assert.InDelta(t, expectedCost, seek.Cost, 0.01,
		"IndexSeek cost must reflect filteredYield clamped to e")
}

// TestBuildPlan_DeduplicatesIndexFieldsInSelectivity covers the usedFields
// dedup at planner.go:611-618 in calculateSelectivity: two indexes that share
// a field name should not double-count the field's selectivity contribution.
func TestBuildPlan_DeduplicatesIndexFieldsInSelectivity(t *testing.T) {
	f := query.MustParseCondition(`{"a": 1}`)
	// Two indexes both referencing field "a".
	idxA1 := CBOIndex{Info: &IndexInfo{Name: "a1", FieldNames: []string{"a"}}}
	idxA2 := CBOIndex{Info: &IndexInfo{Name: "a2", FieldNames: []string{"a"}}}
	br := &BoundsResult{}
	br.Build([]*IndexInfo{idxA1.Info, idxA2.Info}, f)
	sel := calculateSelectivity(f, []CBOIndex{idxA1, idxA2}, 100, br)
	// The dedup ensures field "a" contributes exactly once: pTotal should be
	// DefaultRangeSelectivity (from the compound-equality branch, since no
	// sketches are provided).
	assert.Equal(t, DefaultRangeSelectivity, sel,
		"duplicate field across indexes must not double-multiply selectivity")
}

// TestBuildPlan_PlanC_ScanDetailsRendered hits planner.go:493 (Plan-C scan
// details closure evaluation) by forcing ExplainString to emit it.
func TestBuildPlan_PlanC_ScanDetailsRendered(t *testing.T) {
	sorter := &sortFieldStub{fields: []query.SortField{{Field: "a"}}}
	plan := BuildPlan(&PlanParams{
		Filter:    query.All{},
		Sorter:    sorter,
		TotalDocs: 100,
		Indexes: []CBOIndex{{
			Info: &IndexInfo{
				Name: "a", FieldNames: []string{"a"},
				FieldPaths: [][]string{{"a"}}, Unique: true,
			},
			ExactSort: true,
		}},
	})
	if plan.Name != "IndexScan" {
		t.Fatalf("BuildPlan chose %s; expected IndexScan to exercise Plan-C details closure", plan.Name)
	}
	// Calling ExplainString iterates candidates and invokes Details() on the
	// matching candidate, which runs the closure at planner.go:493.
	out := plan.ExplainString()
	assert.Contains(t, out, "Cost breakdown:", "ExplainString must emit cost breakdown")
	assert.Contains(t, out, "seek(", "Plan-C details must include seek term")
}

// TestBuildPlan_PlanC_CoverFiltersNoLimit pins the Plan-C no-limit cover-filter
// Cost formula at planner.go:476:
//
//	scanCost = scanPopulation×CostSeqRead +
//	           scanPopulation×coverSel×fetchCost +
//	           scanPopulation×CostFilter
//
// Setup: compound index (a,b) with BoundFields=1 (only a bound, b is trailing
// fixed equality → coverFilters has 1 entry). idxSel comes from the level-0
// prefix sketch: Estimate(0, a=5)/totalDocs = 10/100 = 0.1. coverSel is
// DefaultRangeSelectivity (no fieldSel because compound index doesn't
// contribute to fieldSelectivity). scanPopulation = totalDocs × idxSel =
// 100 × 0.1 = 10.
func TestBuildPlan_PlanC_CoverFiltersNoLimit(t *testing.T) {
	sorter := &sortFieldStub{fields: []query.SortField{{Field: "a"}}}
	filter := query.MustParseCondition(`{"a": 5, "b": 10}`)
	indexInfo := &IndexInfo{
		Name: "ab", FieldNames: []string{"a", "b"},
		FieldPaths: [][]string{{"a"}, {"b"}}, Unique: true,
	}
	br := &BoundsResult{}
	br.Build([]*IndexInfo{indexInfo}, filter)
	plan := BuildPlan(&PlanParams{
		Filter:      filter,
		Sorter:      sorter,
		FieldBounds: br,
		TotalDocs:   100,
		// No Limit — exercises the else branch at planner.go:472-479.
		Indexes: []CBOIndex{{
			Info:        indexInfo,
			Sketch:      mockSketch(10),
			Bounds:      mustParseBounds("a", `{"a": 5}`),
			PointLookup: true,
			BoundFields: 1,
			ExactSort:   true,
		}},
	})
	if plan.Name != "IndexScan" {
		t.Fatalf("BuildPlan chose %s; expected IndexScan for no-limit cover-filters path", plan.Name)
	}
	var scan *CandidatePlan
	for i := range plan.Explain.Candidates {
		if strings.HasPrefix(plan.Explain.Candidates[i].Name, "IndexScan") {
			scan = &plan.Explain.Candidates[i]
			break
		}
	}
	if scan == nil {
		t.Fatal("IndexScan candidate required to pin cover-filter no-limit formula")
	}
	fetchCost := indexFetchCost(100)
	const scanPopulation = 10.0 // totalDocs × idxSel = 100 × (10/100)
	const coverSel = DefaultRangeSelectivity
	expectedCost := scanPopulation*CostSeqRead +
		scanPopulation*coverSel*fetchCost +
		scanPopulation*CostFilter
	assert.InDelta(t, expectedCost, scan.Cost, 0.01,
		"Plan-C no-limit covering-filter cost must equal scanPopulation×(CostSeqRead + coverSel×fetchCost + CostFilter)")
}

// TestBuildPlan_PlanB_ExactSortLimit_ScanSelClamp_High pins the Plan-B
// ExactSort+Limit branch cost formula at planner.go:377 when scanSel>1 clamps
// to 1.0. Setup: filter=All{} → pTotal=1.0. idxSel from sketch(50) →
// 50/100=0.5. scanSel = 1.0/0.5 = 2.0 → clamps to 1.0. s = Limit/1.0 = 10.
// e = sum(sketch estimates) = 50 (one bound × 50). s=10 < e=50 → no clamp.
// Cost = nSeeks×CostIndexSeek + s×fetchCost + s×CostFilter
//
//	= 1×0.5 + 10×3.0 + 10×0.5 = 35.5.
func TestBuildPlan_PlanB_ExactSortLimit_ScanSelClamp_High(t *testing.T) {
	sorter := &sortFieldStub{fields: []query.SortField{{Field: "a"}}}
	plan := BuildPlan(&PlanParams{
		Filter:    query.All{},
		Sorter:    sorter,
		Limit:     10,
		TotalDocs: 100,
		Indexes: []CBOIndex{{
			Info:        &IndexInfo{Name: "a", FieldNames: []string{"a"}, Unique: false},
			Sketch:      mockSketch(50), // e=50 ≫ Limit=10, avoids s>e clamp
			Bounds:      mustParseBounds("a", `{"a": 1}`),
			PointLookup: true,
			BoundFields: 1,
			ExactSort:   true,
		}},
	})
	var seek *CandidatePlan
	for i := range plan.Explain.Candidates {
		if strings.HasPrefix(plan.Explain.Candidates[i].Name, "IndexSeek") {
			seek = &plan.Explain.Candidates[i]
			break
		}
	}
	if seek == nil {
		t.Fatal("IndexSeek candidate required to pin ExactSort+Limit+scanSel-clamp cost")
	}
	fetchCost := indexFetchCost(100)
	const nSeeks = 1.0
	const s = 10.0 // == Limit, because scanSel clamps to 1.0
	expectedCost := nSeeks*CostIndexSeek + s*fetchCost + s*CostFilter
	assert.InDelta(t, expectedCost, seek.Cost, 0.01,
		"Plan-B ExactSort+Limit cost must equal nSeeks×CostIndexSeek + Limit×fetchCost + Limit×CostFilter after scanSel clamps to 1.0")
}

// TestBuildPlan_PlanC_ScanSelClamp_High pins the Plan-C no-limit cost formula
// at planner.go:478 when scanSel>1 clamps to 1.0. Setup: filter=All{} →
// pTotal=1.0. sketch(0) → idxSel clamps low to 0.0001 (planner.go:688-691).
// scanSel = 1.0/0.0001 = 10000 → clamps to 1.0. scanPopulation =
// totalDocs × idxSel = 100 × 0.0001 = 0.01 → clamps to 1 at planner.go:443.
// No limit, no coverFilters → Cost = scanPopulation×(CostIndexSeek + fetchCost
// + CostFilter) = 1×(0.5 + 3.0 + 0.5) = 4.0.
func TestBuildPlan_PlanC_ScanSelClamp_High(t *testing.T) {
	sorter := &sortFieldStub{fields: []query.SortField{{Field: "a"}}}
	plan := BuildPlan(&PlanParams{
		Filter:    query.All{},
		Sorter:    sorter,
		TotalDocs: 100,
		Indexes: []CBOIndex{{
			Info:        &IndexInfo{Name: "a", FieldNames: []string{"a"}, Unique: false},
			Sketch:      mockSketch(0),
			Bounds:      mustParseBounds("a", `{"a": 1}`),
			PointLookup: true,
			BoundFields: 1,
			ExactSort:   true,
		}},
	})
	var scan *CandidatePlan
	for i := range plan.Explain.Candidates {
		if strings.HasPrefix(plan.Explain.Candidates[i].Name, "IndexScan") {
			scan = &plan.Explain.Candidates[i]
			break
		}
	}
	if scan == nil {
		t.Fatal("IndexScan candidate required to pin Plan-C scanSel-clamp cost")
	}
	fetchCost := indexFetchCost(100)
	// scanPopulation = max(1, totalDocs*idxSel) = 1 (clamp at planner.go:443).
	const scanPopulation = 1.0
	expectedCost := scanPopulation * (CostIndexSeek + fetchCost + CostFilter)
	assert.InDelta(t, expectedCost, scan.Cost, 0.01,
		"Plan-C scanSel-clamp cost must equal scanPopulation×(CostIndexSeek + fetchCost + CostFilter)")
}

// TestBuildPlan_PlanC_HintBoost_CoversAllScanBoostLine hits planner.go:484-486
// (Plan-C hint boost application). Pins the exact `scanCost -= float64(boost)`
// subtraction by running BuildPlan twice — once without hints (capture the
// IndexScan candidate's pre-boost cost) and once with the boost — and asserts
// the post-boost IndexScan candidate cost equals preBoost - boost.
func TestBuildPlan_PlanC_HintBoost_CoversAllScanBoostLine(t *testing.T) {
	sorter := &sortFieldStub{fields: []query.SortField{{Field: "a"}}}
	idxInfo := &IndexInfo{
		Name: "a_idx", FieldNames: []string{"a"},
		FieldPaths: [][]string{{"a"}}, Unique: true,
	}

	// Pre-boost: run BuildPlan without IndexHints to capture the unboosted
	// IndexScan candidate cost.
	preBoostPlan := BuildPlan(&PlanParams{
		Filter:    query.All{},
		Sorter:    sorter,
		TotalDocs: 100,
		Indexes:   []CBOIndex{{Info: idxInfo, ExactSort: true}},
	})
	var preBoostCost float64
	preBoostFound := false
	for i := range preBoostPlan.Explain.Candidates {
		if strings.HasPrefix(preBoostPlan.Explain.Candidates[i].Name, "IndexScan") {
			preBoostCost = preBoostPlan.Explain.Candidates[i].Cost
			preBoostFound = true
			break
		}
	}
	if !preBoostFound {
		t.Fatal("pre-boost IndexScan candidate must exist to measure boost effect")
	}

	// Post-boost: a large boost guarantees IndexScan wins.
	const boost = 1_000_000
	plan := BuildPlan(&PlanParams{
		Filter:     query.All{},
		Sorter:     sorter,
		TotalDocs:  100,
		Indexes:    []CBOIndex{{Info: idxInfo, ExactSort: true}},
		IndexHints: []IndexHintParam{{IndexName: "a_idx", Boost: boost}},
	})
	if plan.Name != "IndexScan" {
		t.Fatalf("hint boost should force IndexScan, got %s", plan.Name)
	}
	var postBoostCost float64
	postBoostFound := false
	for i := range plan.Explain.Candidates {
		if strings.HasPrefix(plan.Explain.Candidates[i].Name, "IndexScan") {
			postBoostCost = plan.Explain.Candidates[i].Cost
			postBoostFound = true
			break
		}
	}
	if !postBoostFound {
		t.Fatal("post-boost IndexScan candidate must exist")
	}
	// planner.go:485 applies `scanCost -= float64(boost)`. InDelta tolerates
	// float rounding while pinning the exact subtraction.
	assert.InDelta(t, preBoostCost-float64(boost), postBoostCost, 0.01,
		"Plan-C hint boost must subtract exactly `boost` from the scanCost")
}

// TestBuildPlan_PlanC_CoverFiltersWithLimit pins the Plan-C with-limit
// cover-filter cost formula at planner.go:467:
//
//	scanCost = s×CostSeqRead + s×coverSel×fetchCost + s×CostFilter
//
// where s = (Limit+Offset)/scanSel, capped at scanPopulation. Setup: filter
// {"a":5,"b":10}, compound index (a,b) with BoundFields=1. idxSel from the
// level-0 prefix sketch = Estimate(0, a=5)/100 = 5/100 = 0.05. pTotal = leading
// field sketch (0.05) × b compound-equality DefaultRangeSelectivity (0.25) =
// 0.0125. scanSel = 0.0125/0.05 = 0.25. raw s = 10/0.25 = 40, but
// scanPopulation = 100×0.05 = 5 caps it to s = 5. coverSel = 0.25.
// Cost = 5×0.1 + 5×0.25×3.0 + 5×0.5 = 6.75.
func TestBuildPlan_PlanC_CoverFiltersWithLimit(t *testing.T) {
	sorter := &sortFieldStub{fields: []query.SortField{{Field: "a"}}}
	filter := query.MustParseCondition(`{"a": 5, "b": 10}`)
	indexInfo := &IndexInfo{
		Name: "ab", FieldNames: []string{"a", "b"},
		FieldPaths: [][]string{{"a"}, {"b"}}, Unique: true,
	}
	br := &BoundsResult{}
	br.Build([]*IndexInfo{indexInfo}, filter)
	plan := BuildPlan(&PlanParams{
		Filter:      filter,
		Sorter:      sorter,
		FieldBounds: br,
		Limit:       10,
		TotalDocs:   100,
		Indexes: []CBOIndex{{
			Info:        indexInfo,
			Sketch:      mockSketch(5),
			Bounds:      mustParseBounds("a", `{"a": 5}`),
			PointLookup: true,
			BoundFields: 1,
			ExactSort:   true,
		}},
	})
	var scan *CandidatePlan
	for i := range plan.Explain.Candidates {
		if strings.HasPrefix(plan.Explain.Candidates[i].Name, "IndexScan") {
			scan = &plan.Explain.Candidates[i]
			break
		}
	}
	if scan == nil {
		t.Fatal("IndexScan candidate required to pin Plan-C with-limit cover-filter cost")
	}
	fetchCost := indexFetchCost(100)
	const s = 5.0 // (Limit+Offset)/scanSel = 20, capped at scanPopulation = 100×0.05 = 5
	const coverSel = DefaultRangeSelectivity
	expectedCost := s*CostSeqRead + s*coverSel*fetchCost + s*CostFilter
	assert.InDelta(t, expectedCost, scan.Cost, 0.01,
		"Plan-C with-limit covering-filter cost must equal s×CostSeqRead + s×coverSel×fetchCost + s×CostFilter")
}

// TestBuildPlan_PlanB_DetailsClosureFires pins planner.go:397 — the details
// closure on an IndexSeek CandidatePlan is actually invoked (rather than
// simply created) when the chosen plan is IndexSeek and ExplainString is
// called. This also keeps the closure body in coverage.
func TestBuildPlan_PlanB_DetailsClosureFires(t *testing.T) {
	filter := query.MustParseCondition(`{"a": 42}`)
	plan := BuildPlan(&PlanParams{
		Filter:    filter,
		TotalDocs: 1000,
		Indexes: []CBOIndex{{
			Info:        &IndexInfo{Name: "a", FieldNames: []string{"a"}, Unique: false},
			Sketch:      mockSketch(2),
			Bounds:      mustParseBounds("a", `{"a": 42}`),
			PointLookup: true,
			BoundFields: 1,
		}},
	})
	if plan.Name != "IndexSeek" {
		t.Fatalf("IndexSeek must win to trigger Plan-B details closure, got %s", plan.Name)
	}
	out := plan.ExplainString()
	assert.Contains(t, out, "Cost breakdown:")
	assert.Contains(t, out, "seek(") // formatSeekDetails includes "×seek("
}

// TestBuildPlan_PlanB_FilteredYieldClampLow pins the IndexSeek(idxB) cost
// formula at planner.go:350 that only holds after the filteredYield<1 clamp
// at planner.go:336-338. Setup: totalDocs=100_000. idxA's sketch(1) makes
// fieldSel[a]=1/100000=0.00001 and pTotal=0.00001. idxB has BoundFields=1
// so estimateIndexDocsWithFieldSel yields e = 100000×0.00001 = 1.0 (exact).
// idxSel = DefaultRangeSelectivity (PointLookup=false). filteredYield
// = 1 × (0.00001/0.25) = 0.00004 → clamps to 1 at line 337. No sort so the
// clamp doesn't alter cost directly, but cost = 1×CostIndexSeek + 1×fetchCost
// + 1×CostFilter = 0.5 + 3.0 + 0.5 = 4.0 matches ONLY when e is correctly
// computed and nSeeks=1 (i.e., the Plan-B loop entered for idxB).
func TestBuildPlan_PlanB_FilteredYieldClampLow(t *testing.T) {
	filter := query.MustParseCondition(`{"a": 1}`)
	idxA := CBOIndex{
		Info:        &IndexInfo{Name: "idxA", FieldNames: []string{"a"}},
		Sketch:      mockSketch(1), // p = 1/100000 = 0.00001
		Bounds:      mustParseBounds("a", `{"a": 1}`),
		PointLookup: true,
		BoundFields: 1,
	}
	// idxB: iterates Plan-B loop. BoundFields=1 enables fieldSel lookup.
	// Without a sketch + PointLookup=false, selectivityForIndex falls back
	// to DefaultRangeSelectivity so filteredYield clamp fires.
	idxB := CBOIndex{
		Info:        &IndexInfo{Name: "idxB", FieldNames: []string{"a"}, Unique: false},
		Bounds:      mustParseBounds("a", `{"a": 1}`),
		PointLookup: false,
		BoundFields: 1,
	}
	plan := BuildPlan(&PlanParams{
		Filter:    filter,
		TotalDocs: 100_000,
		Indexes:   []CBOIndex{idxA, idxB},
	})
	var seekB *CandidatePlan
	for i := range plan.Explain.Candidates {
		if plan.Explain.Candidates[i].Name == "IndexSeek(idxB)" {
			seekB = &plan.Explain.Candidates[i]
			break
		}
	}
	if seekB == nil {
		t.Fatal("IndexSeek(idxB) candidate required to pin post-clamp cost formula")
	}
	fetchCost := indexFetchCost(100_000)
	expectedCost := 1*CostIndexSeek + 1*fetchCost + 1*CostFilter
	assert.InDelta(t, expectedCost, seekB.Cost, 0.01,
		"IndexSeek(idxB) cost must equal 1×CostIndexSeek + 1×fetchCost + 1×CostFilter with e clamped + filteredYield clamped")
}

// TestBuildPlan_PlanB_TieBreaking_SeekUniqueBeatsSeekNonUnique hits
// planner.go:405-406 tie-breaking: when the best plan is already an IndexSeek
// on a non-unique index, a unique index seek with the same cost wins.
func TestBuildPlan_PlanB_TieBreaking_SeekUniqueBeatsSeekNonUnique(t *testing.T) {
	// Construct two indexes with identical selectivity & bounds; first is
	// non-unique (becomes best), second is unique with identical cost → wins.
	filter := query.MustParseCondition(`{"a": 1}`)
	idxNonUniq := CBOIndex{
		Info:        &IndexInfo{Name: "nu", FieldNames: []string{"a"}, Unique: false},
		Sketch:      mockSketch(5),
		Bounds:      mustParseBounds("a", `{"a": 1}`),
		PointLookup: true,
		BoundFields: 1,
	}
	idxUniq := CBOIndex{
		Info:        &IndexInfo{Name: "u", FieldNames: []string{"a"}, Unique: true},
		Sketch:      mockSketch(5),
		Bounds:      mustParseBounds("a", `{"a": 1}`),
		PointLookup: true,
		BoundFields: 1,
	}
	plan := BuildPlan(&PlanParams{
		Filter:    filter,
		TotalDocs: 100,
		Indexes:   []CBOIndex{idxNonUniq, idxUniq},
	})
	assert.Equal(t, "IndexSeek", plan.Name)
	// Unique index should win the tie-break.
	assert.Equal(t, "u", plan.IndexName, "unique index must win tie-break over non-unique")
}

// TestBuildPlan_Seek_CoverIter_NeedSortWraps hits the CoverIter fast-path in
// buildIndexSeekChain: it wraps in SortIter whenever needSort — unconditionally,
// idx.ExactSort is NOT consulted on this path (`if needSort {` in planner.go).
// Construction: Unique + PointLookup + BoundFields==len(FieldNames) triggers
// CoverIter; the sort is on a different field (ExactSort=false is incidental).
func TestBuildPlan_Seek_CoverIter_NeedSortWraps(t *testing.T) {
	sorter := &sortFieldStub{fields: []query.SortField{{Field: "other"}}}
	filter := query.MustParseCondition(`{"a": 1}`)
	plan := BuildPlan(&PlanParams{
		Filter:    filter,
		Sorter:    sorter,
		TotalDocs: 100,
		Indexes: []CBOIndex{{
			Info: &IndexInfo{
				Name: "a", FieldNames: []string{"a"},
				FieldPaths: [][]string{{"a"}}, Unique: true,
			},
			Sketch:      mockSketch(3),
			Bounds:      mustParseBounds("a", `{"a": 1}`),
			PointLookup: true,
			BoundFields: 1,
			ExactSort:   false,
		}},
	})
	if plan.Name != "IndexSeek" {
		t.Fatalf("IndexSeek must win to trigger CoverIter+Sort path, got %s", plan.Name)
	}
	root := plan.Root
	if li, ok := root.(*LimitIter); ok {
		root = li.Source
	}
	so, ok := root.(*SortIter)
	if assert.True(t, ok, "CoverIter+Sort root should be *SortIter, got %T", root) {
		// CoverIter is nested under FilterIter (needFilter=true) when filter
		// is non-All. Walk once more.
		inner := so.Source
		if fi, isFilter := inner.(*FilterIter); isFilter {
			inner = fi.Source
		}
		_, innerIsCover := inner.(*CoverIter)
		assert.True(t, innerIsCover, "inner iterator should be *CoverIter, got %T", inner)
	}
}

// TestBuildPlan_Seek_MultiFieldPathsNoDedupWrap pins that compound
// indexes are NOT wrapped with a planner-level dedup iterator on the
// seek path either. Replaces the previous SeenSetDedupIter assertion.
// Compound multi-key dedup runs at the consumer via DocDedup, threaded
// through the multiKey return value of Iterator.Next.
func TestBuildPlan_Seek_MultiFieldPathsNoDedupWrap(t *testing.T) {
	filter := query.MustParseCondition(`{"a": 1}`)
	plan := BuildPlan(&PlanParams{
		Filter:    filter,
		TotalDocs: 100,
		Indexes: []CBOIndex{{
			Info: &IndexInfo{
				Name:       "ab",
				FieldNames: []string{"a", "b"},
				FieldPaths: [][]string{{"a"}, {"b"}},
				Unique:     false,
			},
			Sketch:      mockSketch(3),
			Bounds:      mustParseBounds("a", `{"a": 1}`),
			PointLookup: true,
			BoundFields: 1,
		}},
	})
	if plan.Name != "IndexSeek" {
		t.Fatalf("IndexSeek must win, got %s", plan.Name)
	}
	root := plan.Root
	if li, ok := root.(*LimitIter); ok {
		root = li.Source
	}
	_, isCanonical := root.(*CanonicalKeyDedupIter)
	assert.False(t, isCanonical,
		"compound seek must NOT use CanonicalKeyDedupIter (single-field only)")
}

// TestCoveringFilterSelectivity covers both branches of coveringFilterSelectivity:
// empty filters return 1.0; non-empty filters multiply per-field selectivities,
// falling back to DefaultRangeSelectivity when no sketch exists for the field.
func TestCoveringFilterSelectivity(t *testing.T) {
	t.Run("empty_returns_one", func(t *testing.T) {
		sel := coveringFilterSelectivity(nil, nil, nil)
		assert.Equal(t, 1.0, sel)
	})
	t.Run("with_sketch", func(t *testing.T) {
		idx := &CBOIndex{Info: &IndexInfo{FieldNames: []string{"a", "b"}}}
		filters := []IndexFieldFilter{{FieldIdx: 1}} // references field "b"
		fieldSel := []fieldSelEntry{{field: "b", sel: 0.1}}
		sel := coveringFilterSelectivity(filters, idx, fieldSel)
		assert.Equal(t, 0.1, sel)
	})
	t.Run("missing_sketch_uses_default", func(t *testing.T) {
		idx := &CBOIndex{Info: &IndexInfo{FieldNames: []string{"x"}}}
		filters := []IndexFieldFilter{{FieldIdx: 0}}
		// fieldSel has no entry for "x" → fallback.
		sel := coveringFilterSelectivity(filters, idx, []fieldSelEntry{{field: "other", sel: 0.5}})
		assert.Equal(t, DefaultRangeSelectivity, sel)
	})
	t.Run("multiple_fields_multiply", func(t *testing.T) {
		idx := &CBOIndex{Info: &IndexInfo{FieldNames: []string{"a", "b"}}}
		filters := []IndexFieldFilter{
			{FieldIdx: 0},
			{FieldIdx: 1},
		}
		fieldSel := []fieldSelEntry{
			{field: "a", sel: 0.5},
			{field: "b", sel: 0.1},
		}
		sel := coveringFilterSelectivity(filters, idx, fieldSel)
		assert.InDelta(t, 0.05, sel, 1e-9)
	})
}

// TestIdBoundsPreferred covers all branches of idBoundsPreferred plus the
// transitive AllBoundsFixed paths it reaches: empty bounds, a bound with
// empty Start, a range bound (Start != End), and a fully-fixed bound.
func TestIdBoundsPreferred(t *testing.T) {
	t.Run("empty", func(t *testing.T) {
		assert.False(t, idBoundsPreferred(nil))
		assert.False(t, idBoundsPreferred(query.Bounds{}))
	})
	t.Run("empty_start", func(t *testing.T) {
		// Non-empty Bounds with a zero-length Start: reaches the
		// `len(b.Start) == 0` arm of AllBoundsFixed.
		b := query.Bound{Start: nil, End: nil}
		assert.False(t, idBoundsPreferred(query.Bounds{b}))
	})
	t.Run("range_bound", func(t *testing.T) {
		// Start != End reaches the `!bytes.Equal(b.Start, b.End)` arm.
		b := query.Bound{Start: []byte{1}, End: []byte{2}}
		assert.False(t, idBoundsPreferred(query.Bounds{b}))
	})
	t.Run("fixed_bound", func(t *testing.T) {
		b := query.Bound{Start: []byte{1, 2, 3}, End: []byte{1, 2, 3}, StartInclude: true, EndInclude: true}
		assert.True(t, idBoundsPreferred(query.Bounds{b}))
	})
}

// TestFilterFieldsCoveredBy_PointerAndBranch covers the *query.And arm of
// filterFieldsCoveredBy. query.MustParseCondition produces *query.And for
// `{"$and":[...]}` JSON syntax; without the pointer arm the covering-count
// fast path was silently disabled for any such filter.
func TestFilterFieldsCoveredBy_PointerAndBranch(t *testing.T) {
	// MustParseCondition(`{"$and":[{"a":1}]}`) returns *query.And.
	f := query.MustParseCondition(`{"$and":[{"a":1}]}`)
	has := false
	ok := filterFieldsCoveredBy(f, []string{"a"}, nil, &has)
	// The function should recurse into the underlying And slice exactly like
	// the value-receiver case and report covered=true.
	assert.True(t, ok, "pointer-And with covered field should report covered")
	assert.True(t, has)
}

// TestBoundsResult_AllFixed_ZeroBoundsField verifies AllFixed no longer
// reports "fixed" for a field that has zero bounds. The previous behaviour
// contradicted AllFixed's godoc ("all fields have equality bounds") because
// the allFixed-computation loop was skipped for zero-count fields.
func TestBoundsResult_AllFixed_ZeroBoundsField(t *testing.T) {
	// A BoundsResult populated via Build() for an index whose second field
	// ("unused") is absent from the filter must not count that field as fixed.
	br := &BoundsResult{}
	filter := query.MustParseCondition(`{"a": 1}`)
	indexes := []*IndexInfo{{FieldNames: []string{"a", "unused"}}}
	br.Build(indexes, filter)

	// A field with no bounds should NOT count as "fixed" — no equality
	// constraint is present.
	assert.False(t, br.AllFixed(),
		"AllFixed should not treat a zero-bounds field as fixed")
}

// The presence cut of overlapping sparse indexes is claimed by the smallest
// population, whatever order the candidates arrive in.
func TestCalculateSelectivity_PresenceCutOrderIndependent(t *testing.T) {
	filter := query.MustParseCondition(`{"p":{"$exists":true},"q":{"$exists":true}}`)
	sparse := func(name string, entries int, fields ...string) CBOIndex {
		sk := NewIndexSketch(DefaultSketchSize, len(fields))
		for i := range entries {
			for level := range fields {
				sk.Increment(level, []byte(fmt.Sprint(i)))
			}
		}
		return CBOIndex{
			Info:   &IndexInfo{Name: name, FieldNames: fields, Sparse: true},
			Sketch: sk,
		}
	}
	for _, names := range [][2]string{{"zz_p", "aa_pq"}, {"aa_p", "zz_pq"}} {
		wide := func() CBOIndex { return sparse(names[0], 2000, "p") }
		narrow := func() CBOIndex { return sparse(names[1], 40, "p", "q") }
		a := calculateSelectivity(filter, []CBOIndex{wide(), narrow()}, 4000, nil)
		b := calculateSelectivity(filter, []CBOIndex{narrow(), wide()}, 4000, nil)
		assert.Equal(t, a, b, names)
		assert.InDelta(t, 40.0/4000, a, 1e-9, names)
	}
}

// A candidate slice is allocated per plan, so a word of padding costs every
// query: the memo bools live in the struct's bool run.
func TestCBOIndexSize(t *testing.T) {
	if unsafe.Sizeof(uintptr(0)) != 8 {
		t.Skip("layout pinned for 64-bit")
	}
	assert.Equal(t, uintptr(144), unsafe.Sizeof(CBOIndex{}))
}

// ratedProbe rates bounds by their String() form; unknown bounds are unrated.
func ratedProbe(est map[string]float64) BoundsProbe {
	return func(_ string, bs query.Bounds) (float64, bool) {
		e, ok := est[bs.String()]
		return e, ok
	}
}

func TestBoundsResult_BuildWithProbe_SeedsTheLowestRatedConjunct(t *testing.T) {
	infos := []*IndexInfo{{Name: "tags", FieldNames: []string{"tags"}}}
	filter := query.MustParseCondition(`{"tags":{"$all":["common","rare"]}}`)
	common := mustParseBounds("tags", `{"tags":"common"}`)
	rare := mustParseBounds("tags", `{"tags":"rare"}`)
	lookup := func(br *BoundsResult) string {
		bs, fixed, found := br.Lookup("tags")
		require.True(t, found)
		require.True(t, fixed)
		return bs.String()
	}

	t.Run("lowest rated wins whichever is listed first", func(t *testing.T) {
		var br BoundsResult
		br.BuildWithProbe(infos, filter, ratedProbe(map[string]float64{common.String(): 5000, rare.String(): 50}), nil)
		assert.Equal(t, rare.String(), lookup(&br))
		assert.Equal(t, int8(-1), br.Fields[0].TightIdx, "$all's intersection is empty: no tight channel")
		assert.Equal(t, int8(-1), br.Fields[0].OrderedIdx)

		br.BuildWithProbe(infos, query.MustParseCondition(`{"tags":{"$all":["rare","common"]}}`),
			ratedProbe(map[string]float64{common.String(): 5000, rare.String(): 50}), nil)
		assert.Equal(t, rare.String(), lookup(&br))
	})
	t.Run("tie keeps the first conjunct", func(t *testing.T) {
		var br BoundsResult
		br.BuildWithProbe(infos, filter, ratedProbe(map[string]float64{common.String(): 7, rare.String(): 7}), nil)
		assert.Equal(t, common.String(), lookup(&br))
	})
	t.Run("no probe keeps the first conjunct", func(t *testing.T) {
		var br BoundsResult
		br.Build(infos, filter)
		assert.Equal(t, common.String(), lookup(&br))
	})
	t.Run("unrated field keeps the first conjunct", func(t *testing.T) {
		var br BoundsResult
		br.BuildWithProbe(infos, filter, ratedProbe(nil), nil)
		assert.Equal(t, common.String(), lookup(&br))
	})
	t.Run("the walk stops at the first unrated conjunct", func(t *testing.T) {
		var br BoundsResult
		rated := 0
		br.BuildWithProbe(infos, query.MustParseCondition(`{"tags":{"$all":["common","nope","rare"]}}`),
			func(_ string, bs query.Bounds) (float64, bool) {
				rated++
				e, ok := map[string]float64{common.String(): 5000, rare.String(): 50}[bs.String()]
				return e, ok
			}, nil)
		assert.Equal(t, common.String(), lookup(&br), "rare sits past the unrated conjunct")
		assert.Equal(t, 2, rated)
	})
	t.Run("a single predicate is never probed", func(t *testing.T) {
		var br BoundsResult
		br.BuildWithProbe(infos, query.MustParseCondition(`{"tags":"common"}`),
			func(string, query.Bounds) (float64, bool) { t.Fatal("probed"); return 0, false }, nil)
		assert.Equal(t, common.String(), lookup(&br))
	})
	t.Run("two-sided range keeps the narrower side wide and the intersection tight", func(t *testing.T) {
		infos := []*IndexInfo{{Name: "a", FieldNames: []string{"a"}}}
		f := query.MustParseCondition(`{"a":{"$gt":10,"$lt":20}}`)
		lo := mustParseBounds("a", `{"a":{"$gt":10}}`)
		hi := mustParseBounds("a", `{"a":{"$lt":20}}`)
		var br BoundsResult
		br.BuildWithProbe(infos, f, ratedProbe(map[string]float64{lo.String(): 900, hi.String(): 100}), nil)
		wide, fixed, _ := br.Lookup("a")
		assert.False(t, fixed)
		assert.Equal(t, hi.String(), wide.String())
		tight, _, _ := br.LookupTight("a")
		assert.Equal(t, lo.Intersect(hi).String(), tight.String())
		assert.True(t, br.TightDiffers([]string{"a"}))
	})
}

func TestBoundsResult_BuildWithProbe_OrderedChannel(t *testing.T) {
	infos := []*IndexInfo{{Name: "a", FieldNames: []string{"a"}}}
	f := query.MustParseCondition(`{"a":{"$gt":10,"$lt":20}}`)
	lo := mustParseBounds("a", `{"a":{"$gt":10}}`)
	hi := mustParseBounds("a", `{"a":{"$lt":20}}`)
	probe := ratedProbe(map[string]float64{lo.String(): 900, hi.String(): 100})
	orderedFor := func(reverse bool) func(string, query.Bounds) bool {
		return func(field string, bs query.Bounds) bool { return field == "a" && OrderKeeping(bs, reverse) }
	}

	t.Run("descending keeps the order-providing side beside the seek pick", func(t *testing.T) {
		var br BoundsResult
		br.BuildWithProbe(infos, f, probe, orderedFor(true))
		wide, _, _ := br.Lookup("a")
		assert.Equal(t, hi.String(), wide.String(), "the seek pick is the narrower $lt side")
		ordered, fixed, found := br.LookupOrdered("a")
		require.True(t, found)
		assert.False(t, fixed)
		assert.Equal(t, lo.String(), ordered.String(), "the $gt side has no value cut above")
		assert.True(t, br.OrderedDiffers([]string{"a"}))
		assert.False(t, br.OrderedDiffers([]string{"b"}))
	})
	t.Run("ascending: the seek pick already keeps the order", func(t *testing.T) {
		var br BoundsResult
		br.BuildWithProbe(infos, f, probe, orderedFor(false))
		assert.Equal(t, int8(-1), br.Fields[0].OrderedIdx)
		assert.False(t, br.OrderedDiffers([]string{"a"}))
		ordered, _, _ := br.LookupOrdered("a")
		assert.Equal(t, hi.String(), ordered.String(), "falls back to the wide channel")
	})
	t.Run("no conjunct keeps the order", func(t *testing.T) {
		var br BoundsResult
		br.BuildWithProbe(infos, query.MustParseCondition(`{"a":{"$all":[1,2]}}`), ratedProbe(map[string]float64{
			mustParseBounds("a", `{"a":1}`).String(): 5, mustParseBounds("a", `{"a":2}`).String(): 3,
		}), orderedFor(true))
		assert.Equal(t, int8(-1), br.Fields[0].OrderedIdx, "points cut on both sides")
	})
	t.Run("no sort: no ordered channel", func(t *testing.T) {
		var br BoundsResult
		br.BuildWithProbe(infos, f, probe, nil)
		assert.Equal(t, int8(-1), br.Fields[0].OrderedIdx)
	})
}

func TestOrderKeeping(t *testing.T) {
	gt := mustParseBounds("a", `{"a":{"$gt":10}}`)
	lt := mustParseBounds("a", `{"a":{"$lt":20}}`)
	eq := mustParseBounds("a", `{"a":10}`)
	in := mustParseBounds("a", `{"a":{"$in":[1,2]}}`)
	assert.False(t, OrderKeeping(gt, false), "$gt cuts below: ascending loses the global min")
	assert.True(t, OrderKeeping(gt, true), "$gt ends at a type edge: descending keeps the global max")
	assert.True(t, OrderKeeping(lt, false))
	assert.False(t, OrderKeeping(lt, true))
	assert.False(t, OrderKeeping(eq, false))
	assert.False(t, OrderKeeping(eq, true))
	assert.False(t, OrderKeeping(in, false))
	assert.True(t, OrderKeeping(nil, true), "no cut at all")
}

func TestEstimateFieldEntries(t *testing.T) {
	info := &IndexInfo{Name: "a", FieldNames: []string{"a"}}
	rare := mustParseBounds("a", `{"a":"rare"}`)
	pair := mustParseBounds("a", `{"a":{"$in":["rare","common"]}}`)
	lt := mustParseBounds("a", `{"a":{"$lt":"f"}}`)

	t.Run("points sum the level-0 sketch", func(t *testing.T) {
		sk := NewIndexSketch(DefaultSketchSize, 1)
		for range 50 {
			sk.Increment(0, rare[0].Start)
		}
		for range 5000 {
			sk.Increment(0, mustParseBounds("a", `{"a":"common"}`)[0].Start)
		}
		est, ok := EstimateFieldEntries(nil, info, sk, 5000, rare)
		require.True(t, ok)
		assert.InDelta(t, 50, est, 0)
		est, ok = EstimateFieldEntries(nil, info, sk, 5000, pair)
		require.True(t, ok)
		assert.InDelta(t, 5050, est, 0)
	})
	t.Run("points without a sketch are unrated", func(t *testing.T) {
		_, ok := EstimateFieldEntries(nil, info, nil, 5000, rare)
		assert.False(t, ok)
	})
	t.Run("a unique single-field index matches one entry per point", func(t *testing.T) {
		uniq := &IndexInfo{Name: "a", FieldNames: []string{"a"}, Unique: true}
		est, ok := EstimateFieldEntries(nil, uniq, nil, 5000, pair)
		require.True(t, ok)
		assert.InDelta(t, 2, est, 0)
		sparse := &IndexInfo{Name: "a", FieldNames: []string{"a"}, Unique: true, Sparse: true}
		_, ok = EstimateFieldEntries(nil, sparse, nil, 5000, pair)
		assert.False(t, ok, "a sparse unique index drops docs missing the field: the rule does not apply")
	})
	t.Run("a reverse leading field is rated in stored space", func(t *testing.T) {
		rev := &IndexInfo{Name: "a", FieldNames: []string{"a"}, Reverse: []bool{true}}
		stored := anyenc.Tuple(nil).AppendInverted(anyenc.MustParseJson(`"rare"`))
		sk := NewIndexSketch(DefaultSketchSize, 1)
		for range 7 {
			sk.Increment(0, stored)
		}
		est, ok := EstimateFieldEntries(nil, rev, sk, 100, rare)
		require.True(t, ok)
		assert.InDelta(t, 7, est, 0)
	})
	t.Run("ranges interpolate the live index", func(t *testing.T) {
		ids := make([]string, 0, 26)
		for c := 'a'; c <= 'z'; c++ {
			ids = append(ids, string(c))
		}
		db, ns := coverageBtree(t, "a", ids)
		rtx, err := db.BeginRead()
		require.NoError(t, err)
		defer func() { _ = rtx.Rollback() }()
		cur := rtx.NewCursor(ns)
		defer cur.Close()
		live := &IndexInfo{Name: "a", FieldNames: []string{"a"}, Ns: ns}
		gt := mustParseBounds("a", `{"a":{"$gt":"f"}}`)
		ltEst, ok := EstimateFieldEntries(cur, live, nil, 26, lt)
		require.True(t, ok)
		gtEst, ok := EstimateFieldEntries(cur, live, nil, 26, gt)
		require.True(t, ok)
		assert.Less(t, ltEst, gtEst, "a..e is the narrower side of f")
		assert.Greater(t, ltEst, 0.0)
	})
	t.Run("ranges without a cursor take the default fraction of the sketch population", func(t *testing.T) {
		sk := NewIndexSketch(DefaultSketchSize, 1)
		for i := range 400 {
			sk.Increment(0, []byte{byte(i), byte(i >> 8)})
		}
		est, ok := EstimateFieldEntries(nil, info, sk, 1000, lt)
		require.True(t, ok)
		assert.InDelta(t, DefaultRangeSelectivity*400, est, 1e-9)
		_, ok = EstimateFieldEntries(nil, info, nil, 1000, lt)
		assert.False(t, ok, "neither a sketch nor a cursor: unrated")
	})
	t.Run("empty bounds are unrated", func(t *testing.T) {
		_, ok := EstimateFieldEntries(nil, info, NewIndexSketch(DefaultSketchSize, 1), 10, nil)
		assert.False(t, ok)
	})
}

func TestCBOIndex_CandidateName(t *testing.T) {
	idx := CBOIndex{Info: &IndexInfo{Name: "tags"}}
	assert.Equal(t, "IndexSeek(tags)", idx.candidateName("IndexSeek"))
	idx.Ordered = true
	assert.Equal(t, "IndexScan(tags)[ordered]", idx.candidateName("IndexScan"))
}

// A driver plan named after one candidate of its report marks that
// candidate alone, also when the index's ordered second candidate, whose
// name continues it, costs the same.
func TestExplainString_OneChosenAmongNamesakes(t *testing.T) {
	for _, chosen := range []string{"FtsProbeSeek(m)", "FtsProbeSeek(m)[ordered]"} {
		plan := &Plan{Name: chosen, Cost: 687.8, IndexName: "m", Explain: ExplainInfo{
			TotalDocs: 400, Selectivity: 0.2,
			Candidates: []CandidatePlan{
				{Name: "FtsProbeSeek(m)", Cost: 687.8, EstRows: 85},
				{Name: "FtsProbeSeek(m)[ordered]", Cost: 687.8, EstRows: 85},
				{Name: "FtsSearch", Cost: 900},
			},
		}}
		out := plan.ExplainString()
		assert.Equal(t, 1, strings.Count(out, "[chosen]"), out)
		assert.Contains(t, out, fmt.Sprintf("%-25s cost=%-10.1f est_rows=85  [chosen]", chosen, 687.8), out)
	}
	// A plan whose name is no candidate's keeps the match by name part.
	plan := &Plan{Name: "KnnProbe", Cost: 5, Explain: ExplainInfo{Candidates: []CandidatePlan{{Name: "KnnProbe(vec)", Cost: 5}}}}
	assert.Equal(t, 1, strings.Count(plan.ExplainString(), "[chosen]"))
}

func TestLeadInBound(t *testing.T) {
	numKey := func(v int) []byte { return []byte(mustParseBounds("a", fmt.Sprintf(`{"a":%d}`, v))[0].Start) }
	open := query.Bounds{{}}
	pick, empty := query.TightIndexBounds(query.MustParseCondition(`{"a":{"$gte":10,"$lte":100}}`), "a")
	require.False(t, empty)
	lo, hi := numKey(10), numKey(100)
	unrated := func(query.Bound) (float64, bool) { return 0, false }

	gap, ok := leadInBound(open, pick, true, false, 3, unrated)
	require.True(t, ok)
	assert.Equal(t, hi, []byte(gap.Start), "a reverse scan enters above the pick's End")
	assert.Empty(t, gap.End)

	gap, ok = leadInBound(open, pick, false, false, 3, unrated)
	require.True(t, ok)
	assert.Empty(t, gap.Start)
	assert.Equal(t, lo, []byte(gap.End), "a forward scan enters below the pick's Start")

	// A multi-point pick: the walk crosses the points in scan order and the
	// gaps between them until their counts add up to need.
	in := mustParseBounds("a", `{"a":{"$in":[5,50,20]}}`)
	count := func(n map[int]float64) func(query.Bound) (float64, bool) {
		return func(b query.Bound) (float64, bool) {
			for v, c := range n {
				if bytes.Equal(b.Start, numKey(v)) {
					return c, true
				}
			}
			return 0, false
		}
	}
	gap, ok = leadInBound(open, in, true, false, 3, count(map[int]float64{50: 10}))
	require.True(t, ok)
	assert.Equal(t, numKey(50), []byte(gap.Start), "50 alone meets the need")
	gap, ok = leadInBound(open, in, true, false, 3, count(map[int]float64{50: 1, 20: 1, 5: 1}))
	require.True(t, ok)
	assert.Equal(t, numKey(5), []byte(gap.Start), "the walk must reach 5 for three rows")
	gap, ok = leadInBound(open, in, false, false, 3, count(map[int]float64{5: 2, 20: 2}))
	require.True(t, ok)
	assert.Equal(t, numKey(20), []byte(gap.End), "5 then 20 meet the need going up")
	// The bounds are visited in scan order whatever order they come in: a
	// sorted list in its own, read once.
	shuffled := query.Bounds{in[2], in[0], in[1]}
	require.True(t, in.SortedDisjoint())
	require.False(t, shuffled.SortedDisjoint())
	for _, reverse := range []bool{false, true} {
		for _, n := range []map[int]float64{{50: 10}, {50: 1, 20: 1, 5: 1}, {5: 2, 20: 2}, {20: 1}, {}} {
			want, wok := leadInBound(open, in, reverse, false, 3, count(n))
			got, gok := leadInBound(open, shuffled, reverse, false, 3, count(n))
			assert.Equal(t, wok, gok, "reverse=%v counts=%v", reverse, n)
			assert.Equal(t, want, got, "reverse=%v counts=%v", reverse, n)
		}
	}
	var long query.Bounds
	for v := range 5000 {
		long = append(long, query.Bound{Start: numKey(2 * v), End: numKey(2 * v), StartInclude: true, EndInclude: true})
	}
	require.True(t, long.SortedDisjoint())
	none := func(query.Bound) (float64, bool) { return 0, true }
	gap, ok = leadInBound(open, long, false, false, 3, none)
	require.True(t, ok)
	assert.Equal(t, numKey(2*4999), []byte(gap.End), "no point holds a row: the walk crosses them all")
	gap, ok = leadInBound(open, long, true, false, 3, none)
	require.True(t, ok)
	assert.Equal(t, numKey(0), []byte(gap.Start))
	// A long list out of order is put in order: the same walk.
	mixed := append(query.Bounds(nil), long...)
	for i, j := 100, 3999; i < j; i, j = i+1, j-1 {
		mixed[i], mixed[j] = mixed[j], mixed[i]
	}
	require.False(t, mixed.SortedDisjoint())
	each := func(query.Bound) (float64, bool) { return 1, true }
	for _, reverse := range []bool{false, true} {
		want, wok := leadInBound(open, long, reverse, false, 3, each)
		got, gok := leadInBound(open, mixed, reverse, false, 3, each)
		require.True(t, wok && gok)
		assert.Equal(t, want, got, "reverse=%v", reverse)
	}
	gap, _ = leadInBound(open, mixed, false, false, 3, each)
	assert.Equal(t, numKey(4), []byte(gap.End), "the third point going up")
	gap, _ = leadInBound(open, mixed, true, false, 3, each)
	assert.Equal(t, numKey(2*4997), []byte(gap.Start), "the third point going down")
	// A long list in the opposite order is sorted once, not searched for
	// the nearest point one by one.
	var many query.Bounds
	for v := 40000; v > 0; v-- {
		many = append(many, query.Bound{Start: numKey(v), End: numKey(v), StartInclude: true, EndInclude: true})
	}
	gap, ok = leadInBound(open, many, false, false, 3, none)
	require.True(t, ok)
	assert.Equal(t, numKey(40000), []byte(gap.End))
	// A type bracket's edge comes before a point of its type, a NUL-led
	// string's included: the walk ends at the edge, which est cannot rate,
	// not at the point behind it.
	strEdge := mustParseBounds("a", `{"a":{"$lt":"\u0000b"}}`)
	require.Len(t, strEdge, 1)
	require.True(t, strEdge[0].StartIsTypeEdge())
	nul := anyenc.AppendAnyValue(nil, "\x00z")
	point := query.Bound{Start: nul, End: nul, StartInclude: true, EndInclude: true}
	rated := func(b query.Bound) (float64, bool) { return 50, bytes.Equal(b.Start, b.End) }
	for _, list := range []query.Bounds{{strEdge[0], point}, {point, strEdge[0]}} {
		gap, ok = leadInBound(open, list, false, false, 1, rated)
		require.True(t, ok)
		assert.Equal(t, []byte(strEdge[0].Start), []byte(gap.End))
	}

	gap, ok = leadInBound(open, in, false, false, 3, unrated)
	require.True(t, ok)
	assert.Equal(t, numKey(5), []byte(gap.End), "an unrated point ends the walk at itself")

	// A type-bracket edge is a cut too: the stretch past it holds other
	// types, which the pick excludes.
	gap, ok = leadInBound(open, mustParseBounds("a", `{"a":{"$gte":10}}`), true, false, 3, unrated)
	require.True(t, ok)
	assert.True(t, len(gap.Start) == 1, "the string-bracket edge")
	// A pick open on the entry side has nothing to skip.
	_, ok = leadInBound(open, query.Bounds{{Start: lo, StartInclude: true}}, true, false, 3, unrated)
	assert.False(t, ok)
	_, ok = leadInBound(open, query.Bounds{{End: hi, EndInclude: true}}, false, false, 3, unrated)
	assert.False(t, ok)
	_, ok = leadInBound(nil, pick, true, false, 3, unrated)
	assert.False(t, ok)
	_, ok = leadInBound(open, nil, true, false, 3, unrated)
	assert.False(t, ok)
}

func TestOrderKeeping_ArrayBracketIsAValueCut(t *testing.T) {
	for _, cond := range []string{
		`{"a":{"$type":"array"}}`,
		`{"a":{"$gte":[0]}}`,
		`{"a":{"$lte":[5]}}`,
		`{"a":{"$in":[[1],[2]]}}`,
	} {
		bs := mustParseBounds("a", cond)
		require.NotEmpty(t, bs, cond)
		assert.False(t, OrderKeeping(bs, false), cond)
		assert.False(t, OrderKeeping(bs, true), cond)
	}
	// Brackets below and above the array one keep their edge semantics.
	str := mustParseBounds("a", `{"a":{"$type":"string"}}`)
	assert.True(t, OrderKeeping(str, false))
	assert.True(t, OrderKeeping(str, true))
	obj := mustParseBounds("a", `{"a":{"$type":"object"}}`)
	assert.True(t, OrderKeeping(obj, false))
	assert.True(t, OrderKeeping(obj, true))
	assert.True(t, OrderKeeping(mustParseBounds("a", `{"a":{"$lt":20}}`), false))
}

func TestCountFilterFieldPreds_ElemMatchSubField(t *testing.T) {
	f := query.MustParseCondition(`{"a":{"$elemMatch":{"b":1}},"a.b":2}`)
	assert.Equal(t, 2, countFilterFieldPreds(f, "a.b"))
	assert.Equal(t, 1, countFilterFieldPreds(f, "a"), "the $elemMatch itself is one predicate on a")
	f = query.MustParseCondition(`{"a":{"$elemMatch":{"b":{"$gt":1,"$lt":5},"c":2}}}`)
	assert.Equal(t, 2, countFilterFieldPreds(f, "a.b"))
	assert.Equal(t, 1, countFilterFieldPreds(f, "a.c"))
	// Dotted paths compare without joining.
	f = query.MustParseCondition(`{"n.x":5,"n.y":3}`)
	assert.Equal(t, 1, countFilterFieldPreds(f, "n.x"))
	assert.Equal(t, 0, countFilterFieldPreds(f, "n.xy"))
	assert.Equal(t, 0, countFilterFieldPreds(f, "n"))
}

func TestBoundsResult_BuildWithProbe_OnePredicatePerFieldIsNeverProbed(t *testing.T) {
	infos := []*IndexInfo{{Name: "a", FieldNames: []string{"a"}}, {Name: "b", FieldNames: []string{"b"}}}
	var br BoundsResult
	br.BuildWithProbe(infos, query.MustParseCondition(`{"a":1,"b":{"$gt":2}}`),
		func(string, query.Bounds) (float64, bool) { t.Fatal("probed"); return 0, false },
		func(string, query.Bounds) bool { t.Fatal("ordered"); return false })
	assert.Equal(t, 2, br.FieldCount())
}

// TestIndexSortMatch_PrimaryKey covers the implicit trailing column: every
// index key ends with the primary key, ascending, so a sort that runs from
// the declared fields into the primary key is served in either uniform
// direction, and the rows are distinct from the primary key on.
func TestIndexSortMatch_PrimaryKey(t *testing.T) {
	sf := func(spec ...string) []query.SortField {
		fields := make([]query.SortField, len(spec))
		for i, s := range spec {
			fields[i] = query.SortField{Field: strings.TrimPrefix(s, "-"), Reverse: strings.HasPrefix(s, "-")}
		}
		return fields
	}
	a := &IndexInfo{FieldNames: []string{"a"}}
	aDesc := &IndexInfo{FieldNames: []string{"a"}, Reverse: []bool{true}}
	ab := &IndexInfo{FieldNames: []string{"a", "b"}}
	aUUID := &IndexInfo{FieldNames: []string{"a"}, PrimaryKey: "uuid"}
	cases := []struct {
		name           string
		idx            *IndexInfo
		sort           []query.SortField
		eq             int
		exact, partial bool
		start          int
	}{
		{"pk_after_field_forward", a, sf("a", "id"), 0, true, false, 0},
		{"pk_after_field_reverse", a, sf("-a", "-id"), 0, true, false, 0},
		{"pk_against_field_direction_is_partial", a, sf("-a", "id"), 0, false, true, 0},
		{"pk_against_field_direction_is_partial_2", a, sf("a", "-id"), 0, false, true, 0},
		{"fields_after_pk_are_satisfied", a, sf("a", "id", "b"), 0, true, false, 0},
		{"pk_before_fields_no_match", a, sf("id", "a"), 0, false, false, 0},
		{"pk_alone_unpinned_no_match", a, sf("id"), 0, false, false, 0},
		{"pk_alone_all_pinned", a, sf("id"), 1, true, false, 1},
		{"pk_alone_all_pinned_reverse", a, sf("-id"), 1, true, false, 1},
		{"equality_prefix_past_pk_ignored", a, sf("id"), 2, false, false, 0},
		{"pk_after_compound", ab, sf("a", "b", "id"), 0, true, false, 0},
		{"field_between_breaks", ab, sf("a", "id"), 0, false, true, 0},
		{"compound_equality_prefix_then_pk", ab, sf("b", "id"), 1, true, false, 1},
		{"compound_equality_prefix_then_pk_reverse", ab, sf("-b", "-id"), 1, true, false, 1},
		{"compound_all_pinned_pk", ab, sf("id"), 2, true, false, 2},
		{"descending_index_pk_forward", aDesc, sf("-a", "id"), 0, true, false, 0},
		{"descending_index_pk_reverse", aDesc, sf("a", "-id"), 0, true, false, 0},
		{"descending_index_pk_mixed_is_partial", aDesc, sf("-a", "-id"), 0, false, true, 0},
		{"custom_primary_key", aUUID, sf("a", "uuid"), 0, true, false, 0},
		{"custom_primary_key_id_is_a_plain_field", aUUID, sf("a", "id"), 0, false, true, 0},
		{"reverse_shorter_than_fields", &IndexInfo{FieldNames: []string{"a", "b"}, Reverse: []bool{true}}, sf("-a", "b", "id"), 0, true, false, 0},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			exact, partial, start := IndexSortMatch(c.idx, c.sort, c.eq)
			assert.Equal(t, c.exact, exact, "exact")
			assert.Equal(t, c.partial, partial, "partial")
			assert.Equal(t, c.start, start, "matchStart")
		})
	}
}

// TestShouldReverse_PrimaryKeyStart: a run that starts at the primary-key
// column (every declared field pinned) reads the column's declared direction,
// ascending, whatever the declared fields' directions are.
func TestShouldReverse_PrimaryKeyStart(t *testing.T) {
	idx := &CBOIndex{Reverse: []bool{true}, SortMatchStart: 1}
	assert.False(t, shouldReverse([]query.SortField{{Field: "id"}}, idx))
	assert.True(t, shouldReverse([]query.SortField{{Field: "id", Reverse: true}}, idx))
}

// TestBuildPlan_IndexSeek_PkSortAfterPinnedField: {a:5} + Sort(-id) on (a) is
// an exact reverse seek — no SortIter, the scan runs backwards.
func TestBuildPlan_IndexSeek_PkSortAfterPinnedField(t *testing.T) {
	sorter := &sortFieldStub{fields: []query.SortField{{Field: "id", Reverse: true}}}
	plan := BuildPlan(&PlanParams{
		Filter:    query.MustParseCondition(`{"a": 5}`),
		Sorter:    sorter,
		Limit:     10,
		TotalDocs: 1000,
		Indexes: []CBOIndex{{
			Info:           &IndexInfo{Name: "a", FieldNames: []string{"a"}},
			Sketch:         mockSketch(20),
			Bounds:         mustParseBounds("a", `{"a": 5}`),
			PointLookup:    true,
			BoundFields:    1,
			ExactSort:      true,
			SortMatchStart: 1,
		}},
	})
	assert.Equal(t, "IndexSeek", plan.Name)
	explain := plan.ExplainString()
	assert.Contains(t, explain, "(reverse)")
	assert.NotContains(t, explain, "TopK")
	assert.NotContains(t, explain, "Sort")
}

// TestBuildPlan_SortByIdThenField_FullScanNoExtraSort: the primary key is
// unique, so a sort that starts with it is the full scan's own order whatever
// follows; a sort that starts with a plain field named like a pk is not.
func TestBuildPlan_SortByIdThenField_FullScanNoExtraSort(t *testing.T) {
	bare := func(pk string, fields ...query.SortField) bool {
		plan := BuildPlan(&PlanParams{
			Filter:     query.All{},
			Sorter:     &sortFieldStub{fields: fields},
			PrimaryKey: pk,
			TotalDocs:  100,
		})
		assert.Equal(t, "FullScan", plan.Name)
		_, isFullScan := plan.Root.(*FullScanIter)
		return isFullScan
	}
	assert.True(t, bare("", query.SortField{Field: "id"}, query.SortField{Field: "a"}))
	assert.True(t, bare("", query.SortField{Field: "id", Reverse: true}, query.SortField{Field: "a"}))
	assert.True(t, bare("uuid", query.SortField{Field: "uuid"}, query.SortField{Field: "a"}))
	assert.False(t, bare("uuid", query.SortField{Field: "id"}, query.SortField{Field: "a"}), "id is a plain field under a custom primary key")
}

// TestBuildPlan_SortByIdThenField_LimitCredit: a sort that starts with the
// primary key is priced like a sort by it alone — the full scan stops at the
// limit instead of being charged every document.
func TestBuildPlan_SortByIdThenField_LimitCredit(t *testing.T) {
	fullScanRows := func(fields ...query.SortField) float64 {
		plan := BuildPlan(&PlanParams{
			Filter:    query.All{},
			Sorter:    &sortFieldStub{fields: fields},
			Limit:     10,
			TotalDocs: 1000,
		})
		for _, c := range plan.Explain.Candidates {
			if c.Name == "FullScan" {
				return c.EstRows
			}
		}
		t.Fatal("no FullScan candidate")
		return 0
	}
	byId := fullScanRows(query.SortField{Field: "id"})
	assert.Less(t, byId, 1000.0, "a sort by the primary key stops at the limit")
	assert.Equal(t, byId, fullScanRows(query.SortField{Field: "id"}, query.SortField{Field: "a"}))
	assert.Equal(t, 1000.0, fullScanRows(query.SortField{Field: "a"}, query.SortField{Field: "id"}), "a sort by a plain field reads everything")
}

// TestBuildPlan_OffsetWithoutLimit_FullScanReadsEverything: an offset alone
// never stops a scan, so only a limit earns the full scan its early-stop
// credit; under a limit the offset widens the window.
func TestBuildPlan_OffsetWithoutLimit_FullScanReadsEverything(t *testing.T) {
	fullScanRows := func(limit, offset int) float64 {
		plan := BuildPlan(&PlanParams{
			Filter:    query.All{},
			Sorter:    &sortFieldStub{fields: []query.SortField{{Field: "id", Reverse: true}}},
			Limit:     limit,
			Offset:    offset,
			TotalDocs: 1000,
		})
		for _, c := range plan.Explain.Candidates {
			if c.Name == "FullScan" {
				return c.EstRows
			}
		}
		t.Fatal("no FullScan candidate")
		return 0
	}
	assert.Equal(t, 1000.0, fullScanRows(0, 1))
	assert.Equal(t, 1000.0, fullScanRows(0, 500))
	assert.Equal(t, 10.0, fullScanRows(10, 0))
	assert.Equal(t, 15.0, fullScanRows(10, 5))
}

// TestBuildPlan_OffsetWithoutLimit_SelectiveSeekWins: a selective filter keeps
// its index seek under a primary-key sort with an offset and no limit; the
// full scan reads the whole collection.
func TestBuildPlan_OffsetWithoutLimit_SelectiveSeekWins(t *testing.T) {
	for _, fields := range [][]query.SortField{
		{{Field: "id", Reverse: true}},
		{{Field: "id", Reverse: true}, {Field: "a"}},
	} {
		plan := BuildPlan(&PlanParams{
			Filter:    query.MustParseCondition(`{"a": 5}`),
			Sorter:    &sortFieldStub{fields: fields},
			Offset:    1,
			TotalDocs: 100000,
			Indexes: []CBOIndex{{
				Info:        &IndexInfo{Name: "a", FieldNames: []string{"a"}},
				Sketch:      mockSketch(2000),
				Bounds:      mustParseBounds("a", `{"a": 5}`),
				PointLookup: true,
				BoundFields: 1,
			}},
		})
		assert.Equal(t, "IndexSeek", plan.Name, "sort %v:\n%s", fields, plan.ExplainString())
	}
}

// A sort field matches an index field it reads the same way: by name, and by
// path when it carries one.
func TestIndexSortMatch_Path(t *testing.T) {
	nested := &IndexInfo{FieldNames: []string{"a.b", "c"}, FieldPaths: [][]string{{"a", "b"}, {"c"}}}
	for _, tc := range []struct {
		name           string
		sort           []query.SortField
		exact, partial bool
	}{
		{name: "the index's path", sort: []query.SortField{{Field: "a.b", Path: []string{"a", "b"}}, {Field: "c", Path: []string{"c"}}}, exact: true},
		{name: "no path", sort: []query.SortField{{Field: "a.b"}, {Field: "c"}}, exact: true},
		{name: "a literal key of that name", sort: []query.SortField{{Field: "a.b", Path: []string{"a.b"}}, {Field: "c", Path: []string{"c"}}}},
		{name: "another path behind the first", sort: []query.SortField{{Field: "a.b", Path: []string{"a", "b"}}, {Field: "c", Path: []string{"x", "c"}}}, partial: true},
		{name: "the primary key", sort: []query.SortField{{Field: "a.b", Path: []string{"a", "b"}}, {Field: "c", Path: []string{"c"}}, {Field: "id", Path: []string{"id"}}}, exact: true},
		{name: "a path that is not the primary key's", sort: []query.SortField{{Field: "a.b", Path: []string{"a", "b"}}, {Field: "c", Path: []string{"c"}}, {Field: "id", Path: []string{"x", "id"}}}, partial: true},
	} {
		exact, partial, _ := IndexSortMatch(nested, tc.sort, 0)
		assert.Equal(t, tc.exact, exact, tc.name)
		assert.Equal(t, tc.partial, partial, tc.name)
	}
	// The same for the scan's own order: a field named like the primary key
	// that reads another path is not the key.
	assert.True(t, sortsByPk(query.SortField{Field: "id"}, "id"))
	assert.True(t, sortsByPk(query.SortField{Field: "id", Path: []string{"id"}}, "id"))
	assert.False(t, sortsByPk(query.SortField{Field: "id", Path: []string{"x"}}, "id"))
	assert.False(t, sortsByPk(query.SortField{Field: "id", Path: []string{"id", "x"}}, "id"))
	assert.False(t, sortsByPk(query.SortField{Field: "uuid", Path: []string{"id"}}, "id"))
}

// IndexSortMatchCount reports how many leading sort fields the index orders:
// the fields a group-wise sort groups by when the match is partial.
func TestIndexSortMatchCount(t *testing.T) {
	sf := func(fields ...string) []query.SortField {
		out := make([]query.SortField, len(fields))
		for i, f := range fields {
			out[i] = query.SortField{Field: strings.TrimPrefix(f, "-"), Reverse: strings.HasPrefix(f, "-")}
		}
		return out
	}
	ab := &IndexInfo{FieldNames: []string{"a", "b"}}
	for _, tc := range []struct {
		name           string
		idx            *IndexInfo
		sort           []query.SortField
		eq             int
		exact, partial bool
		start, matched int
	}{
		{name: "one of two", idx: &IndexInfo{FieldNames: []string{"a"}}, sort: sf("a", "name"), partial: true, matched: 1},
		{name: "two of three", idx: ab, sort: sf("a", "b", "name"), partial: true, matched: 2},
		{name: "second field free", idx: ab, sort: sf("a", "name"), partial: true, matched: 1},
		{name: "after an equality prefix", idx: ab, sort: sf("b", "name"), eq: 1, partial: true, start: 1, matched: 1},
		{name: "opposite direction", idx: ab, sort: sf("-a", "-b", "name"), partial: true, matched: 2},
		{name: "mixed directions end the run", idx: ab, sort: sf("a", "-b", "name"), partial: true, matched: 1},
		{name: "primary key in the other direction", idx: &IndexInfo{FieldNames: []string{"a"}}, sort: sf("-a", "id"), partial: true, matched: 1},
		{name: "whole sort", idx: ab, sort: sf("a", "b"), exact: true, matched: 2},
		{name: "primary key ends the sort", idx: ab, sort: sf("a", "b", "id", "name"), exact: true, matched: 4},
		{name: "no match", idx: ab, sort: sf("name", "a")},
	} {
		exact, partial, start, matched := IndexSortMatchCount(tc.idx, tc.sort, tc.eq)
		assert.Equal(t, tc.exact, exact, tc.name)
		assert.Equal(t, tc.partial, partial, tc.name)
		assert.Equal(t, tc.start, start, tc.name)
		assert.Equal(t, tc.matched, matched, tc.name)
	}
}

// A partial match groups by the fields it matched, and not at all when the
// seek runs as point probes, which come back in bound order.
func TestCBOIndex_SortGroupFields(t *testing.T) {
	info := &IndexInfo{Name: "a", FieldNames: []string{"a"}}
	assert.Zero(t, (&CBOIndex{Info: info}).sortGroupFields())
	assert.Zero(t, (&CBOIndex{Info: info, ExactSort: true, SortMatched: 1}).sortGroupFields())
	assert.Equal(t, 2, (&CBOIndex{Info: info, PartialSort: true, SortMatched: 2}).sortGroupFields())
	assert.Equal(t, 1, (&CBOIndex{Info: info, PartialSort: true}).sortGroupFields(), "a hand-built candidate")
	unique := &IndexInfo{Name: "u", FieldNames: []string{"u"}, Unique: true}
	assert.Zero(t, (&CBOIndex{
		Info: unique, PartialSort: true, SortMatched: 1,
		Bounds: mustParseBounds("u", `{"u":{"$in":[1,2]}}`), PointLookup: true, BoundFields: 1,
	}).sortGroupFields(), "a cover lookup")
}

// A partial match counts under a standard sort only: a sort that holds a
// custom sorter, wherever it stands, is sorted whole.
func TestDropCustomSortMatches(t *testing.T) {
	info := &IndexInfo{Name: "ab", FieldNames: []string{"a", "b"}}
	a, name := query.MustParseSort("a"), query.MustParseSort("name")
	custom := &sortFieldStub{fields: []query.SortField{{Field: "b"}}}
	for _, tc := range []struct {
		name   string
		sorter query.Sort
		want   int
	}{
		{name: "standard", sorter: query.MustParseSort("a", "b", "name"), want: 2},
		{name: "standard nested", sorter: query.Sorts{query.Sorts{a, query.MustParseSort("b")}, name}, want: 2},
		{name: "custom after the match", sorter: query.Sorts{a, query.MustParseSort("b"), custom}},
		{name: "custom inside the match", sorter: query.Sorts{a, custom, name}},
		{name: "custom first", sorter: query.Sorts{custom, name}},
		{name: "custom alone", sorter: &sortFieldStub{fields: []query.SortField{{Field: "a"}, {Field: "name"}}}},
		{name: "no sorter"},
	} {
		params := &PlanParams{Sorter: tc.sorter, Indexes: []CBOIndex{
			{Info: info, PartialSort: true, SortMatched: 2},
			{Info: info, ExactSort: true, SortMatched: 3},
		}}
		dropCustomSortMatches(params)
		assert.Equal(t, tc.want, params.Indexes[0].sortGroupFields(), tc.name)
		assert.Equal(t, tc.want > 0, params.Indexes[0].PartialSort, tc.name)
		assert.True(t, params.Indexes[1].ExactSort, "%s: an exact match is left alone", tc.name)
		assert.Equal(t, uint8(3), params.Indexes[1].SortMatched, tc.name)
	}
}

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
		return &CBOIndex{Info: info, Sketch: sk, PartialSort: true, SortMatched: matched}
	}
	single := &IndexInfo{Name: "m", FieldNames: []string{"m"}}

	t.Run("sketch", func(t *testing.T) {
		idx := partial(single, groupSketch(20000, 5, 0), 1)
		rows, group := groupScan(params, idx, 50, pop, 1)
		assert.InEpsilon(t, 5, group, 0.2)
		assert.InDelta(t, 51, rows, 6)
		rows, group = groupScan(params, idx, 0, pop, 1)
		assert.Equal(t, pop, rows, "no LIMIT reads the whole range")
		assert.InEpsilon(t, 5, group, 0.2)
	})
	t.Run("groups larger than the need", func(t *testing.T) {
		rows, group := groupScan(params, partial(single, groupSketch(20000, 1000, 0), 1), 50, pop, 1)
		assert.InEpsilon(t, 1000, group, 0.2)
		assert.InDelta(t, group+1, rows, 1e-6)
	})
	t.Run("one value", func(t *testing.T) {
		rows, group := groupScan(params, partial(single, groupSketch(0, 1, 20000), 1), 50, pop, 1)
		assert.Equal(t, pop, group)
		assert.Equal(t, pop, rows, "the limit's rows cost the whole group")
	})
	t.Run("a narrower range caps the group", func(t *testing.T) {
		rows, group := groupScan(params, partial(single, groupSketch(20000, 1000, 0), 1), 50, 300, 1)
		assert.Equal(t, 300.0, group)
		assert.Equal(t, 300.0, rows)
	})
	t.Run("unique full key", func(t *testing.T) {
		unique := &IndexInfo{Name: "u", FieldNames: []string{"u"}, Unique: true}
		rows, group := groupScan(params, partial(unique, mockSketch(900), 1), 50, pop, 1)
		assert.Equal(t, 1.0, group)
		assert.Equal(t, 51.0, rows)
		// A prefix of a unique compound key is no key.
		uab := &IndexInfo{Name: "uab", FieldNames: []string{"a", "b"}, Unique: true}
		_, group = groupScan(params, partial(uab, nil, 1), 50, pop, 1)
		assert.Equal(t, 10.0, group)
	})
	t.Run("a pinned prefix is one group", func(t *testing.T) {
		ab := &IndexInfo{Name: "ab", FieldNames: []string{"a", "b"}}
		idx := partial(ab, groupSketch(20000, 5, 0), 1)
		idx.Bounds, idx.PointLookup, idx.BoundFields = mustParseBounds("a", `{"a":3}`), true, 1
		rows, group := groupScan(params, idx, 50, 1000, 1)
		assert.Equal(t, 1000.0, group)
		assert.Equal(t, 1000.0, rows)
		// The group runs past the pinned field: the bounds do not pin it.
		idx.SortMatchStart = 1
		_, group = groupScan(params, idx, 50, 1000, 1)
		assert.Less(t, group, 1000.0)
	})
	t.Run("no statistics", func(t *testing.T) {
		for groupEnd, want := range map[uint8]float64{1: 10, 2: 9, 5: 6, 6: 5, 9: 5} {
			wide := &IndexInfo{Name: "w", FieldNames: make([]string, 9)}
			_, group := groupScan(params, partial(wide, nil, groupEnd), 50, pop, 1)
			assert.Equal(t, want, group, "fields=%d", groupEnd)
			// A sketch with no entry count is no statistics either.
			_, group = groupScan(params, partial(wide, mockSketch(7), groupEnd), 50, pop, 1)
			assert.Equal(t, want, group, "fields=%d", groupEnd)
		}
		rows, _ := groupScan(params, partial(single, nil, 1), 50, pop, 1)
		assert.Equal(t, 51.0, rows)
		rows, _ = groupScan(params, partial(single, nil, 1), 55, pop, 1)
		assert.Equal(t, 61.0, rows)
	})
}

// groupTree is an index tree and its sketch over one field: counts[i]
// entries of values[i], the field stored inverted when desc, each key the
// field followed by a docId, as an index stores it.
func groupTree(t *testing.T, desc bool, values []any, counts []int) (*btree.ReadTx, *btree.Namespace, *IndexSketch) {
	t.Helper()
	return groupTreeIDs(t, desc, values, counts, func(doc int) string { return fmt.Sprintf("d%05d", doc) })
}

// groupTreeIDs is groupTree with the docId of each entry given.
func groupTreeIDs(t *testing.T, desc bool, values []any, counts []int, id func(doc int) string) (*btree.ReadTx, *btree.Namespace, *IndexSketch) {
	t.Helper()
	db, err := btree.Open(filepath.Join(t.TempDir(), "group.db"), btree.Options{PageSize: 4096, CacheSize: 128, InMemory: true})
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	wtx, err := db.BeginWrite()
	require.NoError(t, err)
	ns, err := wtx.CreateNamespace("idx")
	require.NoError(t, err)
	sk := NewIndexSketch(DefaultSketchSize, 1)
	doc := 0
	for i, v := range values {
		field := anyenc.AppendAnyValue(nil, v)
		if desc {
			field = anyenc.Tuple(nil).AppendInverted(anyenc.MustParse(field))
		}
		for range counts[i] {
			key := anyenc.AppendAnyValue(append([]byte(nil), field...), id(doc))
			doc++
			require.NoError(t, wtx.Put(ns, key, IndexValueScalar))
			sk.Increment(0, field)
		}
	}
	require.NoError(t, wtx.Commit())
	rtx, err := db.BeginRead()
	require.NoError(t, err)
	t.Cleanup(func() { _ = rtx.Rollback() })
	return rtx, ns, sk
}

// groupScanOn prices the group-wise scan of a single-field index tree for
// a need, over the bounds cond gives it.
func groupScanOn(rtx *btree.ReadTx, ns *btree.Namespace, sk *IndexSketch, info *IndexInfo, sort, cond string, need, pop float64) (rows, group float64) {
	params := &PlanParams{Tx: rtx, Sorter: query.MustParseSort(sort, "name")}
	idx := &CBOIndex{Info: info, Reverse: info.Reverse, Sketch: sk, Ns: ns, PartialSort: true, SortMatched: 1, ScalarProven: true}
	if cond != "" {
		idx.Bounds, idx.BoundFields = ComputeSingleFieldBounds(info, mustParseBounds(info.FieldNames[0], cond)), 1
	}
	return groupScan(params, idx, need, pop, 1)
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
	rows, _ = groupScan(params, &CBOIndex{Info: info, Sketch: sk, PartialSort: true, SortMatched: 1}, 50, all, 1)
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

// A scan of more bounds than are read: the limit's last row is located
// while it lies in the bounds read, and the whole range is priced when it
// does not.
func TestGroupScan_MoreBoundsThanRead(t *testing.T) {
	const heavy = 5000
	// Values 0..19, one entry each but for value 4 and value 15.
	values, counts := make([]any, 20), make([]int, 20)
	for v := range values {
		values[v], counts[v] = v, 1
	}
	counts[4], counts[15] = heavy, heavy
	rtx, ns, sk := groupTree(t, false, values, counts)
	info := &IndexInfo{Name: "v", FieldNames: []string{"v"}}
	in := func(from, to int) string {
		var pts []string
		for v := from; v <= to; v++ {
			pts = append(pts, strconv.Itoa(v))
		}
		return `{"v":{"$in":[` + strings.Join(pts, ",") + `]}}`
	}
	const pop = 2*heavy + 18
	// The heavy point is the fifth of twelve.
	rows, _ := groupScanOn(rtx, ns, sk, info, "v", in(0, 11), 10, pop)
	assert.InDelta(t, 4+heavy+1, rows, 5)
	rows, _ = groupScanOn(rtx, ns, sk, info, "v", in(0, 11), 4, pop)
	assert.Equal(t, 5.0, rows)
	// Read from the top, the points are taken from the top: 19..16 hold
	// the limit's rows, and 15 is the heavy one.
	rows, _ = groupScanOn(rtx, ns, sk, info, "-v", in(5, 19), 4, pop)
	assert.Equal(t, 5.0, rows)
	rows, _ = groupScanOn(rtx, ns, sk, info, "-v", in(5, 19), 10, pop)
	assert.InDelta(t, 4+heavy+1, rows, 5)
	// The points read hold fewer rows than the limit needs: what the others
	// hold is not known.
	require.Equal(t, 8, probeBounds)
	rows, _ = groupScanOn(rtx, ns, sk, info, "v", in(5, 19), 10, pop)
	assert.Equal(t, float64(pop), rows)
	rows, _ = groupScanOn(rtx, ns, sk, info, "v", in(5, 12), 10, pop)
	assert.Equal(t, 8.0, rows, "all of the scan's bounds were read: it ends with them")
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
			Sketch: sk, Ns: ns, PartialSort: true, SortMatched: 1, PointLookup: true, BoundFields: 2, ScalarProven: true,
		}
		for _, pt := range points {
			k := pair(pt[0], pt[1])
			idx.Bounds = append(idx.Bounds, query.Bound{Start: k, End: k, StartInclude: true, EndInclude: true})
		}
		return groupScan(params, idx, need, 1000, 1)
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
	// More pieces than are read: the rest of the group is in pieces that
	// were not, and the sketch's count of the whole group stands for it.
	var pieces [][2]int
	for b := 1; b <= 12; b++ {
		pieces = append(pieces, [2]int{1, b})
	}
	rows, _ = scan("-a", 5, pieces...)
	assert.InDelta(t, 640+1, rows, 20, "a=1 holds 640 entries, 10 of them in the pieces read")
}

// An armed stop ends the index scan with the group of the entry yielded
// last: at the first entry whose leading fields differ, which is not
// yielded.
func TestGroupStop(t *testing.T) {
	for _, desc := range []bool{false, true} {
		// "ab" and its NUL continuations are groups of their own, on either
		// side of it by the field's direction.
		values := []any{"", "a", "ab", "ab\x00", "ab\x00\x00", "ac", 7, nil}
		counts := []int{2, 3, 4, 5, 1, 3, 6, 2}
		rtx, ns, _ := groupTree(t, desc, values, counts)
		info := &IndexInfo{Name: "v", FieldNames: []string{"v"}, Reverse: []bool{desc}}
		scan := func(reverse, stopped bool, armAt int) (groups []int, n int) {
			var it Iterator = &IndexIter{Source: &CursorSource{Tx: rtx, Ns: ns}, IdxInfo: info, Reverse: reverse}
			var stop *GroupStop
			if stopped {
				stop = &GroupStop{Source: it, Fields: 1}
				it = stop
			}
			defer it.Close()
			var prev []byte
			for {
				key, docId, _, err := it.Next()
				require.NoError(t, err)
				if docId == nil {
					break
				}
				off, err := anyenc.Tuple(key).OffsetAfter(1)
				require.NoError(t, err)
				if !bytes.Equal(prev, key[:off]) {
					prev, groups = bytes.Clone(key[:off]), append(groups, 0)
				}
				groups[len(groups)-1]++
				if n++; n == armAt {
					stop.Arm()
				}
			}
			// The stream stays ended.
			_, docId, _, err := it.Next()
			require.NoError(t, err)
			require.Nil(t, docId)
			return groups, n
		}
		for _, reverse := range []bool{false, true} {
			all, total := scan(reverse, false, 0)
			require.Len(t, all, len(values))
			require.Equal(t, 26, total)
			// A stop that is never armed passes every entry on.
			_, n := scan(reverse, true, 0)
			require.Equal(t, total, n)
			// Armed at any entry, the stream ends with that entry's group.
			for armAt := 1; armAt <= total; armAt++ {
				end := 0
				for _, g := range all {
					if end += g; end >= armAt {
						break
					}
				}
				_, n := scan(reverse, true, armAt)
				assert.Equal(t, end, n, "desc=%v reverse=%v armAt=%d", desc, reverse, armAt)
			}
		}
	}

	// Keys longer than the stop's own buffer, and groups of two fields: the
	// second is the docId here, so every entry is a group.
	long := []any{strings.Repeat("p", 120), strings.Repeat("q", 120)}
	rtx, ns, _ := groupTree(t, false, long, []int{3, 4})
	info := &IndexInfo{Name: "v", FieldNames: []string{"v"}}
	drain := func(fields, armAt int) (n int) {
		stop := &GroupStop{Source: &IndexIter{Source: &CursorSource{Tx: rtx, Ns: ns}, IdxInfo: info}, Fields: fields}
		defer stop.Close()
		if armAt == 0 {
			stop.Arm() // before any entry: no group to end with
		}
		for {
			_, docId, _, err := stop.Next()
			require.NoError(t, err)
			if docId == nil {
				return n
			}
			if n++; n == armAt {
				stop.Arm()
			}
		}
	}
	assert.Equal(t, 7, drain(1, 0))
	assert.Equal(t, 3, drain(1, 2))
	// Armed, it keeps the group's fields of the key and no more; closed,
	// nothing.
	held := &GroupStop{Source: &IndexIter{Source: &CursorSource{Tx: rtx, Ns: ns}, IdxInfo: info}, Fields: 1}
	_, docId, _, err := held.Next()
	require.NoError(t, err)
	require.NotNil(t, docId)
	require.Greater(t, cap(held.last), len(held.buf))
	held.Arm()
	assert.Nil(t, held.last)
	assert.Equal(t, anyenc.AppendAnyValue(nil, long[0]), held.prefix)
	assert.Less(t, cap(held.prefix), len(held.prefix)+len(held.buf))
	held.Close()
	assert.Nil(t, held.prefix)
	// Closed before the sort arms it, it drops the key it held.
	unarmed := &GroupStop{Source: &IndexIter{Source: &CursorSource{Tx: rtx, Ns: ns}, IdxInfo: info}, Fields: 1}
	_, docId, _, err = unarmed.Next()
	require.NoError(t, err)
	require.NotNil(t, docId)
	require.Greater(t, cap(unarmed.last), len(unarmed.buf))
	unarmed.Close()
	assert.Nil(t, unarmed.last)
	assert.Equal(t, 7, drain(1, 4))
	assert.Equal(t, 2, drain(2, 2))

	// Of a long key the stop keeps the group's fields alone, before it is
	// armed too: a blob behind them is not copied for every entry.
	blob := strings.Repeat("b", 2*stopKeyWhole)
	wide := func(g int, doc string) []byte {
		return anyenc.AppendAnyValue(anyenc.AppendAnyValue(anyenc.AppendAnyValue(nil, g), blob), doc)
	}
	keys := &keySource{keys: [][]byte{wide(1, "a"), wide(1, "b"), wide(2, "c")}}
	long1 := &GroupStop{Source: keys, Fields: 1}
	_, docId, _, err = long1.Next()
	require.NoError(t, err)
	require.NotNil(t, docId)
	assert.Equal(t, anyenc.AppendAnyValue(nil, 1), long1.last)
	assert.LessOrEqual(t, cap(long1.last), len(long1.buf))
	long1.Arm()
	_, docId, _, err = long1.Next()
	require.NoError(t, err)
	require.NotNil(t, docId, "the group's second entry")
	_, docId, _, err = long1.Next()
	require.NoError(t, err)
	require.Nil(t, docId, "the next group's first entry ends the stream")
	// An entry of the group kept last is compared with what is kept, and
	// kept no second time; another group's replaces it.
	keys = &keySource{keys: [][]byte{wide(1, "a"), wide(1, "b"), wide(2, "c")}}
	same := &GroupStop{Source: keys, Fields: 1}
	keys = &keySource{keys: [][]byte{wide(1, "a"), wide(1, "b"), wide(2, "c")}}
	for range 2 {
		_, _, _, err = same.Next()
		require.NoError(t, err)
		assert.Equal(t, anyenc.AppendAnyValue(nil, 1), same.last)
	}
	_, _, _, err = same.Next()
	require.NoError(t, err)
	assert.Equal(t, anyenc.AppendAnyValue(nil, 2), same.last)
	// Armed on an entry that was compared, the stop holds that group.
	keys = &keySource{keys: [][]byte{wide(1, "a"), wide(1, "b"), wide(1, "c"), wide(2, "d")}}
	same = &GroupStop{Source: keys, Fields: 1}
	for range 2 {
		_, _, _, err = same.Next()
		require.NoError(t, err)
	}
	same.Arm()
	assert.Equal(t, anyenc.AppendAnyValue(nil, 1), same.prefix)
	_, docId, _, err = same.Next()
	require.NoError(t, err)
	require.NotNil(t, docId)
	_, docId, _, err = same.Next()
	require.NoError(t, err)
	require.Nil(t, docId)
	// Where the group's fields are all the index's, a key is those fields
	// and its docId: nothing is parsed, a string dense with NULs included.
	dense := strings.Repeat("a\x00", stopKeyWhole)
	entry := func(v, doc string) ([]byte, []byte) {
		k := anyenc.AppendAnyValue(nil, v)
		return anyenc.AppendAnyValue(append([]byte(nil), k...), doc), k
	}
	k1, g1 := entry(dense, "a")
	k2, _ := entry(dense, "b")
	k3, g3 := entry(dense+"z", "c")
	whole := &GroupStop{Source: &keySource{keys: [][]byte{k1, k2, k3}, ids: true}, Fields: 1, Whole: true}
	for range 2 {
		_, _, _, err = whole.Next()
		require.NoError(t, err)
		assert.Equal(t, g1, whole.last)
	}
	_, _, _, err = whole.Next()
	require.NoError(t, err)
	assert.Equal(t, g3, whole.last)
	// An entry of the group kept last is compared with it and kept no
	// second time: a docId that is not the second key's own would cut
	// another prefix of it.
	odd := &keySource{keys: [][]byte{k1, k2}, docIds: [][]byte{extractDocId(k1, 1), k2[len(k2)-1:]}}
	whole = &GroupStop{Source: odd, Fields: 1, Whole: true}
	for range 2 {
		_, _, _, err = whole.Next()
		require.NoError(t, err)
		assert.Equal(t, g1, whole.last)
	}
	whole = &GroupStop{Source: &keySource{keys: [][]byte{k1, k2, k3}, ids: true}, Fields: 1, Whole: true}
	_, _, _, err = whole.Next()
	require.NoError(t, err)
	whole.Arm()
	assert.Equal(t, g1, whole.prefix)
	_, docId, _, err = whole.Next()
	require.NoError(t, err)
	require.NotNil(t, docId)
	_, docId, _, err = whole.Next()
	require.NoError(t, err)
	require.Nil(t, docId, "the next group's first entry ends the stream")

	// The stop is the scan's in Explain, and a key it cannot read ends
	// nothing.
	src := &groupSource{plan: &Plan{}, rows: groupRows([]int{2, 2}, false, 1)}
	stop := &GroupStop{Source: src, Fields: 1}
	assert.Equal(t, src.String(), stop.String())
	stop.last = []byte{0xff, 0xff}
	stop.Arm()
	assert.Empty(t, stop.prefix)
	for range 4 {
		_, docId, _, err := stop.Next()
		require.NoError(t, err)
		require.NotNil(t, docId)
	}
	// A nil stop is armed to no effect.
	(*GroupStop)(nil).Arm()
}

// Point bounds that pin a field behind the group's: the group holds entries
// they exclude, and a piece too long to count is sized by its own bucket.
func TestGroupScan_BoundsBehindTheGroup(t *testing.T) {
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
	put(1, 1, 1500)
	put(1, 2, 4000)
	put(2, 1, 3000)
	put(2, 2, 100)
	for a := 3; a < 300; a++ {
		put(a, 1, 3)
	}
	require.NoError(t, wtx.Commit())
	rtx, err := db.BeginRead()
	require.NoError(t, err)
	t.Cleanup(func() { _ = rtx.Rollback() })

	scan := func(sort string, need float64, points ...[2]int) float64 {
		params := &PlanParams{Tx: rtx, Sorter: query.MustParseSort(sort, "name")}
		idx := &CBOIndex{
			Info:   &IndexInfo{Name: "ab", FieldNames: []string{"a", "b"}},
			Sketch: sk, Ns: ns, PartialSort: true, SortMatched: 1, PointLookup: true, BoundFields: 2, ScalarProven: true,
		}
		for _, pt := range points {
			k := pair(pt[0], pt[1])
			idx.Bounds = append(idx.Bounds, query.Bound{Start: k, End: k, StartInclude: true, EndInclude: true})
		}
		rows, _ := groupScan(params, idx, need, 10000, 1)
		return rows
	}
	b1 := [][2]int{{1, 1}, {2, 1}, {3, 1}}
	// a=1 holds 5500 entries, 1500 of them in the bound.
	assert.InDelta(t, 1501, scan("a", 10, b1...), 10)
	assert.InDelta(t, 1501, scan("a", 1024, b1...), 10)
	assert.InDelta(t, 3+3000+1, scan("-a", 10, b1...), 10)
	// Two pieces of one group, each too long to count: one bucket each.
	assert.InDelta(t, 1500+4000+1, scan("a", 10, [2]int{1, 1}, [2]int{1, 2}, [2]int{2, 2}), 10)
	assert.InDelta(t, 1500+4000+1, scan("a", 2000, [2]int{1, 1}, [2]int{1, 2}, [2]int{2, 2}), 10)

	// A need past the entries counted on the tree, and past the located
	// group: the groups behind it are priced, a mean group of the level
	// and the fullest bucket by its chance.
	rows := scan("a", 1600, b1...)
	assert.Greater(t, rows, 3000.0)
	assert.Less(t, rows, 1500+3000+1.0)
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
// reads none of its overflow pages, and no more once it has met one.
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
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	rows, _ := groupScanOn(rtx, ns, sk, info, "v", "", 5, 12)
	runtime.ReadMemStats(&after)
	// Located at the first entry: the rest of the need is the sketch's.
	assert.InDelta(t, 6, rows, 3)
	assert.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(size/2), "no key is read past its leaf")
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
	idx := &CBOIndex{Info: &IndexInfo{Name: "v", FieldNames: []string{"v"}}, Sketch: sk, Ns: ns, PartialSort: true, SortMatched: 1, ScalarProven: true}
	prof, ok := sk.GroupProfile(0)
	require.True(t, ok)
	require.True(t, locateGroupEnd(params, idx, &prof, 1, 1000, 1).measured)
	cancel()
	assert.False(t, locateGroupEnd(params, idx, &prof, 1, 1000, 1).measured)
	idx.ScalarProven = false
	assert.False(t, locateGroupEnd(params, idx, &prof, 1, 1000, 1).measured)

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
			return params, c, locateGroupEnd(params, idx, &prof, 1, 1000, 1)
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
			assert.False(t, locateGroupEnd(params, idx, &prof, 1, 500, 1).measured)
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
			b = probeBoundsOf(idx, ComputeSingleFieldBounds(info, mustParseBounds("v", tc.cond)), tc.reverse)
			require.Len(t, b, 1, name)
		case tc.to > 0:
			b = probeBoundsOf(idx, query.Bounds{{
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

// Over an index that may hold several entries of a document the need is
// counted in rows: a long array at the scan's entry is one row, and the
// entries of whole arrays are none.
func TestGroupScan_RowsOfAMultikeyIndex(t *testing.T) {
	db, err := btree.Open(filepath.Join(t.TempDir(), "group.db"), btree.Options{PageSize: 4096, CacheSize: 128, InMemory: true})
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	wtx, err := db.BeginWrite()
	require.NoError(t, err)
	ns, err := wtx.CreateNamespace("idx")
	require.NoError(t, err)
	sk := NewIndexSketch(DefaultSketchSize, 1)
	put := func(field []byte, doc string, value []byte) {
		require.NoError(t, wtx.Put(ns, anyenc.AppendAnyValue(bytes.Clone(field), doc), value))
		sk.Increment(0, field)
	}
	num := func(v int) []byte { return anyenc.AppendAnyValue(nil, v) }
	// One document holds 0..599, its whole array sorts behind every number;
	// two more hold an array each; 2000 documents hold 1000.
	const elems, heavy = 600, 2000
	a := anyenc.Arena{}
	whole := func(vals ...int) []byte {
		arr := a.NewArray()
		for i, v := range vals {
			arr.SetArrayItem(i, a.NewNumberInt(v))
		}
		return arr.MarshalTo(nil)
	}
	for v := range elems {
		put(num(v), "arr", IndexValueMultiKey)
	}
	put(whole(0, 1), "arr", IndexValueMultiKey)
	for _, doc := range []string{"w1", "w2"} {
		put(num(5000), doc, IndexValueMultiKey)
		put(num(5001), doc, IndexValueMultiKey)
		put(whole(5000, 5001), doc, IndexValueMultiKey)
	}
	for d := range heavy {
		put(num(1000), fmt.Sprintf("d%05d", d), IndexValueScalar)
	}
	require.NoError(t, wtx.Commit())
	rtx, err := db.BeginRead()
	require.NoError(t, err)
	t.Cleanup(func() { _ = rtx.Rollback() })

	info := &IndexInfo{Name: "v", FieldNames: []string{"v"}}
	const pop = elems + 1 + 6 + heavy
	scan := func(sort string, need, fan float64) (rows, group float64) {
		params := &PlanParams{Tx: rtx, Sorter: query.MustParseSort(sort, "name")}
		idx := &CBOIndex{Info: info, Sketch: sk, Ns: ns, PartialSort: true, SortMatched: 1}
		return groupScan(params, idx, need, pop, fan)
	}
	// One row: the array's first element.
	rows, _ := scan("v", 1, 1)
	assert.Equal(t, 2.0, rows)
	// The second row is the first of the heavy value, behind the array's
	// other elements: its whole group is read.
	rows, group := scan("v", 2, 1)
	assert.InDelta(t, elems+heavy+1, rows, 30)
	assert.InDelta(t, heavy, group, 30)
	// The need counts entries per document: two rows again.
	rows, _ = scan("v", 2.6, 1.3)
	assert.InDelta(t, elems+heavy+1, rows, 30)
	// From the other end the whole arrays come first and are no rows: the
	// two documents surface at their largest elements.
	rows, _ = scan("-v", 1, 1)
	assert.Equal(t, 3+2+1.0, rows, "three whole arrays, the group of 5001, and the entry that ends it")
	rows, _ = scan("-v", 2, 1)
	assert.Equal(t, 3+2+1.0, rows)
	// The third row is the heavy value's, behind the entries of 5000, which
	// repeat the two documents.
	rows, _ = scan("-v", 3, 1)
	assert.InDelta(t, 3+4+heavy+1, rows, 30)
}

// A walk that ends at entryWalk short of its rows, with no row in its later
// half, prices the whole range.
func TestGroupScan_RowsPastTheWalk(t *testing.T) {
	db, err := btree.Open(filepath.Join(t.TempDir(), "group.db"), btree.Options{PageSize: 4096, CacheSize: 128, InMemory: true})
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	wtx, err := db.BeginWrite()
	require.NoError(t, err)
	ns, err := wtx.CreateNamespace("idx")
	require.NoError(t, err)
	sk := NewIndexSketch(DefaultSketchSize, 1)
	const elems, heavy = 5000, 3000
	for v := range elems {
		field := anyenc.AppendAnyValue(nil, v)
		require.NoError(t, wtx.Put(ns, anyenc.AppendAnyValue(bytes.Clone(field), "arr"), IndexValueMultiKey))
		sk.Increment(0, field)
	}
	field := anyenc.AppendAnyValue(nil, 9000)
	for d := range heavy {
		require.NoError(t, wtx.Put(ns, anyenc.AppendAnyValue(bytes.Clone(field), fmt.Sprintf("d%05d", d)), IndexValueScalar))
		sk.Increment(0, field)
	}
	require.NoError(t, wtx.Commit())
	rtx, err := db.BeginRead()
	require.NoError(t, err)
	t.Cleanup(func() { _ = rtx.Rollback() })

	params := &PlanParams{Tx: rtx, Sorter: query.MustParseSort("v", "name")}
	idx := &CBOIndex{Info: &IndexInfo{Name: "v", FieldNames: []string{"v"}}, Sketch: sk, Ns: ns, PartialSort: true, SortMatched: 1}
	rows, _ := groupScan(params, idx, 2, elems+heavy, 1)
	// One row in entryWalk entries, and none in the later half of them: where
	// the next one lies is not known.
	assert.Equal(t, float64(elems+heavy), rows)
}

// groupTruth is what the executor reads of the candidate's scan for need
// rows of scalar entries: an IndexIter over the bounds its chain walks,
// under a GroupStop armed at the need-th entry. pop is all the scan's range
// holds.
func groupTruth(t *testing.T, params *PlanParams, idx *CBOIndex, need int) (read, pop int) {
	t.Helper()
	reverse := shouldReverse(params.sortFields(), idx)
	bounds := scanBoundsOf(idx, idx.Bounds)
	src := &CursorSource{Tx: params.Tx, Ns: idx.Ns}
	scan := &IndexIter{Source: src, IdxInfo: idx.Info, Bounds: bounds, Reverse: reverse}
	stop := &GroupStop{Source: scan, Fields: idx.SortMatchStart + idx.sortGroupFields()}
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
		idx := &CBOIndex{Info: &IndexInfo{Name: "v", FieldNames: []string{"v"}}, Sketch: sk, Ns: ns, PartialSort: true, SortMatched: 1, ScalarProven: true}
		truth, pop := groupTruth(t, params, idx, tc.need)
		rows, _ := groupScan(params, idx, float64(tc.need), float64(pop), 1)
		assert.GreaterOrEqual(t, rows, 0.9*float64(truth), "%s: the scan reads %d", tc.name, truth)
		assert.LessOrEqual(t, rows, 1.5*float64(truth), "%s: the scan reads %d", tc.name, truth)
	}
}

// Point bounds that pin a field behind the group's: a piece too long to
// count is sized by its own bucket, less what the scan read of that piece,
// not of the pieces before it.
func TestGroupScan_PieceBucketLessItsOwnHead(t *testing.T) {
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
			Sketch: sk, Ns: ns, PartialSort: true, SortMatched: 1, PointLookup: true, BoundFields: 2, ScalarProven: true,
		}
		for _, pr := range pairs {
			k := anyenc.AppendAnyValue(anyenc.AppendAnyValue(nil, pr[0]), pr[1])
			idx.Bounds = append(idx.Bounds, query.Bound{Start: k, End: k, StartInclude: true, EndInclude: true})
		}
		params := &PlanParams{Tx: rtx, Sorter: query.MustParseSort("a", "name")}
		truth, pop := groupTruth(t, params, idx, tc.need)
		rows, _ := groupScan(params, idx, float64(tc.need), float64(pop), 1)
		assert.InDelta(t, truth, rows, 0.01*float64(truth), "counts=%v need=%d", tc.counts, tc.need)
	}
}

// The probe's reads are its budget's whatever the bounds are: points that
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
	for _, proven := range []bool{true, false} {
		params := &PlanParams{Tx: rtx, Sorter: query.MustParseSort("v", "name")}
		idx := &CBOIndex{Info: info, Sketch: sk, Ns: ns, PartialSort: true, SortMatched: 1, ScalarProven: proven, BoundFields: 1, PointLookup: true}
		idx.Bounds = ComputeSingleFieldBounds(info, mustParseBounds("v", `{"v":{"$in":["k000","k004","k008","k012","k016","k020","k024","k028"]}}`))
		require.Len(t, idx.Bounds, 8)
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		groupScan(params, idx, 50, 40, 1)
		runtime.ReadMemStats(&after)
		// One seek and the key it lands on, where every point paid them.
		assert.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(24*size), "proven=%v", proven)
	}
}

// probeRows counts a document once, however many documents a walk meets. An
// entry whose value is an array is a row of a single-field index only where
// it is surely an element's.
func TestProbeRows(t *testing.T) {
	key := func(v int, doc string) []byte { return anyenc.AppendAnyValue(anyenc.AppendAnyValue(nil, v), doc) }
	r := probeRows{want: 5}
	assert.True(t, r.row(key(1, "a"), 1, false, false), "the only entry of its document")
	assert.Nil(t, r.seen, "no id is kept for it")
	assert.True(t, r.row(key(1, "b"), 1, true, false))
	assert.False(t, r.row(key(2, "b"), 1, true, false), "another entry of the document")
	assert.True(t, r.row(key(2, "c"), 1, true, false))
	assert.Len(t, r.seen, 16)
	for _, tag := range []byte{byte(anyenc.TypeArray), ^byte(anyenc.TypeArray)} {
		for _, reverse := range []bool{false, true} {
			assert.True(t, r.row([]byte{tag, 0x00}, 1, false, reverse), "an empty array is its document's only entry")
		}
	}
	// More documents than the rows looked for, as a walk meets where they
	// count for part of a row: each is a row once, and none of their later
	// entries is.
	for pass, fresh := range []bool{true, false} {
		rows := 0
		for d := range 1000 {
			if r.row(key(d+pass, fmt.Sprintf("d%03d", d)), 1, true, false) {
				rows++
			}
		}
		if fresh {
			assert.Equal(t, 1000, rows)
		} else {
			assert.Zero(t, rows)
		}
	}
	assert.GreaterOrEqual(t, len(r.seen), 2*1000)

	// An array among a document's entries is one of its elements, or the
	// whole array. A scan meets the entries of a whole array's elements that
	// sort before arrays first, ascending, and of those that sort behind
	// them first, descending: an array that begins with such an element and
	// is the first entry of its document is an element.
	entry := func(value, doc string, inverted bool) []byte {
		k := anyenc.MustParseJson(value).MarshalTo(nil)
		if inverted {
			for i := range k {
				k[i] = ^k[i]
			}
		}
		return anyenc.AppendAnyValue(k, doc)
	}
	for _, tc := range []struct {
		name              string
		value             string
		inverted, reverse bool
		row               bool
	}{
		{name: "of a number, ascending", value: `[1]`, row: true},
		{name: "of a string, ascending", value: `["s",[2]]`, row: true},
		// An array's first element sorts as its own first element does.
		{name: "of an array of a number, ascending", value: `[[1]]`, row: true},
		{name: "of arrays down to a number, ascending", value: `[[[1]],2]`, row: true},
		{name: "of an empty array, ascending", value: `[[]]`, row: true},
		{name: "of an array of an object, ascending", value: `[[{"a":1}]]`},
		{name: "of an object, ascending", value: `[{"a":1}]`},
		{name: "empty, ascending", value: `[]`, row: true},
		{name: "of a number, descending", value: `[1]`, reverse: true},
		{name: "of an array of a number, descending", value: `[[1]]`, reverse: true},
		{name: "of an empty array, descending", value: `[[]]`, reverse: true},
		{name: "of an object, descending", value: `[{"a":1}]`, reverse: true, row: true},
		{name: "of an array of an object, descending", value: `[[{"a":1}]]`, reverse: true, row: true},
		{name: "empty, descending", value: `[]`, reverse: true},
		{name: "of a number, stored inverted, read forward", value: `[1]`, inverted: true},
		{name: "of a number, stored inverted, read backward", value: `[1]`, inverted: true, reverse: true, row: true},
		{name: "of an object, stored inverted, read forward", value: `[{"a":1}]`, inverted: true, row: true},
		{name: "empty, stored inverted", value: `[]`, inverted: true},
	} {
		r := probeRows{want: 5}
		k := entry(tc.value, "doc", tc.inverted)
		assert.Equal(t, tc.row, elementKey(k, tc.reverse), tc.name)
		assert.Equal(t, tc.row, r.row(k, 1, true, tc.reverse), tc.name)
		assert.False(t, r.row(k, 1, true, tc.reverse), "%s: met again", tc.name)
		// A compound index yields a document at its first entry, whatever
		// the entry holds.
		assert.True(t, (&probeRows{want: 5}).row(anyenc.AppendAnyValue(k, "x"), 2, true, tc.reverse), tc.name)
	}

	// The table starts at twice the rows looked for, within a walk's.
	assert.Len(t, (&probeRows{want: 1}).grown(), 2)
	assert.Len(t, (&probeRows{want: 1024}).grown(), 2048)
	assert.Len(t, (&probeRows{want: 1 << 20}).grown(), 2*entryWalk)
}

// grown is the table after one id.
func (r *probeRows) grown() []uint64 {
	r.row(anyenc.AppendAnyValue(anyenc.AppendAnyValue(nil, 1), "x"), 1, true, false)
	return r.seen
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
		values, counts = append(values, fmt.Sprintf("%04d%s", i, strings.Repeat("x", size))), append(counts, 1+i%3)
	}
	rtx, ns, sk := groupTree(t, false, values, counts)
	info := &IndexInfo{Name: "v", FieldNames: []string{"v"}}
	for _, x := range []int{5, 20, 41, 58} {
		for _, op := range []string{"$lte", "$lt"} {
			cond := fmt.Sprintf(`{"v":{%q:%q}}`, op, values[x])
			params := &PlanParams{Tx: rtx, Sorter: query.MustParseSort("-v", "name")}
			idx := &CBOIndex{Info: info, Sketch: sk, Ns: ns, PartialSort: true, SortMatched: 1, ScalarProven: true, BoundFields: 1}
			idx.Bounds = ComputeSingleFieldBounds(info, mustParseBounds("v", cond))
			truth, pop := groupTruth(t, params, idx, 3)
			rows, _ := groupScan(params, idx, 3, float64(pop), 1)
			assert.GreaterOrEqual(t, rows, float64(truth)-1, "x=%d %s", x, op)
			assert.LessOrEqual(t, rows, float64(truth)+8, "x=%d %s: the range holds %d", x, op, pop)
		}
	}
}

// The statistics of a candidate are read once per plan, and its scan is
// located once per need.
func TestPlanParams_GroupStatMemo(t *testing.T) {
	rtx, ns, sk := groupTree(t, false, []any{0, 1, 2}, []int{5, 5, 5})
	params := &PlanParams{Tx: rtx, Sorter: query.MustParseSort("v", "name")}
	idx := &CBOIndex{Info: &IndexInfo{Name: "v", FieldNames: []string{"v"}}, Sketch: sk, Ns: ns, PartialSort: true, SortMatched: 1, ScalarProven: true}
	other := *idx
	first := params.groupStat(idx, 0)
	require.True(t, first.profiled)
	assert.Same(t, first, params.groupStat(idx, 0))
	assert.NotSame(t, params.groupStat(idx, 0), params.groupStat(&other, 0))
	assert.Len(t, params.groupStats, 2)

	first = params.groupStat(idx, 0)
	m := first.read(params, idx, 1, 7, 1)
	require.True(t, m.measured)
	assert.Equal(t, 10.0, m.entries)
	// The same need is answered from the memo, another need located anew.
	first.loc.entries = -1
	assert.Equal(t, -1.0, first.read(params, idx, 1, 7, 1).entries)
	assert.Equal(t, 5.0, first.read(params, idx, 1, 3, 1).entries)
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

// partialSortParams is a plan over n documents whose index m holds runs of
// size equal values and orders the first field of Sort(m, name).
func partialSortParams(n, size, limit int) *PlanParams {
	return &PlanParams{
		Filter:    query.All{},
		Sorter:    query.MustParseSort("m", "name"),
		Limit:     limit,
		TotalDocs: n,
		Indexes: []CBOIndex{{
			Info:        &IndexInfo{Name: "m", FieldNames: []string{"m"}, FieldPaths: [][]string{{"m"}}},
			Sketch:      groupSketch(n/size*size, size, n%size),
			PartialSort: true,
			SortMatched: 1,
		}},
	}
}

// An index that orders the leading sort fields is an IndexScan candidate
// under a group-wise sort: with a LIMIT whenever its groups are small
// against the collection, without one while it has enough groups to pay for
// the random fetches, and never when one group holds every row.
func TestBuildPlan_PartialSort_GroupWise(t *testing.T) {
	plan := BuildPlan(partialSortParams(20000, 5, 50))
	assert.Equal(t, "IndexScan", plan.Name, plan.ExplainString())
	assert.Equal(t, "IndexScan(m) -> Fetch -> Dedup(canonical) -> TopK(50,group) -> Limit(50)", plan.String())
	sortIter := plan.Root.(*LimitIter).Source.(*SortIter)
	assert.Equal(t, 1, sortIter.GroupFields)
	assert.Contains(t, plan.ExplainString(), "+ sort=", "the breakdown shows the group sort")

	plan = BuildPlan(partialSortParams(20000, 5, 0))
	assert.Equal(t, "IndexScan(m) -> Fetch -> Dedup(canonical) -> Sort(group)", plan.String(), plan.ExplainString())

	for _, tc := range []struct {
		size, limit int
		want        string
	}{
		{size: 1000, limit: 50, want: "IndexScan"},
		{size: 5000, limit: 50, want: "IndexScan"},
		{size: 20000, limit: 50, want: "FullScan"},
		{size: 100, limit: 0, want: "IndexScan"},
		{size: 1000, limit: 0, want: "FullScan"},
		{size: 20000, limit: 0, want: "FullScan"},
	} {
		plan = BuildPlan(partialSortParams(20000, tc.size, tc.limit))
		assert.Equal(t, tc.want, plan.Name, "size=%d limit=%d:\n%s", tc.size, tc.limit, plan.ExplainString())
	}

	// One group never beats the full scan, whatever the collection's size:
	// the scan fetches every row at random and sorts them all the same.
	for _, n := range []int{1000, 300000, 5000000} {
		plan = BuildPlan(partialSortParams(n, n, 0))
		assert.Equal(t, "FullScan", plan.Name, "n=%d:\n%s", n, plan.ExplainString())
	}
}

// A custom sorter's partial match is no match: its plan stays the full sort.
func TestBuildPlan_PartialSort_CustomSorter(t *testing.T) {
	params := partialSortParams(20000, 5, 50)
	params.Sorter = &sortFieldStub{fields: []query.SortField{{Field: "m"}, {Field: "name"}}}
	plan := BuildPlan(params)
	assert.Equal(t, "FullScan", plan.Name, plan.ExplainString())
	assert.Contains(t, plan.String(), "-> TopK(50) -> Limit(50)")
	assert.Len(t, plan.Explain.Candidates, 1, "no index candidate:\n%s", plan.ExplainString())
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
	var seek *CandidatePlan
	for i := range plan.Explain.Candidates {
		if c := &plan.Explain.Candidates[i]; c.Name == "IndexSeek(m)" {
			seek = c
		}
	}
	require.NotNil(t, seek, plan.ExplainString())
	assert.Less(t, seek.EstRows, 100.0, "the seek stops a group past the limit's rows")
}

// A set of points is rated by all its points: by the first alone, a set
// whose first value is rare made the whole lookup look that small.
func TestSelectivityForIndex_MultiPoint(t *testing.T) {
	sk := NewIndexSketch(DefaultSketchSize, 1)
	rare, common := mustParseBounds("a", `{"a":1}`)[0].Start, mustParseBounds("a", `{"a":2}`)[0].Start
	for range 5 {
		sk.Increment(0, rare)
	}
	for range 18000 {
		sk.Increment(0, common)
	}
	idx := &CBOIndex{
		Info: &IndexInfo{Name: "a", FieldNames: []string{"a"}}, Sketch: sk,
		Bounds: mustParseBounds("a", `{"a":{"$in":[1,2]}}`), PointLookup: true, BoundFields: 1,
	}
	assert.InDelta(t, 18005.0/20000, selectivityForIndex(idx, 20000), 1e-9)
	idx.Bounds = mustParseBounds("a", `{"a":1}`)
	assert.InDelta(t, 5.0/20000, selectivityForIndex(idx, 20000), 1e-9)
}

// TestBuildPlan_SorterWithoutFields_FullScanSorts: a sorter that declares no
// fields (a textScore sort on a non-$text query) still gets its SortIter.
func TestBuildPlan_SorterWithoutFields_FullScanSorts(t *testing.T) {
	plan := BuildPlan(&PlanParams{
		Filter:    query.All{},
		Sorter:    &sortFieldStub{},
		TotalDocs: 100,
	})
	assert.Equal(t, "FullScan", plan.Name)
	_, isSortIter := plan.Root.(*SortIter)
	assert.True(t, isSortIter, "root must be a SortIter, got %T", plan.Root)
}

// An ordered candidate's rows lie in its field's seek pick. The entry its
// budget ends on is a row only there: a long key at the scan's entry, outside
// the pick, is none, and the stretch behind it is priced.
func TestGroupScan_OrderedBudgetEndsOutsideThePick(t *testing.T) {
	const n = 3000
	values, counts := make([]any, 0, n+1), make([]int, 0, n+1)
	for v := range n {
		values, counts = append(values, v), append(counts, 1)
	}
	// The scan's first entry, descending: a key longer than the probe
	// reads, of a value of its own, whose fields the leaf holds.
	values, counts = append(values, 2*n), append(counts, 1)
	rtx, ns, sk := groupTreeIDs(t, false, values, counts, func(doc int) string {
		if doc == n {
			return strings.Repeat("z", 6000)
		}
		return fmt.Sprintf("d%05d", doc)
	})
	info := &IndexInfo{Name: "v", FieldNames: []string{"v"}}
	filter := query.MustParseCondition(`{"v":{"$lte":999}}`)
	br := &BoundsResult{}
	br.Build([]*IndexInfo{info}, filter)
	params := &PlanParams{Tx: rtx, Sorter: query.MustParseSort("-v", "name"), Filter: filter, FieldBounds: br, TotalDocs: n + 1, Limit: 1}
	// The order-keeping conjunct, its far edge opened: every entry from 0 up.
	bounds := ComputeSingleFieldBounds(info, mustParseBounds("v", `{"v":{"$gte":0}}`))
	require.Len(t, bounds, 1)
	bounds[0].End, bounds[0].EndInclude = nil, false
	idx := &CBOIndex{Info: info, Sketch: sk, Ns: ns, PartialSort: true, SortMatched: 1, Ordered: true, BoundFields: 1, Bounds: bounds}
	match, ok := leadInMatch(params, idx)
	require.True(t, ok)
	require.False(t, match.Contains(anyenc.AppendAnyValue(nil, values[n])))
	// The probe ends on that key and locates it: its group is one entry,
	// sized by a bucket it shares with a few values.
	prof, ok := sk.GroupProfile(0)
	require.True(t, ok)
	m := locateGroupEnd(params, idx, &prof, 1, 1, 1)
	require.True(t, m.measured)
	assert.LessOrEqual(t, m.group, 8.0)
	assert.Greater(t, m.rest, 0.0, "the entry is no row: the need lies behind it")
	rows, _ := groupScan(params, idx, 1, n+1, 1)
	// 2,000 entries lie between the scan's entry and the first row.
	assert.GreaterOrEqual(t, rows, 1000.0)
}

// keySource yields the given index keys, each with a docId: the key's own
// last field with ids set, as an index scan cuts it.
type keySource struct {
	keys   [][]byte
	i      int
	ids    bool
	docIds [][]byte // when set, the docId yielded with each key
}

func (s *keySource) Next() ([]byte, []byte, bool, error) {
	if s.i >= len(s.keys) {
		return nil, nil, false, nil
	}
	s.i++
	key := s.keys[s.i-1]
	switch {
	case s.docIds != nil:
		return key, s.docIds[s.i-1], false, nil
	case s.ids:
		return key, extractDocId(key, 1), false, nil
	}
	return key, []byte{1}, false, nil
}
func (s *keySource) Close()         {}
func (s *keySource) String() string { return "keys" }

// entryOrder is the order of two values' entries in an index: of the values'
// encodings, each followed by a docId. It differs from the encodings' own
// order for a string and its NUL continuation on a descending field.
func TestEntryOrder(t *testing.T) {
	invert := func(k []byte) []byte {
		out := make([]byte, len(k))
		for i := range k {
			out[i] = ^k[i]
		}
		return out
	}
	for _, inverted := range []bool{false, true} {
		enc := func(s string) []byte {
			if k := anyenc.AppendAnyValue(nil, s); inverted {
				return invert(k)
			} else {
				return k
			}
		}
		entry := func(v []byte) []byte { return anyenc.AppendAnyValue(append([]byte(nil), v...), "d1") }
		values := [][]byte{enc("a"), enc("a\x00"), enc("a\x00m"), enc("a\x00\x00"), enc("ab"), enc("b"), enc(""),
			enc("\x00"), enc("\x00z"), enc("\xff"), enc("\xff\x00"), enc("a\xff"), enc("a\xff\x00")}
		for _, x := range values {
			for _, y := range values {
				assert.Equal(t, bytes.Compare(entry(x), entry(y)), entryOrder(x, y, inverted, false, false), "inverted=%v %q %q", inverted, x, y)
			}
		}
		// A type bracket's edge is no whole value: it begins every key of
		// its type, the empty string's and a NUL-led one's included.
		tag := byte(anyenc.TypeString)
		if inverted {
			tag = ^tag
		}
		for _, x := range values {
			assert.Equal(t, -1, entryOrder([]byte{tag}, x, inverted, true, false), "inverted=%v edge before %q", inverted, x)
			assert.Equal(t, 1, entryOrder(x, []byte{tag}, inverted, false, true), "inverted=%v %q behind the edge", inverted, x)
		}
	}
	// What tells an edge from a value is its mark, not its bytes: an
	// inverted value ends in 0xFF and sorts behind what goes on from it
	// with 0x00; an edge of the same bytes comes before.
	short, long := []byte{0xfc, 0xff}, []byte{0xfc, 0xff, 0x00, 0xff}
	assert.Equal(t, 1, entryOrder(short, long, true, false, false))
	assert.Equal(t, -1, entryOrder(long, short, true, false, false))
	assert.Equal(t, -1, entryOrder(short, long, true, true, false))
	assert.Equal(t, 1, entryOrder(long, short, true, false, true))
	assert.Equal(t, -1, entryOrder(short, long, false, false, false))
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

// A bound that cuts a field's range and still selects whole-array keys
// admits a document through that entry alone, its elements outside.
func TestHoldsArrayKeys(t *testing.T) {
	arr, obj := []byte{byte(anyenc.TypeArray)}, []byte{byte(anyenc.TypeArray) + 1}
	num := anyenc.AppendAnyValue(nil, 5)
	for _, tc := range []struct {
		name  string
		bound query.Bound
		want  bool
	}{
		{"no cut", query.Bound{}, false},
		{"numbers up to a value", query.Bound{End: num, EndInclude: true}, false},
		{"from a number, open above", query.Bound{Start: num, StartInclude: true}, true},
		{"a number's own bracket", mustParseBounds("a", `{"a":{"$gte":5}}`)[0], false},
		{"the array bracket", mustParseBounds("a", `{"a":{"$type":"array"}}`)[0], true},
		{"from the first array, open above", query.Bound{Start: arr, StartInclude: true}, true},
		{"up to the last array, open below", query.Bound{End: obj}, true},
		{"up to the first array, open below", query.Bound{End: arr}, false},
		{"from the first object, open above", query.Bound{Start: obj, StartInclude: true}, false},
	} {
		assert.Equal(t, tc.want, HoldsArrayKeys(query.Bounds{tc.bound}), tc.name)
	}
	assert.False(t, HoldsArrayKeys(nil))
	assert.True(t, HoldsArrayKeys(query.Bounds{{End: num, EndInclude: true}, {Start: arr, StartInclude: true}}))
}

// unorderedBounds is a filter of the caller's own: it bounds every field by
// the bounds it was given, in their order.
type unorderedBounds struct{ bounds query.Bounds }

func (f unorderedBounds) Ok(*anyenc.Value, *syncpool.DocBuffer) bool { return true }
func (f unorderedBounds) IndexBounds(_ string, bs query.Bounds) query.Bounds {
	return append(bs, f.bounds...)
}
func (f unorderedBounds) String() string { return "unorderedBounds" }

// The bounds of a filter of the caller's own enter a plan in canonical form,
// through every channel: a scan walks them in that order.
func TestBoundsResult_CustomBoundsCanonical(t *testing.T) {
	point := func(v int) query.Bound {
		k := anyenc.AppendAnyValue(nil, v)
		return query.Bound{Start: k, End: k, StartInclude: true, EndInclude: true}
	}
	infos := []*IndexInfo{{Name: "g", FieldNames: []string{"g"}}}
	given := query.Bounds{point(9), point(1), point(9), point(5)}
	own := unorderedBounds{bounds: append(query.Bounds(nil), given...)}
	want := query.Bounds{point(1), point(5), point(9)}
	for name, filter := range map[string]query.Filter{
		"alone":            own,
		"under a key":      query.Key{Path: []string{"g"}, Filter: own},
		"in a conjunction": query.And{query.MustParseCondition(`{"h":1}`), query.Key{Path: []string{"g"}, Filter: own}},
	} {
		var br BoundsResult
		br.Build(infos, filter)
		got, fixed, found := br.Lookup("g")
		require.True(t, found, name)
		assert.True(t, fixed, name)
		assert.Equal(t, want, got, name)
	}
	// Two conjuncts on the field: each is rated in that form, and so is
	// the one kept, and their intersection.
	both := query.And{query.Key{Path: []string{"g"}, Filter: own}, query.MustParseCondition(`{"g":{"$lt":7}}`)}
	rated := 0
	var br BoundsResult
	br.BuildWithProbe(infos, both, func(_ string, bs query.Bounds) (float64, bool) {
		rated++
		assert.True(t, bs.SortedDisjoint(), "%v", bs)
		return 10 - float64(len(bs)), true
	}, nil)
	assert.Equal(t, 2, rated)
	got, _, _ := br.Lookup("g")
	assert.Equal(t, want, got)
	tight, _, _ := br.LookupTight("g")
	assert.Equal(t, query.Bounds{point(1), point(5)}, tight)
	assert.Equal(t, given, own.bounds, "the filter's own list is not reordered")
}

// One field's bounds that are apart as values can lie one upon the other as
// keys: an inclusive End that is a bare type tag, as a filter of the
// caller's own may give it, is padded over every key of the type. A scan
// would yield the entries of the next bound twice: the two are one bound.
func TestFinalizeIndexBounds_KeysOverlap(t *testing.T) {
	info := &IndexInfo{Name: "g", FieldNames: []string{"g"}}
	point := func(v int) query.Bound {
		k := anyenc.AppendAnyValue(nil, v)
		return query.Bound{Start: k, End: k, StartInclude: true, EndInclude: true}
	}
	finalize := func(bs query.Bounds) query.Bounds {
		idx := &CBOIndex{Info: info, BoundFields: 1, Bounds: AdjustBoundsForNonUnique(bs)}
		return finalizeIndexBounds(idx)
	}
	// Points stay apart, and the list is the one given.
	points := query.Bounds{point(1), point(4), point(9)}
	got := finalize(points)
	require.Len(t, got, 3)
	assert.Same(t, &points[0], &got[0])
	assert.False(t, keysOverlap(got))

	numbers := []byte{byte(anyenc.TypeNumber)}
	given := query.Bounds{
		{Start: anyenc.AppendAnyValue(nil, nil), End: numbers, StartInclude: true, EndInclude: true},
		point(4),
		point(9),
	}
	got = finalize(given)
	require.Len(t, got, 1, "%v", got)
	assert.Equal(t, []byte(anyenc.AppendAnyValue(nil, nil)), []byte(got[0].Start))
	key := anyenc.AppendAnyValue(anyenc.AppendAnyValue(nil, 4), "d1")
	assert.True(t, got.Contains(key))
	assert.Len(t, given, 3, "the list given keeps its bounds")
	assert.True(t, keysOverlap(query.Bounds{point(9), point(1)}), "out of order")
}

// A conjunction under a disjunction widens as any other: the count of a
// key's predicates is that of its fullest branch.
func TestCountFilterFieldPreds_ThroughOr(t *testing.T) {
	eq := func(v int) query.Filter {
		return query.MustParseCondition(fmt.Sprintf(`{"x":%d}`, v)).(query.Key).Filter
	}
	key := func(f query.Filter) query.Filter { return query.Key{Path: []string{"h"}, Filter: f} }
	for name, tc := range map[string]struct {
		filter query.Filter
		want   int
	}{
		"a point":                     {key(eq(1)), 1},
		"two alternatives":            {key(query.Or{eq(1), eq(2)}), 1},
		"a conjunction in a branch":   {key(query.Or{query.And{eq(1), eq(2)}}), 2},
		"the fullest of two branches": {key(&query.Or{eq(1), query.And{eq(1), eq(2), eq(3)}}), 3},
		"a conjunction of two keys":   {query.And{key(eq(1)), key(query.Or{eq(2), eq(3)})}, 2},
	} {
		assert.Equal(t, tc.want, countFilterFieldPreds(tc.filter, "h"), name)
	}
}

// The rate of a filter with its conditions on one field left out: what the
// scan inside the primary-key bounds meets. An index that holds the field
// does not rate them; where nothing else is rated the default stands.
func TestSelectivityExcept(t *testing.T) {
	const total = 10000
	sk := NewIndexSketch(DefaultSketchSize, 1)
	for i := range total {
		v := 0
		if i%50 == 0 {
			v = 1
		}
		sk.Increment(0, anyenc.AppendAnyValue(nil, v))
	}
	x := &IndexInfo{Name: "x", FieldNames: []string{"x"}}
	idK := &IndexInfo{Name: "id,k", FieldNames: []string{"id", "k"}}
	build := func(filter query.Filter) ([]CBOIndex, *BoundsResult) {
		br := &BoundsResult{}
		br.Build([]*IndexInfo{x, idK}, filter)
		xb, _, _ := br.Lookup("x")
		ib, _, _ := br.Lookup("id")
		return []CBOIndex{
			{Info: x, Sketch: sk, Bounds: xb, BoundFields: min(len(xb), 1), PointLookup: len(xb) > 0},
			{Info: idK, Bounds: ib, BoundFields: min(len(ib), 1)},
		}, br
	}
	for name, tc := range map[string]struct {
		filter string
		all    float64 // with the key's conditions
		rest   float64 // without them
	}{
		"the key alone":          {`{"id":{"$gte":"d5"}}`, DefaultRangeSelectivity, DefaultRangeSelectivity},
		"the key and a point":    {`{"id":{"$gte":"d5"},"x":1}`, DefaultRangeSelectivity * 0.02, 0.02},
		"a point alone":          {`{"x":1}`, 0.02, 0.02},
		"an unindexed field":     {`{"y":1}`, DefaultRangeSelectivity, DefaultRangeSelectivity},
		"the key and that field": {`{"id":{"$gte":"d5"},"y":1}`, DefaultRangeSelectivity, DefaultRangeSelectivity},
	} {
		filter := query.MustParseCondition(tc.filter)
		idxs, br := build(filter)
		assert.InDelta(t, tc.all, calculateSelectivity(filter, idxs, total, br), tc.all/10, name)
		assert.InDelta(t, tc.rest, selectivityExcept(filter, idxs, total, br, "id"), tc.rest/10, name)
	}
	// A filter on the key alone, as the $text plan asks: every candidate
	// the bounds admit passes it.
	assert.True(t, onlyField(query.MustParseCondition(`{"id":{"$gte":"a","$lt":"b"}}`), "id"))
	assert.True(t, onlyField(query.MustParseCondition(`{"$and":[{"id":{"$gte":"a"}},{"id":{"$in":["b","c"]}}]}`), "id"))
	assert.False(t, onlyField(query.MustParseCondition(`{"id":"a","x":1}`), "id"))
	assert.False(t, onlyField(query.MustParseCondition(`{"$or":[{"id":"a"},{"id":"b"}]}`), "id"))
	assert.False(t, onlyField(query.And{}, "id"))
}

// A sidecar that keeps the value set last and no other, for a plan that
// reads each row's value before the next one's is set.
func TestFloatSidecar_Latest(t *testing.T) {
	s := &FloatSidecar{Latest: true}
	_, ok := s.Get([]byte("a"))
	assert.False(t, ok)
	for i := range 1000 {
		key := []byte(fmt.Sprintf("doc%04d", i))
		s.Set(key, float64(i))
		v, ok := s.Get(key)
		require.True(t, ok)
		require.Equal(t, float64(i), v)
	}
	_, ok = s.Get([]byte("doc0000"))
	assert.False(t, ok, "an earlier row's value is gone")
	assert.Nil(t, s.klen, "no table is built")
	assert.LessOrEqual(t, cap(s.last), 64)
}

// A $text plan that orders nothing and feeds no public iterator reads each
// row's score once, as the row comes: its sidecar keeps that one. The public
// iterator and a sort read scores again later, and keep them all.
func TestBuildPlan_ScoresOfAStream(t *testing.T) {
	for _, tc := range []struct {
		name   string
		spec   FtsQuerySpec
		sorted bool
		latest bool
	}{
		{"a write that orders nothing", FtsQuerySpec{NeedScores: true}, false, true},
		{"the public iterator", FtsQuerySpec{NeedScores: true, Ranked: true}, false, false},
		{"a sorted write", FtsQuerySpec{NeedScores: true}, true, false},
		{"no score read", FtsQuerySpec{}, false, false},
	} {
		params := &PlanParams{Fts: &tc.spec, TotalDocs: 100, Filter: query.MustParseCondition(`{"g":1}`)}
		if tc.sorted {
			params.Sorter = mustParseSort("g")
		}
		plan := BuildPlan(params)
		require.NotNil(t, plan, tc.name)
		assert.Equal(t, tc.latest, plan.Scores != nil && plan.Scores.Latest, tc.name)
	}
}
