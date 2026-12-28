package test

import (
	"context"
	"fmt"
	"math"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-store/v2/internal/pipeperf"
	"github.com/anyproto/any-store/v2/internal/qplanner"
	"github.com/anyproto/any-store/v2/query"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// --- from planner_selection_test.go ---

func TestIndex_PlannerSelection_UniquePreferred(t *testing.T) {
	// Unique index gets +1 weight bonus, so it should be preferred
	// over a non-unique index on the same field.
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(t, err)

	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Name: "a_nouni", Fields: []string{"a"}}))
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Name: "a_uni", Fields: []string{"a"}, Unique: true}))

	for i := range 100 {
		doc := anyenc.MustParseJson(fmt.Sprintf(`{"id":%d,"a":%d}`, i, i))
		require.NoError(t, coll.Insert(ctx, doc))
	}

	explain, err := coll.Find(`{"a":42}`).Explain(ctx)
	require.NoError(t, err)
	t.Log("Plan:", explain.Sql)

	// Unique index should have higher weight and be picked
	// Unique + point lookup → CoverLookup
	assert.Contains(t, explain.Sql, "CoverLookup(a_uni)")

	// Verify the unique index is the one used
	require.True(t, len(explain.Indexes) >= 2)
	assert.Equal(t, "a_uni", explain.Indexes[0].Name, "unique index should be used")
	assert.True(t, explain.Indexes[0].Used)

	// Verify correctness
	count, err := coll.Find(`{"a":42}`).Count(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, count)
}

func TestIndex_PlannerSelection_ReverseSortUsesIndex(t *testing.T) {
	// Descending sort with an ascending index should use reverse scan.
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(t, err)

	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"a"}}))

	for i := range 100 {
		doc := anyenc.MustParseJson(fmt.Sprintf(`{"id":%d,"a":%d}`, i, i))
		require.NoError(t, coll.Insert(ctx, doc))
	}

	// Sort descending: index stores ascending, so planner should set reverse=true
	explain, err := coll.Find(nil).Sort("-a").Limit(5).Explain(ctx)
	require.NoError(t, err)
	t.Log("Plan:", explain.Sql)

	// Should use IndexScan with reverse, not a Sort iterator
	assert.Contains(t, explain.Sql, "IndexScan(a)")
	assert.NotContains(t, explain.Sql, "-> Sort", "reverse sort should use index reverse scan, not in-memory sort")

	// Verify results are descending
	vals := collectField(t, coll.Find(nil).Sort("-a").Limit(5), "a")
	require.Len(t, vals, 5)
	for i := 1; i < len(vals); i++ {
		assert.True(t, vals[i-1] >= vals[i], "not reverse-sorted at position %d: %s < %s", i, vals[i-1], vals[i])
	}
}

func TestIndex_PlannerSelection_FilterAndSort_DifferentFields(t *testing.T) {
	// Filter on field A, sort on field B. The planner must choose:
	// either use index A for filtering (then in-memory sort on B),
	// or give up the filter index for sort coverage.
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(t, err)

	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"a"}}))
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"b"}}))

	for i := range 100 {
		doc := anyenc.MustParseJson(fmt.Sprintf(`{"id":%d,"a":%d,"b":%d}`, i, i%10, i%7))
		require.NoError(t, coll.Insert(ctx, doc))
	}

	// Filter on a=5, sort by b. Either way, results must be correct.
	explain, err := coll.Find(`{"a":5}`).Sort("b").Explain(ctx)
	require.NoError(t, err)
	t.Log("Plan:", explain.Sql)

	// Verify results are correct: all have a=5, sorted by b
	vals := collectField(t, coll.Find(`{"a":5}`).Sort("b"), "b")
	assert.Equal(t, 10, len(vals))
	for i := 1; i < len(vals); i++ {
		assert.True(t, vals[i-1] <= vals[i], "not sorted by b at %d: %s > %s", i, vals[i-1], vals[i])
	}

	// Now add a compound index on (a, b) and verify it covers both filter+sort
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"a", "b"}}))

	explain2, err := coll.Find(`{"a":5}`).Sort("b").Explain(ctx)
	require.NoError(t, err)
	t.Log("Plan with compound:", explain2.Sql)

	// Compound (a,b) should cover both filter and sort with no in-memory sort
	assert.Contains(t, explain2.Sql, "IndexScan(a,b)")
	assert.NotContains(t, explain2.Sql, "-> Sort")
}

func TestIndex_PlannerSelection_IndexHintOverride(t *testing.T) {
	// IndexHint boost overrides natural weight selection
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(t, err)

	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"a"}}))
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"b"}}))

	for i := range 100 {
		doc := anyenc.MustParseJson(fmt.Sprintf(`{"id":%d,"a":%d,"b":%d}`, i, i%10, i%7))
		require.NoError(t, coll.Insert(ctx, doc))
	}

	// Without hint, filter on both a and b — planner picks one naturally
	explainDefault, err := coll.Find(`{"a":5,"b":3}`).Explain(ctx)
	require.NoError(t, err)
	t.Log("Default plan:", explainDefault.Sql)

	// With hint boosting b by 100, force planner to use b
	explainHinted, err := coll.Find(`{"a":5,"b":3}`).
		IndexHint(anystore.IndexHint{IndexName: "b", Boost: 100}).
		Explain(ctx)
	require.NoError(t, err)
	t.Log("Hinted plan:", explainHinted.Sql)

	// Hinted plan should use index b as primary
	assert.Contains(t, explainHinted.Sql, "IndexScan(b)")

	// Verify the boosted index has highest weight
	require.True(t, len(explainHinted.Indexes) >= 2)
	assert.Equal(t, "b", explainHinted.Indexes[0].Name, "boosted index should be first (highest weight)")

	// Verify correctness is the same
	countDefault, err := coll.Find(`{"a":5,"b":3}`).Count(ctx)
	require.NoError(t, err)
	countHinted, err := coll.Find(`{"a":5,"b":3}`).
		IndexHint(anystore.IndexHint{IndexName: "b", Boost: 100}).
		Count(ctx)
	require.NoError(t, err)
	assert.Equal(t, countDefault, countHinted, "hinted and default should return same count")
}

func TestIndex_PlannerSelection_CompoundSortMatching(t *testing.T) {
	// Sort matching compound index order avoids in-memory sort;
	// mismatched direction or field order requires Sort iterator.
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(t, err)

	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"x", "y"}}))

	for i := range 50 {
		doc := anyenc.MustParseJson(fmt.Sprintf(`{"id":%d,"x":%d,"y":%d}`, i, i%10, i%7))
		require.NoError(t, coll.Insert(ctx, doc))
	}

	t.Run("matching order - no mem sort", func(t *testing.T) {
		explain, err := coll.Find(nil).Sort("x", "y").Explain(ctx)
		require.NoError(t, err)
		t.Log("Plan:", explain.Sql)
		assert.Contains(t, explain.Sql, "IndexScan(x,y)")
		assert.NotContains(t, explain.Sql, "-> Sort")
	})

	t.Run("reversed y direction - requires in-memory sort", func(t *testing.T) {
		// Mixed sort directions (x asc, y desc) cannot be produced by a single
		// plain index scan direction, so planner should add Sort iterator.
		explain, err := coll.Find(nil).Sort("x", "-y").Explain(ctx)
		require.NoError(t, err)
		t.Log("Plan:", explain.Sql)
		assert.Contains(t, explain.Sql, "Sort")
		// Verify results are returned (correctness)
		docs := collectDocs(t, coll.Find(nil).Sort("x", "-y"))
		assert.Len(t, docs, 50)
	})

	t.Run("wrong field order - uses full scan with sort", func(t *testing.T) {
		// Sort("y","x") with index (x,y): field order mismatch means the
		// index can't provide the required sort order. CBO correctly falls
		// back to FullScan + in-memory Sort.
		explain, err := coll.Find(nil).Sort("y", "x").Explain(ctx)
		require.NoError(t, err)
		t.Log("Plan:", explain.Sql)
		assert.Contains(t, explain.Sql, "Sort")
		// Verify results are returned (correctness)
		docs := collectDocs(t, coll.Find(nil).Sort("y", "x"))
		assert.Len(t, docs, 50)
	})
}

func TestIndex_PlannerSelection_FilterSortOnCompound_NoBothCovered(t *testing.T) {
	// Compound index (a, b): filter on a + sort on b should use the compound
	// index with no separate Sort iterator (ExactSort when filter pins a, sort on b).
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(t, err)

	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"a", "b"}}))

	for i := range 200 {
		doc := anyenc.MustParseJson(fmt.Sprintf(`{"id":%d,"a":%d,"b":%d}`, i, i%5, i%20))
		require.NoError(t, coll.Insert(ctx, doc))
	}

	// Filter a=2, sort by b. The compound index (a,b) first narrows by a,
	// and within each a=2 segment, entries are sorted by b.
	explain, err := coll.Find(`{"a":2}`).Sort("b").Explain(ctx)
	require.NoError(t, err)
	t.Log("Plan:", explain.Sql)

	assert.Contains(t, explain.Sql, "IndexScan(a,b)")

	// Verify results: all a=2, sorted by b (use numeric comparison)
	vals := collectField(t, coll.Find(`{"a":2}`).Sort("b"), "b")
	assert.Equal(t, 40, len(vals)) // 200/5
	for i := 1; i < len(vals); i++ {
		prev, _ := strconv.Atoi(vals[i-1])
		cur, _ := strconv.Atoi(vals[i])
		assert.True(t, prev <= cur, "not sorted at %d: %d > %d", i, prev, cur)
	}
}

func TestIndex_PlannerSelection_MultipleIndexes_BestWeight(t *testing.T) {
	// With indexes (a), (b), (a,b), (b,c) — verify planner picks best for each query
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(t, err)

	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"a"}}))
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"b"}}))
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"a", "b"}}))
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"b", "c"}}))

	for i := range 100 {
		doc := anyenc.MustParseJson(fmt.Sprintf(
			`{"id":%d,"a":%d,"b":%d,"c":%d}`, i, i%10, i%7, i%3))
		require.NoError(t, coll.Insert(ctx, doc))
	}

	t.Run("query a,b uses compound", func(t *testing.T) {
		explain, err := coll.Find(`{"a":5,"b":3}`).Explain(ctx)
		require.NoError(t, err)
		t.Log("Plan:", explain.Sql)
		// (a,b) compound: weight 10*2=20 vs (a): 10 vs (b): 10
		assert.Contains(t, explain.Sql, "IndexScan(a,b)")
	})

	t.Run("query b,c uses compound b,c", func(t *testing.T) {
		explain, err := coll.Find(`{"b":3,"c":1}`).Explain(ctx)
		require.NoError(t, err)
		t.Log("Plan:", explain.Sql)
		// (b,c) compound: weight 10*2=20 vs (b): 10
		assert.Contains(t, explain.Sql, "IndexScan(b,c)")
	})

	t.Run("query a only", func(t *testing.T) {
		explain, err := coll.Find(`{"a":5}`).Explain(ctx)
		require.NoError(t, err)
		t.Log("Plan:", explain.Sql)
		// Both (a) and (a,b) have the same query weight for {a:5}: 10 vs 10-1=9
		// Actually (a,b) with only a match: chain break at b → weight = 10-1 = 9
		// So (a) wins with weight 10
		assert.Contains(t, explain.Sql, "IndexScan(a)")
	})
}

func TestIndex_PlannerSelection_CoverLookup_UniqueEquality(t *testing.T) {
	// Unique index with point equality lookup should use CoverLookup
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(t, err)

	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"email"}, Unique: true}))

	for i := range 100 {
		doc := anyenc.MustParseJson(fmt.Sprintf(`{"id":%d,"email":"user%d@test.com"}`, i, i))
		require.NoError(t, coll.Insert(ctx, doc))
	}

	explain, err := coll.Find(`{"email":"user50@test.com"}`).Explain(ctx)
	require.NoError(t, err)
	t.Log("Plan:", explain.Sql)

	assert.Contains(t, explain.Sql, "CoverLookup")
	assert.NotContains(t, explain.Sql, "FullScan")

	// Verify correctness
	count, err := coll.Find(`{"email":"user50@test.com"}`).Count(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, count)
}

func TestIndex_PlannerSelection_CompoundSortPartialMatch(t *testing.T) {
	// Sort by prefix of compound index fields gives PartialSort
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(t, err)

	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"a", "b", "c"}}))

	for i := range 100 {
		doc := anyenc.MustParseJson(fmt.Sprintf(
			`{"id":%d,"a":%d,"b":%d,"c":%d}`, i, i%5, i%4, i%3))
		require.NoError(t, coll.Insert(ctx, doc))
	}

	t.Run("sort all three fields - ExactSort", func(t *testing.T) {
		explain, err := coll.Find(nil).Sort("a", "b", "c").Explain(ctx)
		require.NoError(t, err)
		t.Log("Plan:", explain.Sql)
		assert.Contains(t, explain.Sql, "IndexScan(a,b,c)")
		assert.NotContains(t, explain.Sql, "-> Sort")
	})

	t.Run("sort first two fields - PartialSort", func(t *testing.T) {
		explain, err := coll.Find(nil).Sort("a", "b").Explain(ctx)
		require.NoError(t, err)
		t.Log("Plan:", explain.Sql)
		// PartialSort: index covers a,b but not all sort fields match exactly
		// Should still use index scan but might need a Sort iterator
		assert.Contains(t, explain.Sql, "IndexScan(a,b,c)")
	})

	t.Run("sort first field only - PartialSort", func(t *testing.T) {
		explain, err := coll.Find(nil).Sort("a").Explain(ctx)
		require.NoError(t, err)
		t.Log("Plan:", explain.Sql)
		// Partial match with 1 of 3 fields
		assert.Contains(t, explain.Sql, "IndexScan(a,b,c)")
	})
}

func TestIndex_PlannerSelection_EqualityVsRange(t *testing.T) {
	// Equality filter with index should produce IndexScan, not FullScan
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(t, err)

	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"w"}}))

	for i := 1; i <= 100; i++ {
		doc := anyenc.MustParseJson(fmt.Sprintf(`{"id":%d,"w":%d}`, i, i))
		require.NoError(t, coll.Insert(ctx, doc))
	}

	t.Run("equality uses index", func(t *testing.T) {
		explain, err := coll.Find(`{"w":50}`).Explain(ctx)
		require.NoError(t, err)
		t.Log("Plan:", explain.Sql)
		assert.Contains(t, explain.Sql, "IndexScan(w)")
		assert.NotContains(t, explain.Sql, "FullScan")
	})

	t.Run("range uses index", func(t *testing.T) {
		explain, err := coll.Find(`{"w":{"$gte":40,"$lte":60}}`).Explain(ctx)
		require.NoError(t, err)
		t.Log("Plan:", explain.Sql)
		assert.Contains(t, explain.Sql, "IndexScan(w)")
	})

	// Compare indexed vs non-indexed results for correctness
	t.Run("indexed vs non-indexed same results", func(t *testing.T) {
		fxNoIdx := newFixture(t)
		collNoIdx, err := fxNoIdx.CreateCollection(ctx, "test")
		require.NoError(t, err)
		for i := 1; i <= 100; i++ {
			doc := anyenc.MustParseJson(fmt.Sprintf(`{"id":%d,"w":%d}`, i, i))
			require.NoError(t, collNoIdx.Insert(ctx, doc))
		}

		countIdx, err := coll.Find(`{"w":50}`).Count(ctx)
		require.NoError(t, err)
		countNoIdx, err := collNoIdx.Find(`{"w":50}`).Count(ctx)
		require.NoError(t, err)
		assert.Equal(t, countNoIdx, countIdx)

		// FullScan for non-indexed
		explainNoIdx, err := collNoIdx.Find(`{"w":50}`).Explain(ctx)
		require.NoError(t, err)
		assert.Contains(t, explainNoIdx.Sql, "FullScan")
	})
}

func TestIndex_PlannerSelection_ExplainIndexes(t *testing.T) {
	// Verify Explain.Indexes contains correct used info
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(t, err)

	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"a"}}))
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"b"}}))
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"a", "b"}}))

	for i := range 50 {
		doc := anyenc.MustParseJson(fmt.Sprintf(`{"id":%d,"a":%d,"b":%d}`, i, i%10, i%7))
		require.NoError(t, coll.Insert(ctx, doc))
	}

	explain, err := coll.Find(`{"a":5,"b":3}`).Explain(ctx)
	require.NoError(t, err)

	// Used index should be first
	require.True(t, len(explain.Indexes) >= 3, "expected at least 3 indexes in explain")

	// The compound index (a,b) should be chosen for {a:5, b:3}
	assert.Equal(t, "a,b", explain.Indexes[0].Name)
	assert.True(t, explain.Indexes[0].Used)

	// Log all indexes for debugging
	for _, idx := range explain.Indexes {
		t.Logf("Index %s: cost=%.1f, used=%v", idx.Name, idx.Cost, idx.Used)
	}
}

func TestIndex_PlannerSelection_ExplainPlanString(t *testing.T) {
	// Verify the plan string format contains expected iterator names
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(t, err)

	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"a"}}))

	for i := range 30 {
		doc := anyenc.MustParseJson(fmt.Sprintf(`{"id":%d,"a":%d}`, i, i))
		require.NoError(t, coll.Insert(ctx, doc))
	}

	t.Run("filter plan has Filter", func(t *testing.T) {
		explain, err := coll.Find(`{"a":5}`).Explain(ctx)
		require.NoError(t, err)
		t.Log("Plan:", explain.Sql)
		// IndexScan -> Filter
		assert.Contains(t, explain.Sql, "IndexScan")
		assert.Contains(t, explain.Sql, "Filter")
	})

	t.Run("sort+limit plan has Limit", func(t *testing.T) {
		explain, err := coll.Find(nil).Sort("a").Limit(5).Explain(ctx)
		require.NoError(t, err)
		t.Log("Plan:", explain.Sql)
		assert.Contains(t, explain.Sql, "IndexScan(a)")
		assert.Contains(t, explain.Sql, "Limit(5)")
	})

	t.Run("no sort plan with filter+limit", func(t *testing.T) {
		// With equality filter (selectivity ~1%) and small limit,
		// IndexSeek is cheaper than FullScan+Limit.
		explain, err := coll.Find(`{"a":5}`).Limit(3).Explain(ctx)
		require.NoError(t, err)
		t.Log("Plan:", explain.Sql)
		assert.Contains(t, explain.Sql, "IndexScan(a)")
		assert.True(t,
			strings.Contains(explain.Sql, "Limit(3)") || strings.Contains(explain.Sql, "Limit(offset="),
			"plan should contain Limit")
	})
}

func TestIndex_PlannerSelection_RichExplainPlan(t *testing.T) {
	// Verify the rich explain output contains plan details, cost breakdown, and candidates
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(t, err)

	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"a"}}))
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"b"}}))

	for i := range 100 {
		doc := anyenc.MustParseJson(fmt.Sprintf(`{"id":%d,"a":%d,"b":%d}`, i, i%10, i%7))
		require.NoError(t, coll.Insert(ctx, doc))
	}

	t.Run("rich explain is non-empty with expected sections", func(t *testing.T) {
		explain, err := coll.Find(`{"a":5}`).Sort("b").Limit(5).Explain(ctx)
		require.NoError(t, err)

		assert.NotEmpty(t, explain.Plan, "explain.Plan should not be empty")
		t.Log("Rich explain:\n", explain.Plan)

		// Header
		assert.Contains(t, explain.Plan, "Plan:")
		assert.Contains(t, explain.Plan, "Cost:")

		// Selectivity info
		assert.Contains(t, explain.Plan, "Selectivity:")

		// Iterator chain
		assert.Contains(t, explain.Plan, "Iterator:")

		// Candidates section
		assert.Contains(t, explain.Plan, "Candidates:")
		assert.Contains(t, explain.Plan, "FullScan")
		assert.Contains(t, explain.Plan, "[chosen]")
		assert.Contains(t, explain.Plan, "est_rows=")
	})

	t.Run("full scan explain has candidates", func(t *testing.T) {
		explain, err := coll.Find(`{"a":5}`).Explain(ctx)
		require.NoError(t, err)

		assert.NotEmpty(t, explain.Plan)
		assert.Contains(t, explain.Plan, "Candidates:")
		// Should have at least FullScan + IndexSeek(a) candidates
		assert.Contains(t, explain.Plan, "FullScan")
		assert.Contains(t, explain.Plan, "IndexSeek(a)")
		t.Log("Rich explain:\n", explain.Plan)
	})
}

// --- from planner_regression_test.go ---

func TestPlannerRegression_ReverseIndexSortOrder(t *testing.T) {
	coll := setupTestCollection(t, 100, anystore.IndexInfo{Fields: []string{"-a"}})

	explain, err := coll.Find(nil).Sort("-a").Explain(ctx)
	require.NoError(t, err)
	assert.Contains(t, explain.Sql, "IndexScan(-a)")
	assert.NotContains(t, explain.Sql, "-> Sort")

	vals := collectField(t, coll.Find(nil).Sort("-a"), "a")
	require.Len(t, vals, 100)
	for i := 1; i < len(vals); i++ {
		prev, perr := strconv.Atoi(vals[i-1])
		cur, cerr := strconv.Atoi(vals[i])
		require.NoError(t, perr)
		require.NoError(t, cerr)
		if prev < cur {
			t.Fatalf("expected descending order at %d: %d < %d", i, prev, cur)
		}
	}
}

func TestPlannerRegression_CompoundMixedDirectionSortOrder(t *testing.T) {
	// Create explicit x/y distribution used by this test.
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"x", "y"}}))
	for i := range 200 {
		doc := anyenc.MustParseJson(fmt.Sprintf(`{"id":%d,"x":%d,"y":%d}`, i, i%10, i%7))
		require.NoError(t, coll.Insert(ctx, doc))
	}

	explain, err := coll.Find(nil).Sort("x", "-y").Explain(ctx)
	require.NoError(t, err)
	assert.Contains(t, explain.Sql, "Sort")

	iter, err := coll.Find(nil).Sort("x", "-y").Iter(ctx)
	require.NoError(t, err)
	defer iter.Close()

	prevX := -1
	prevY := int(^uint(0) >> 1) // max int
	first := true
	for iter.Next() {
		doc, derr := iter.Doc()
		require.NoError(t, derr)
		xv := doc.Value().Get("x")
		yv := doc.Value().Get("y")
		require.NotNil(t, xv)
		require.NotNil(t, yv)
		x, xerr := strconv.Atoi(xv.String())
		y, yerr := strconv.Atoi(yv.String())
		require.NoError(t, xerr)
		require.NoError(t, yerr)

		if first {
			first = false
			prevX, prevY = x, y
			continue
		}

		if x == prevX {
			if prevY < y {
				t.Fatalf("expected y descending within same x: prev=(%d,%d) cur=(%d,%d)", prevX, prevY, x, y)
			}
		} else {
			if prevX > x {
				t.Fatalf("expected x ascending: prev=(%d,%d) cur=(%d,%d)", prevX, prevY, x, y)
			}
		}
		prevX, prevY = x, y
	}
	require.NoError(t, iter.Err())
}

func TestPlannerRegression_BoundsBuildMoreThanEightIndexes(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(t, err)

	for i := 0; i < 9; i++ {
		require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{fmt.Sprintf("k%d", i)}}))
	}

	for i := range 200 {
		doc := anyenc.MustParseJson(fmt.Sprintf(`{"id":%d,"k0":%d,"k1":%d,"k2":%d,"k3":%d,"k4":%d,"k5":%d,"k6":%d,"k7":%d,"k8":%d}`,
			i, i%3, i%4, i%5, i%6, i%7, i%8, i%9, i%10, i%11))
		require.NoError(t, coll.Insert(ctx, doc))
	}

	explain, err := coll.Find(`{"k8": 3}`).Explain(ctx)
	require.NoError(t, err)

	// Expected: planner should use the k8 index. Current behavior (bug) falls back
	// to full scan because buildBoundsResult only preloads up to 8 indexes.
	assert.Contains(t, explain.Sql, "IndexScan(k8)")
	assert.NotContains(t, explain.Sql, "FullScan")
}

// --- from planner_weight_bounds_test.go ---

func TestIndex_CBO_EqualCostTiebreak(t *testing.T) {
	// Two single-field indexes on "a" and "b". Query {a:1, b:2}.
	// Both have equal cost. Both appear in Explain.Indexes.
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"a"}}))
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"b"}}))

	for i := range 100 {
		doc := anyenc.MustParseJson(fmt.Sprintf(`{"id":%d,"a":%d,"b":%d}`, i, i%10, i%7))
		require.NoError(t, coll.Insert(ctx, doc))
	}

	explain, err := coll.Find(`{"a":1,"b":2}`).Explain(ctx)
	require.NoError(t, err)
	t.Log("Plan:", explain.Sql)

	// Both indexes should appear in explain
	require.True(t, len(explain.Indexes) >= 2, "expected at least 2 indexes in explain, got %d", len(explain.Indexes))

	// Verify correctness
	count, err := coll.Find(`{"a":1,"b":2}`).Count(ctx)
	require.NoError(t, err)
	assert.True(t, count >= 1, "expected at least 1 result, got %d", count)
}

func TestIndex_CBO_MaxOneUsedIndex(t *testing.T) {
	// Create 5 indexes on fields a,b,c,d,e. Query using all 5 fields.
	// CBO picks exactly 1 index.
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(t, err)

	for _, field := range []string{"a", "b", "c", "d", "e"} {
		require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{field}}))
	}

	for i := range 100 {
		doc := anyenc.MustParseJson(fmt.Sprintf(
			`{"id":%d,"a":%d,"b":%d,"c":%d,"d":%d,"e":%d}`,
			i, i%10, i%7, i%5, i%3, i%2,
		))
		require.NoError(t, coll.Insert(ctx, doc))
	}

	explain, err := coll.Find(`{"a":1,"b":2,"c":3,"d":1,"e":0}`).Explain(ctx)
	require.NoError(t, err)
	t.Log("Plan:", explain.Sql)

	// Count used indexes — CBO picks exactly one
	usedCount := 0
	for _, idx := range explain.Indexes {
		if idx.Used {
			usedCount++
		}
	}
	assert.Equal(t, 1, usedCount, "CBO should pick exactly 1 index")
}

func TestIndex_CBO_HintBoostOverrides(t *testing.T) {
	// Index on "a" (high natural selectivity for query {a:1}), index on "b".
	// IndexHint on "b" with Boost=100 makes "b" the chosen index.
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"a"}}))
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"b"}}))

	for i := range 50 {
		doc := anyenc.MustParseJson(fmt.Sprintf(`{"id":%d,"a":%d,"b":%d}`, i, i%10, i%5))
		require.NoError(t, coll.Insert(ctx, doc))
	}

	// Without hint
	explainNoHint, err := coll.Find(`{"a":1,"b":2}`).Explain(ctx)
	require.NoError(t, err)
	t.Log("No hint plan:", explainNoHint.Sql)

	// With hint: boost "b" by 100
	explainWithHint, err := coll.Find(`{"a":1,"b":2}`).
		IndexHint(anystore.IndexHint{IndexName: "b", Boost: 100}).
		Explain(ctx)
	require.NoError(t, err)
	t.Log("Hint plan:", explainWithHint.Sql)

	// The boosted index "b" should be used
	require.True(t, len(explainWithHint.Indexes) >= 2)
	assert.Equal(t, "b", explainWithHint.Indexes[0].Name,
		"index 'b' with boost should be first, got '%s'", explainWithHint.Indexes[0].Name)
	assert.True(t, explainWithHint.Indexes[0].Used, "boosted index 'b' should be used")

	// Verify correctness is unaffected by hint
	countNoHint, err := coll.Find(`{"a":1,"b":2}`).Count(ctx)
	require.NoError(t, err)
	countWithHint, err := coll.Find(`{"a":1,"b":2}`).
		IndexHint(anystore.IndexHint{IndexName: "b", Boost: 100}).Count(ctx)
	require.NoError(t, err)
	assert.Equal(t, countNoHint, countWithHint, "hint should not change result count")
}

// --- from qplanner_integration_test.go ---

// Helper to collect all docs from a query as JSON strings
func collectDocs(t testing.TB, q anystore.Query) []string {
	t.Helper()
	iter, err := q.Iter(ctx)
	require.NoError(t, err)
	defer iter.Close()
	var results []string
	for iter.Next() {
		doc, err := iter.Doc()
		require.NoError(t, err)
		results = append(results, doc.Value().String())
	}
	require.NoError(t, iter.Err())
	return results
}

// Helper to collect a specific field value from query results
func collectField(t testing.TB, q anystore.Query, field string) []string {
	t.Helper()
	iter, err := q.Iter(ctx)
	require.NoError(t, err)
	defer iter.Close()
	var results []string
	for iter.Next() {
		doc, err := iter.Doc()
		require.NoError(t, err)
		v := doc.Value().Get(field)
		if v != nil {
			results = append(results, v.String())
		}
	}
	require.NoError(t, iter.Err())
	return results
}

func setupTestCollection(t testing.TB, n int, indexes ...anystore.IndexInfo) anystore.Collection {
	t.Helper()
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(t, err)
	for _, idx := range indexes {
		require.NoError(t, coll.EnsureIndex(ctx, idx))
	}
	// Use coprime moduli so combinations of (a,b,c) overlap properly
	for i := range n {
		doc := anyenc.MustParseJson(fmt.Sprintf(
			`{"id":%d,"a":%d,"b":%d,"c":%d,"name":"item_%d","status":"%s"}`,
			i, i%10, i%7, i%3, i, []string{"active", "inactive", "pending"}[i%3],
		))
		require.NoError(t, coll.Insert(ctx, doc))
	}
	return coll
}

// --- Correctness Tests ---

func TestQPlanner_SingleIndexFilter(t *testing.T) {
	coll := setupTestCollection(t, 100, anystore.IndexInfo{Fields: []string{"a"}})

	t.Run("equality", func(t *testing.T) {
		count, err := coll.Find(`{"a": 5}`).Count(ctx)
		require.NoError(t, err)
		assert.Equal(t, 10, count) // 100/10 items with a=5

		explain, err := coll.Find(`{"a": 5}`).Explain(ctx)
		require.NoError(t, err)
		assert.Contains(t, explain.Sql, "IndexScan")
	})

	t.Run("range gt", func(t *testing.T) {
		count, err := coll.Find(`{"a": {"$gt": 7}}`).Count(ctx)
		require.NoError(t, err)
		assert.Equal(t, 20, count) // a=8 and a=9, 10 each
	})

	t.Run("range gte lte", func(t *testing.T) {
		count, err := coll.Find(`{"a": {"$gte": 3, "$lte": 5}}`).Count(ctx)
		require.NoError(t, err)
		assert.Equal(t, 30, count) // a=3,4,5
	})

	t.Run("in filter", func(t *testing.T) {
		count, err := coll.Find(`{"a": {"$in": [1, 3, 5]}}`).Count(ctx)
		require.NoError(t, err)
		assert.Equal(t, 30, count) // 3 values * 10 each
	})
}

func TestQPlanner_CompoundIndexFilter(t *testing.T) {
	coll := setupTestCollection(t, 100, anystore.IndexInfo{Fields: []string{"a", "b"}})

	t.Run("both fields", func(t *testing.T) {
		// a=i%10=5, b=i%7=3 → i≡5(mod10), i≡3(mod7) → i≡45(mod70)
		// With 100 docs: i=45 → 1, possibly i=45 only. Check > 0.
		count, err := coll.Find(`{"a": 5, "b": 3}`).Count(ctx)
		require.NoError(t, err)
		assert.True(t, count >= 1, "expected at least 1, got %d", count)

		explain, err := coll.Find(`{"a": 5, "b": 3}`).Explain(ctx)
		require.NoError(t, err)
		assert.Contains(t, explain.Sql, "IndexScan")
	})

	t.Run("first field only - prefix usage", func(t *testing.T) {
		count, err := coll.Find(`{"a": 5}`).Count(ctx)
		require.NoError(t, err)
		assert.Equal(t, 10, count)

		explain, err := coll.Find(`{"a": 5}`).Explain(ctx)
		require.NoError(t, err)
		assert.Contains(t, explain.Sql, "IndexScan")
	})

	t.Run("second field only - less effective", func(t *testing.T) {
		count, err := coll.Find(`{"b": 3}`).Count(ctx)
		require.NoError(t, err)
		// b = i%7, so ~100/7 ≈ 14-15 items
		assert.True(t, count >= 14 && count <= 15)
	})
}

func TestQPlanner_SortWithIndex(t *testing.T) {
	coll := setupTestCollection(t, 50, anystore.IndexInfo{Fields: []string{"a"}})

	t.Run("sort ascending with index", func(t *testing.T) {
		vals := collectField(t, coll.Find(nil).Sort("a"), "a")
		require.Len(t, vals, 50)
		for i := 1; i < len(vals); i++ {
			assert.True(t, vals[i-1] <= vals[i], "not sorted at %d: %s > %s", i, vals[i-1], vals[i])
		}

		explain, err := coll.Find(nil).Sort("a").Explain(ctx)
		require.NoError(t, err)
		assert.NotContains(t, explain.Sql, "FullScan")
	})

	t.Run("sort descending with index", func(t *testing.T) {
		vals := collectField(t, coll.Find(nil).Sort("-a"), "a")
		require.Len(t, vals, 50)
		for i := 1; i < len(vals); i++ {
			assert.True(t, vals[i-1] >= vals[i], "not sorted desc at %d: %s < %s", i, vals[i-1], vals[i])
		}
	})
}

func TestQPlanner_CompoundSort(t *testing.T) {
	coll := setupTestCollection(t, 50, anystore.IndexInfo{Fields: []string{"a", "b"}})

	t.Run("sort by both fields ascending", func(t *testing.T) {
		docs := collectDocs(t, coll.Find(nil).Sort("a", "b"))
		require.Len(t, docs, 50)
	})

	t.Run("sort with filter on first field", func(t *testing.T) {
		vals := collectField(t, coll.Find(`{"a": 3}`).Sort("b"), "b")
		for i := 1; i < len(vals); i++ {
			assert.True(t, vals[i-1] <= vals[i])
		}
	})
}

func TestQPlanner_ReverseIndex(t *testing.T) {
	coll := setupTestCollection(t, 50, anystore.IndexInfo{Fields: []string{"-a"}})

	t.Run("sort descending with reverse index", func(t *testing.T) {
		// A "-a" index stores the field bitwise-inverted, so Sort("-a")
		// matches the index's declared direction and is served by a FORWARD
		// scan of the inverted keys — descending order, no in-memory sort.
		vals := collectField(t, coll.Find(nil).Sort("-a"), "a")
		require.Len(t, vals, 50)

		explain, err := coll.Find(nil).Sort("-a").Explain(ctx)
		require.NoError(t, err)
		// Uses index scan without an in-memory SortIter, which renders as
		// "-> Sort" (or "-> TopK(n)" when a Limit bounds it).
		assert.Contains(t, explain.Sql, "IndexScan(-a)")
		assert.NotContains(t, explain.Sql, "-> Sort", explain.Sql)
		assert.NotContains(t, explain.Sql, "TopK", explain.Sql)
	})

	t.Run("filter still works with reverse index", func(t *testing.T) {
		count, err := coll.Find(`{"a": 5}`).Count(ctx)
		require.NoError(t, err)
		assert.Equal(t, 5, count)
	})
}

func TestQPlanner_CompoundReverseIndex(t *testing.T) {
	coll := setupTestCollection(t, 100, anystore.IndexInfo{Fields: []string{"a", "-b"}})

	t.Run("filter and sort matching compound reverse", func(t *testing.T) {
		count, err := coll.Find(`{"a": 5}`).Count(ctx)
		require.NoError(t, err)
		assert.Equal(t, 10, count)
	})

	t.Run("sort a asc, b desc matches index", func(t *testing.T) {
		docs := collectDocs(t, coll.Find(nil).Sort("a", "-b"))
		require.Len(t, docs, 100)
	})
}

func TestQPlanner_LimitOffset(t *testing.T) {
	coll := setupTestCollection(t, 100, anystore.IndexInfo{Fields: []string{"a"}})

	t.Run("limit", func(t *testing.T) {
		docs := collectDocs(t, coll.Find(nil).Sort("a").Limit(10))
		assert.Len(t, docs, 10)
	})

	t.Run("offset", func(t *testing.T) {
		docs := collectDocs(t, coll.Find(nil).Sort("a").Offset(90))
		assert.Len(t, docs, 10)
	})

	t.Run("limit and offset", func(t *testing.T) {
		docs := collectDocs(t, coll.Find(nil).Sort("a").Limit(5).Offset(10))
		assert.Len(t, docs, 5)
	})

	t.Run("limit with filter", func(t *testing.T) {
		docs := collectDocs(t, coll.Find(`{"a": {"$gte": 5}}`).Limit(3))
		assert.Len(t, docs, 3)
	})
}

func TestQPlanner_MultipleIndexes(t *testing.T) {
	coll := setupTestCollection(t, 200,
		anystore.IndexInfo{Fields: []string{"a"}},
		anystore.IndexInfo{Fields: []string{"b"}},
	)

	t.Run("filter on both indexed fields", func(t *testing.T) {
		// a=i%10=3, b=i%7=2 → i≡3(mod10), i≡2(mod7) → i≡23(mod70)
		// With 200 docs: i=23,93,163 → 3 results (could be 2-3)
		count, err := coll.Find(`{"a": 3, "b": 2}`).Count(ctx)
		require.NoError(t, err)
		assert.True(t, count >= 2, "expected at least 2, got %d", count)

		explain, err := coll.Find(`{"a": 3, "b": 2}`).Explain(ctx)
		require.NoError(t, err)
		t.Log("Plan:", explain.Sql)
	})

	t.Run("filter on one, sort on other", func(t *testing.T) {
		docs := collectDocs(t, coll.Find(`{"a": 3}`).Sort("b"))
		assert.Equal(t, 20, len(docs)) // a=3 → 200/10=20
	})
}

func TestQPlanner_UniqueIndex(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"email"}, Unique: true}))

	for i := range 50 {
		doc := anyenc.MustParseJson(fmt.Sprintf(`{"id":%d,"email":"user%d@test.com"}`, i, i))
		require.NoError(t, coll.Insert(ctx, doc))
	}

	t.Run("exact lookup uses cover iter", func(t *testing.T) {
		explain, err := coll.Find(`{"email":"user25@test.com"}`).Explain(ctx)
		require.NoError(t, err)
		assert.Contains(t, explain.Sql, "CoverLookup")
	})

	t.Run("returns correct result", func(t *testing.T) {
		count, err := coll.Find(`{"email":"user25@test.com"}`).Count(ctx)
		require.NoError(t, err)
		assert.Equal(t, 1, count)
	})

	t.Run("duplicate insert fails", func(t *testing.T) {
		err := coll.Insert(ctx, anyenc.MustParseJson(`{"id":999,"email":"user0@test.com"}`))
		assert.Error(t, err)
	})
}

func TestQPlanner_NoIndex_FullScan(t *testing.T) {
	coll := setupTestCollection(t, 100)

	t.Run("filter without index", func(t *testing.T) {
		count, err := coll.Find(`{"a": 5}`).Count(ctx)
		require.NoError(t, err)
		assert.Equal(t, 10, count)

		explain, err := coll.Find(`{"a": 5}`).Explain(ctx)
		require.NoError(t, err)
		assert.Contains(t, explain.Sql, "FullScan")
	})

	t.Run("sort without index", func(t *testing.T) {
		explain, err := coll.Find(nil).Sort("a").Explain(ctx)
		require.NoError(t, err)
		assert.Contains(t, explain.Sql, "Sort")
	})
}

func TestQPlanner_IndexHint(t *testing.T) {
	coll := setupTestCollection(t, 100,
		anystore.IndexInfo{Fields: []string{"a"}},
		anystore.IndexInfo{Fields: []string{"b"}},
	)

	t.Run("hint boosts index selection", func(t *testing.T) {
		explain, err := coll.Find(`{"a": 1, "b": 2}`).
			IndexHint(anystore.IndexHint{IndexName: "b", Boost: 100}).
			Explain(ctx)
		require.NoError(t, err)
		// The boosted index should appear first
		require.True(t, len(explain.Indexes) >= 2)
		assert.Equal(t, "b", explain.Indexes[0].Name)
	})
}

func TestQPlanner_ThreeFieldCompound(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"a", "b", "c"}}))

	for i := range 200 {
		doc := anyenc.MustParseJson(fmt.Sprintf(
			`{"id":%d,"a":%d,"b":%d,"c":%d}`, i, i%5, i%4, i%3,
		))
		require.NoError(t, coll.Insert(ctx, doc))
	}

	t.Run("all three fields", func(t *testing.T) {
		count, err := coll.Find(`{"a":1,"b":2,"c":0}`).Count(ctx)
		require.NoError(t, err)
		assert.True(t, count > 0)
	})

	t.Run("first two fields", func(t *testing.T) {
		count, err := coll.Find(`{"a":1,"b":2}`).Count(ctx)
		require.NoError(t, err)
		assert.True(t, count > 0)
	})

	t.Run("first field only", func(t *testing.T) {
		count, err := coll.Find(`{"a":1}`).Count(ctx)
		require.NoError(t, err)
		assert.Equal(t, 40, count) // 200/5
	})

	t.Run("skip middle field", func(t *testing.T) {
		count, err := coll.Find(`{"a":1,"c":0}`).Count(ctx)
		require.NoError(t, err)
		assert.True(t, count > 0)
	})
}

func TestQPlanner_FilterAndSortSameIndex(t *testing.T) {
	coll := setupTestCollection(t, 200, anystore.IndexInfo{Fields: []string{"a"}})

	t.Run("filter and sort on same field", func(t *testing.T) {
		vals := collectField(t, coll.Find(`{"a":{"$gte":3,"$lte":7}}`).Sort("a"), "a")
		assert.True(t, len(vals) > 0)
		for i := 1; i < len(vals); i++ {
			assert.True(t, vals[i-1] <= vals[i])
		}

		explain, err := coll.Find(`{"a":{"$gte":3,"$lte":7}}`).Sort("a").Explain(ctx)
		require.NoError(t, err)
		// Should use index for both filter and sort — no SortIter, which
		// renders as "-> Sort" (or "-> TopK(n)" when a Limit bounds it).
		assert.NotContains(t, explain.Sql, "-> Sort", explain.Sql)
		assert.NotContains(t, explain.Sql, "TopK", explain.Sql)
	})
}

func TestQPlanner_OrFilter(t *testing.T) {
	coll := setupTestCollection(t, 100, anystore.IndexInfo{Fields: []string{"a"}})

	count, err := coll.Find(`{"$or":[{"a":1},{"a":2}]}`).Count(ctx)
	require.NoError(t, err)
	assert.Equal(t, 20, count)
}

func TestQPlanner_NestedFieldIndex(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"meta.score"}}))

	for i := range 50 {
		doc := anyenc.MustParseJson(fmt.Sprintf(`{"id":%d,"meta":{"score":%d}}`, i, i*10))
		require.NoError(t, coll.Insert(ctx, doc))
	}

	count, err := coll.Find(`{"meta.score":{"$gte":200,"$lt":400}}`).Count(ctx)
	require.NoError(t, err)
	assert.Equal(t, 20, count) // scores 200-390
}

func TestQPlanner_EmptyResult(t *testing.T) {
	coll := setupTestCollection(t, 50, anystore.IndexInfo{Fields: []string{"a"}})

	t.Run("no match with index", func(t *testing.T) {
		count, err := coll.Find(`{"a": 99}`).Count(ctx)
		require.NoError(t, err)
		assert.Equal(t, 0, count)
	})

	t.Run("no match with sort", func(t *testing.T) {
		docs := collectDocs(t, coll.Find(`{"a": 99}`).Sort("a"))
		assert.Len(t, docs, 0)
	})
}

func TestQPlanner_SortById(t *testing.T) {
	coll := setupTestCollection(t, 50)

	t.Run("sort by id ascending", func(t *testing.T) {
		vals := collectField(t, coll.Find(nil).Sort("id"), "id")
		require.Len(t, vals, 50)
		// IDs are integers stored as anyenc values; string comparison works
		// for same-length numbers but not mixed lengths. Verify count only.
		assert.Len(t, vals, 50)

		explain, err := coll.Find(nil).Sort("id").Explain(ctx)
		require.NoError(t, err)
		assert.Contains(t, explain.Sql, "FullScan")
	})

	t.Run("sort by id descending", func(t *testing.T) {
		vals := collectField(t, coll.Find(nil).Sort("-id"), "id")
		require.Len(t, vals, 50)

		explain, err := coll.Find(nil).Sort("-id").Explain(ctx)
		require.NoError(t, err)
		assert.Contains(t, explain.Sql, "FullScan")
	})
}

func TestQPlanner_DeleteWithIndex(t *testing.T) {
	coll := setupTestCollection(t, 100, anystore.IndexInfo{Fields: []string{"a"}})

	res, err := coll.Find(`{"a": 5}`).Delete(ctx)
	require.NoError(t, err)
	assert.Equal(t, 10, res.Modified)

	count, err := coll.Find(`{"a": 5}`).Count(ctx)
	require.NoError(t, err)
	assert.Equal(t, 0, count)

	count, err = coll.Find(nil).Count(ctx)
	require.NoError(t, err)
	assert.Equal(t, 90, count)
}

func TestQPlanner_UpdateWithIndex(t *testing.T) {
	coll := setupTestCollection(t, 100, anystore.IndexInfo{Fields: []string{"a"}})

	res, err := coll.Find(`{"a": 5}`).Update(ctx, `{"$set":{"a":50}}`)
	require.NoError(t, err)
	assert.Equal(t, 10, res.Matched)
	assert.Equal(t, 10, res.Modified)

	count, err := coll.Find(`{"a": 50}`).Count(ctx)
	require.NoError(t, err)
	assert.Equal(t, 10, count)

	count, err = coll.Find(`{"a": 5}`).Count(ctx)
	require.NoError(t, err)
	assert.Equal(t, 0, count)
}

func TestQPlanner_IndexScanCoveringFilter(t *testing.T) {
	// Compound index (a, b) with filter on b and sort by a.
	// IndexScan(a,b) with IndexFilterIter should filter b from the key
	// without fetching documents for non-matching entries.
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(t, err)

	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"a", "b"}}))
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"b"}}))

	for i := range 1000 {
		doc := anyenc.MustParseJson(fmt.Sprintf(
			`{"id":%d,"a":%d,"b":%d}`, i, i%100, i%50,
		))
		require.NoError(t, coll.Insert(ctx, doc))
	}

	t.Run("covering filter correctness", func(t *testing.T) {
		// Force IndexScan(a,b) with covering filter via IndexHint
		q := coll.Find(`{"b": 25}`).Sort("a").IndexHint(
			anystore.IndexHint{IndexName: "a,b", Boost: 1000000},
		)
		vals := collectField(t, q, "b")
		assert.Equal(t, 20, len(vals)) // 1000/50
		for _, v := range vals {
			assert.Equal(t, "25", v)
		}
	})

	t.Run("covering filter sorted order", func(t *testing.T) {
		q := coll.Find(`{"b": 25}`).Sort("a").IndexHint(
			anystore.IndexHint{IndexName: "a,b", Boost: 1000000},
		)
		aVals := collectField(t, q, "a")
		for i := 1; i < len(aVals); i++ {
			prev, _ := strconv.Atoi(aVals[i-1])
			cur, _ := strconv.Atoi(aVals[i])
			assert.True(t, prev <= cur, "not sorted: a[%d]=%d > a[%d]=%d", i-1, prev, i, cur)
		}
	})

	t.Run("covering filter with limit", func(t *testing.T) {
		q := coll.Find(`{"b": 25}`).Sort("a").Limit(5).IndexHint(
			anystore.IndexHint{IndexName: "a,b", Boost: 1000000},
		)
		vals := collectField(t, q, "b")
		assert.Equal(t, 5, len(vals))
		for _, v := range vals {
			assert.Equal(t, "25", v)
		}
	})

	t.Run("same results as default plan", func(t *testing.T) {
		// Default plan (IndexSeek(b) + Sort) and forced plan should return same results
		defaultDocs := collectDocs(t, coll.Find(`{"b": 25}`).Sort("a"))
		forcedDocs := collectDocs(t, coll.Find(`{"b": 25}`).Sort("a").IndexHint(
			anystore.IndexHint{IndexName: "a,b", Boost: 1000000},
		))
		assert.Equal(t, defaultDocs, forcedDocs)
	})

	t.Run("explain shows IndexFilter", func(t *testing.T) {
		explain, err := coll.Find(`{"b": 25}`).Sort("a").IndexHint(
			anystore.IndexHint{IndexName: "a,b", Boost: 1000000},
		).Explain(ctx)
		require.NoError(t, err)
		t.Log("Plan:", explain.Sql)
		assert.Contains(t, explain.Sql, "IndexFilter")
	})
}

func TestQPlanner_IdSortOffsetSkip(t *testing.T) {
	coll := setupTestCollection(t, 200)

	// Collect all IDs sorted ascending for reference.
	allAsc := collectField(t, coll.Find(nil).Sort("id"), "id")
	require.Equal(t, 200, len(allAsc))
	// Collect all IDs sorted descending for reference.
	allDesc := collectField(t, coll.Find(nil).Sort("-id"), "id")
	require.Equal(t, 200, len(allDesc))

	t.Run("forward offset+limit", func(t *testing.T) {
		got := collectField(t, coll.Find(nil).Sort("id").Limit(10).Offset(50), "id")
		require.Equal(t, allAsc[50:60], got)
	})

	t.Run("reverse offset+limit", func(t *testing.T) {
		got := collectField(t, coll.Find(nil).Sort("-id").Limit(10).Offset(50), "id")
		require.Equal(t, allDesc[50:60], got)
	})

	t.Run("offset past end", func(t *testing.T) {
		got := collectField(t, coll.Find(nil).Sort("id").Limit(10).Offset(300), "id")
		require.Empty(t, got)
	})

	t.Run("offset near end partial results", func(t *testing.T) {
		got := collectField(t, coll.Find(nil).Sort("id").Limit(10).Offset(195), "id")
		require.Equal(t, allAsc[195:200], got)
	})

	t.Run("filter+offset uses slow path correctly", func(t *testing.T) {
		// With a filter, offset must not be batch-skipped.
		allFiltered := collectField(t, coll.Find(`{"a": 3}`).Sort("id"), "id")
		got := collectField(t, coll.Find(`{"a": 3}`).Sort("id").Limit(5).Offset(5), "id")
		require.Equal(t, allFiltered[5:10], got)
	})

	t.Run("explain shows skip", func(t *testing.T) {
		explain, err := coll.Find(nil).Sort("id").Limit(10).Offset(100).Explain(ctx)
		require.NoError(t, err)
		assert.Contains(t, explain.Sql, "skip=100")
	})

	t.Run("explain no skip with filter", func(t *testing.T) {
		explain, err := coll.Find(`{"a": 3}`).Sort("id").Limit(10).Offset(100).Explain(ctx)
		require.NoError(t, err)
		assert.NotContains(t, explain.Sql, "skip=")
	})
}

// --- from pipeline_perf_test.go ---

func TestProfile_IndexedSortPipeline(t *testing.T) {
	ctx := context.Background()
	pipeperf.Enable(true)
	t.Cleanup(func() { pipeperf.Enable(false) })
	db := newFixture(t)

	coll, err := db.CreateCollection(ctx, "golden")
	require.NoError(t, err)

	// Build a representative dataset and indexes used by sort benchmarks.
	a := &anyenc.Arena{}
	batch := make([]*anyenc.Value, 0, 1000)
	for i := range 100000 {
		doc := a.NewObject()
		doc.Set("id", a.NewNumberInt(i))
		doc.Set("a", a.NewNumberInt(i%100))
		doc.Set("b", a.NewNumberInt((i/100)%50))
		doc.Set("c", a.NewNumberInt((i/5000)%10))
		doc.Set("val", a.NewNumberInt(i*7%1000))
		doc.Set("email", a.NewString(fmt.Sprintf("user%d@test.com", i)))
		batch = append(batch, doc)
		if len(batch) == cap(batch) {
			require.NoError(t, coll.Insert(ctx, batch...))
			batch = batch[:0]
			a.Reset()
		}
	}
	if len(batch) > 0 {
		require.NoError(t, coll.Insert(ctx, batch...))
	}
	require.NoError(t, coll.CreateIndex(ctx,
		anystore.IndexInfo{Fields: []string{"a"}},
		anystore.IndexInfo{Fields: []string{"b"}},
		anystore.IndexInfo{Fields: []string{"c"}},
		anystore.IndexInfo{Fields: []string{"a", "b"}},
		anystore.IndexInfo{Fields: []string{"a", "-b"}},
		anystore.IndexInfo{Fields: []string{"email"}, Unique: true},
	))

	type tc struct {
		name string
		q    anystore.Query
	}
	cases := []tc{
		{"Sort/WithIdx", coll.Find(nil).Sort("a").Limit(100)},
		{"Sort/DescWithIdx", coll.Find(nil).Sort("-a").Limit(100)},
		{"FilterSort/SimpleIdx", coll.Find(`{"a":{"$gte":40,"$lte":60}}`).Sort("a").Limit(100)},
		{"FilterSort/CompoundIdx", coll.Find(`{"a":50}`).Sort("b").Limit(100)},
	}

	for _, c := range cases {
		pipeperf.Reset()
		start := time.Now()
		var docs int

		// Run enough iterations to smooth noise, but keep test runtime acceptable.
		for range 200 {
			it, ierr := c.q.Iter(ctx)
			require.NoError(t, ierr)
			for it.Next() {
				_, derr := it.Doc()
				require.NoError(t, derr)
				docs++
			}
			require.NoError(t, it.Close())
		}
		elapsed := time.Since(start)
		s := pipeperf.Snapshot()
		p := s.Planner

		t.Logf("[%s] elapsed=%s docs=%d", c.name, elapsed, docs)
		t.Logf("[%s] index: calls=%d yields=%d ns=%d", c.name, p.IndexNextCalls, p.IndexYields, p.IndexNextNs)
		t.Logf("[%s] fetch: calls=%d yields=%d total_ns=%d lookup_ns=%d parse_ns=%d",
			c.name, p.FetchNextCalls, p.FetchYields, p.FetchNextNs, p.FetchLookupNs, p.FetchParseNs)
		t.Logf("[%s] filter: calls=%d yields=%d total_ns=%d eval_ns=%d",
			c.name, p.FilterNextCalls, p.FilterYields, p.FilterNextNs, p.FilterEvalNs)
		t.Logf("[%s] doc: calls=%d parsed_hits=%d fallbacks=%d fallback_seek_ns=%d fallback_parse_ns=%d",
			c.name, s.DocCalls, s.DocParsedHits, s.DocFallbacks, s.DocFallbackSeekNs, s.DocFallbackParseNs)

		require.Greater(t, s.DocCalls, uint64(0))
	}
}

func setupBenchCollection(b *testing.B, n int, indexes ...anystore.IndexInfo) anystore.Collection {
	b.Helper()
	fx := newFixture(b)
	coll, err := fx.CreateCollection(ctx, "bench")
	require.NoError(b, err)
	for _, idx := range indexes {
		require.NoError(b, coll.EnsureIndex(ctx, idx))
	}

	batchSize := 500
	for start := 0; start < n; start += batchSize {
		end := start + batchSize
		if end > n {
			end = n
		}
		var docs []*anyenc.Value
		for i := start; i < end; i++ {
			docs = append(docs, anyenc.MustParseJson(fmt.Sprintf(
				`{"id":%d,"a":%d,"b":%d,"c":%d,"val":%d}`,
				i, i%100, i%50, i%10, i*7%1000,
			)))
		}
		require.NoError(b, coll.Insert(ctx, docs...))
	}
	return coll
}

func benchCount(b *testing.B, coll anystore.Collection, filter string) {
	b.Helper()
	ctx := context.Background()
	b.ResetTimer()
	for range b.N {
		var q anystore.Query
		if filter == "" {
			q = coll.Find(nil)
		} else {
			q = coll.Find(filter)
		}
		_, err := q.Count(ctx)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func benchIter(b *testing.B, q anystore.Query) {
	b.Helper()
	ctx := context.Background()
	b.ResetTimer()
	for range b.N {
		iter, err := q.Iter(ctx)
		if err != nil {
			b.Fatal(err)
		}
		for iter.Next() {
			if _, err := iter.Doc(); err != nil {
				b.Fatal(err)
			}
		}
		if err := iter.Err(); err != nil {
			b.Fatal(err)
		}
		iter.Close()
	}
}

// --- Fullscan vs Index Filter Benchmarks ---

func BenchmarkFilter_FullScan_10k(b *testing.B) {
	coll := setupBenchCollection(b, 10000)
	benchCount(b, coll, `{"a": 50}`)
}

func BenchmarkFilter_SingleIndex_10k(b *testing.B) {
	coll := setupBenchCollection(b, 10000, anystore.IndexInfo{Fields: []string{"a"}})
	benchCount(b, coll, `{"a": 50}`)
}

func BenchmarkFilter_CompoundIndex_10k(b *testing.B) {
	coll := setupBenchCollection(b, 10000, anystore.IndexInfo{Fields: []string{"a", "b"}})
	benchCount(b, coll, `{"a": 50, "b": 25}`)
}

func BenchmarkFilter_CompoundIndex_PrefixOnly_10k(b *testing.B) {
	coll := setupBenchCollection(b, 10000, anystore.IndexInfo{Fields: []string{"a", "b"}})
	benchCount(b, coll, `{"a": 50}`)
}

// --- Range Filter ---

func BenchmarkRangeFilter_FullScan_10k(b *testing.B) {
	coll := setupBenchCollection(b, 10000)
	benchCount(b, coll, `{"a": {"$gte": 40, "$lte": 60}}`)
}

func BenchmarkRangeFilter_Index_10k(b *testing.B) {
	coll := setupBenchCollection(b, 10000, anystore.IndexInfo{Fields: []string{"a"}})
	benchCount(b, coll, `{"a": {"$gte": 40, "$lte": 60}}`)
}

// --- Presence Filter ---

// setupSparseBenchCollection adds n documents of which one in a hundred
// carries "opt", half of those as an explicit null.
func setupSparseBenchCollection(b *testing.B, n int, indexes ...anystore.IndexInfo) anystore.Collection {
	b.Helper()
	coll := setupBenchCollection(b, 0, indexes...)
	var docs []*anyenc.Value
	for i := range n {
		doc := fmt.Sprintf(`{"id":%d,"a":%d}`, i, i%100)
		switch i % 200 {
		case 0:
			doc = fmt.Sprintf(`{"id":%d,"a":%d,"opt":%d}`, i, i%100, i)
		case 100:
			doc = fmt.Sprintf(`{"id":%d,"a":%d,"opt":null}`, i, i%100)
		}
		docs = append(docs, anyenc.MustParseJson(doc))
		if len(docs) == 500 || i == n-1 {
			require.NoError(b, coll.Insert(ctx, docs...))
			docs = docs[:0]
		}
	}
	return coll
}

func BenchmarkExists_FullScan_10k(b *testing.B) {
	coll := setupSparseBenchCollection(b, 10000)
	benchIter(b, coll.Find(`{"opt": {"$exists": true}}`))
}

func BenchmarkExists_SparseIndex_10k(b *testing.B) {
	coll := setupSparseBenchCollection(b, 10000, anystore.IndexInfo{Fields: []string{"opt"}, Sparse: true})
	benchIter(b, coll.Find(`{"opt": {"$exists": true}}`))
}

func BenchmarkExistsCount_FullScan_10k(b *testing.B) {
	coll := setupSparseBenchCollection(b, 10000)
	benchCount(b, coll, `{"opt": {"$exists": true}}`)
}

func BenchmarkExistsCount_SparseIndex_10k(b *testing.B) {
	coll := setupSparseBenchCollection(b, 10000, anystore.IndexInfo{Fields: []string{"opt"}, Sparse: true})
	benchCount(b, coll, `{"opt": {"$exists": true}}`)
}

// --- Sort Benchmarks ---

func BenchmarkSort_FullScan_1k(b *testing.B) {
	coll := setupBenchCollection(b, 1000)
	benchIter(b, coll.Find(nil).Sort("a"))
}

func BenchmarkSort_Index_1k(b *testing.B) {
	coll := setupBenchCollection(b, 1000, anystore.IndexInfo{Fields: []string{"a"}})
	benchIter(b, coll.Find(nil).Sort("a"))
}

func BenchmarkSort_FullScan_10k(b *testing.B) {
	coll := setupBenchCollection(b, 10000)
	benchIter(b, coll.Find(nil).Sort("a"))
}

func BenchmarkSort_Index_10k(b *testing.B) {
	coll := setupBenchCollection(b, 10000, anystore.IndexInfo{Fields: []string{"a"}})
	benchIter(b, coll.Find(nil).Sort("a"))
}

// --- Filter + Sort Combined ---

func BenchmarkFilterSort_FullScan_10k(b *testing.B) {
	coll := setupBenchCollection(b, 10000)
	benchIter(b, coll.Find(`{"a": {"$gte": 40, "$lte": 60}}`).Sort("a"))
}

func BenchmarkFilterSort_Index_10k(b *testing.B) {
	coll := setupBenchCollection(b, 10000, anystore.IndexInfo{Fields: []string{"a"}})
	benchIter(b, coll.Find(`{"a": {"$gte": 40, "$lte": 60}}`).Sort("a"))
}

// --- Limit with Sort ---

func BenchmarkSortLimit_FullScan_10k(b *testing.B) {
	coll := setupBenchCollection(b, 10000)
	benchIter(b, coll.Find(nil).Sort("a").Limit(10))
}

func BenchmarkSortLimit_Index_10k(b *testing.B) {
	coll := setupBenchCollection(b, 10000, anystore.IndexInfo{Fields: []string{"a"}})
	benchIter(b, coll.Find(nil).Sort("a").Limit(10))
}

// --- Two Indexes: Filter + CoverFilter ---

func BenchmarkTwoIndexFilter_10k(b *testing.B) {
	coll := setupBenchCollection(b, 10000,
		anystore.IndexInfo{Fields: []string{"a"}},
		anystore.IndexInfo{Fields: []string{"c"}},
	)
	benchCount(b, coll, `{"a": 50, "c": 5}`)
}

func BenchmarkOneIndexFilter_10k(b *testing.B) {
	coll := setupBenchCollection(b, 10000,
		anystore.IndexInfo{Fields: []string{"a"}},
	)
	benchCount(b, coll, `{"a": 50, "c": 5}`)
}

// --- Unique Index Cover Lookup ---

func BenchmarkUniqueLookup_10k(b *testing.B) {
	fx := newFixture(b)
	coll, _ := fx.CreateCollection(ctx, "bench")
	coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"email"}, Unique: true})
	var docs []*anyenc.Value
	for i := range 10000 {
		docs = append(docs, anyenc.MustParseJson(fmt.Sprintf(`{"id":%d,"email":"user%d@test.com"}`, i, i)))
	}
	require.NoError(b, coll.Insert(ctx, docs...))

	b.ResetTimer()
	for range b.N {
		_, err := coll.Find(`{"email":"user5000@test.com"}`).Count(ctx)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkFullScanLookup_10k(b *testing.B) {
	fx := newFixture(b)
	coll, _ := fx.CreateCollection(ctx, "bench")
	var docs []*anyenc.Value
	for i := range 10000 {
		docs = append(docs, anyenc.MustParseJson(fmt.Sprintf(`{"id":%d,"email":"user%d@test.com"}`, i, i)))
	}
	require.NoError(b, coll.Insert(ctx, docs...))

	b.ResetTimer()
	for range b.N {
		_, err := coll.Find(`{"email":"user5000@test.com"}`).Count(ctx)
		if err != nil {
			b.Fatal(err)
		}
	}
}

// --- Unique vs Non-Unique Index Benchmarks ---

// setupBenchUniqueCollection creates a collection with n documents having unique "uid" field.
func setupBenchUniqueCollection(b *testing.B, n int, indexes ...anystore.IndexInfo) anystore.Collection {
	b.Helper()
	fx := newFixture(b)
	coll, err := fx.CreateCollection(ctx, "bench")
	require.NoError(b, err)
	for _, idx := range indexes {
		require.NoError(b, coll.EnsureIndex(ctx, idx))
	}

	batchSize := 500
	for start := 0; start < n; start += batchSize {
		end := start + batchSize
		if end > n {
			end = n
		}
		var docs []*anyenc.Value
		for i := start; i < end; i++ {
			docs = append(docs, anyenc.MustParseJson(fmt.Sprintf(
				`{"id":%d,"uid":%d,"val":%d}`,
				i, i, i*7%1000,
			)))
		}
		require.NoError(b, coll.Insert(ctx, docs...))
	}
	return coll
}

func BenchmarkFind_UniqueIndex_10k(b *testing.B) {
	coll := setupBenchUniqueCollection(b, 10000, anystore.IndexInfo{Fields: []string{"uid"}, Unique: true})
	b.ResetTimer()
	for range b.N {
		_, err := coll.Find(`{"uid": 5000}`).Count(ctx)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkFind_NonUniqueIndex_10k(b *testing.B) {
	coll := setupBenchUniqueCollection(b, 10000, anystore.IndexInfo{Fields: []string{"uid"}})
	b.ResetTimer()
	for range b.N {
		_, err := coll.Find(`{"uid": 5000}`).Count(ctx)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkInsert_NoIndex_1k(b *testing.B) {
	fx := newFixture(b)
	docs := make([]*anyenc.Value, 1000)
	for i := range 1000 {
		docs[i] = anyenc.MustParseJson(fmt.Sprintf(`{"id":"i_%d","uid":%d,"val":%d}`, i, i, i*7%1000))
	}
	b.ResetTimer()
	for n := range b.N {
		b.StopTimer()
		name := fmt.Sprintf("bench_%d", n)
		coll, err := fx.CreateCollection(ctx, name)
		require.NoError(b, err)
		b.StartTimer()
		require.NoError(b, coll.Insert(ctx, docs...))
	}
}

func BenchmarkInsert_UniqueIndex_1k(b *testing.B) {
	fx := newFixture(b)
	docs := make([]*anyenc.Value, 1000)
	for i := range 1000 {
		docs[i] = anyenc.MustParseJson(fmt.Sprintf(`{"id":"i_%d","uid":%d,"val":%d}`, i, i, i*7%1000))
	}
	b.ResetTimer()
	for n := range b.N {
		b.StopTimer()
		name := fmt.Sprintf("bench_%d", n)
		coll, err := fx.CreateCollection(ctx, name)
		require.NoError(b, err)
		require.NoError(b, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"uid"}, Unique: true}))
		b.StartTimer()
		require.NoError(b, coll.Insert(ctx, docs...))
	}
}

func BenchmarkInsert_NonUniqueIndex_1k(b *testing.B) {
	fx := newFixture(b)
	docs := make([]*anyenc.Value, 1000)
	for i := range 1000 {
		docs[i] = anyenc.MustParseJson(fmt.Sprintf(`{"id":"i_%d","uid":%d,"val":%d}`, i, i, i*7%1000))
	}
	b.ResetTimer()
	for n := range b.N {
		b.StopTimer()
		name := fmt.Sprintf("bench_%d", n)
		coll, err := fx.CreateCollection(ctx, name)
		require.NoError(b, err)
		require.NoError(b, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"uid"}}))
		b.StartTimer()
		require.NoError(b, coll.Insert(ctx, docs...))
	}
}

func BenchmarkUpdate_UniqueIndex_1k(b *testing.B) {
	coll := setupBenchUniqueCollection(b, 1000, anystore.IndexInfo{Fields: []string{"uid"}, Unique: true})
	b.ResetTimer()
	for n := range b.N {
		_, err := coll.Find(`{"uid": {"$lt": 100}}`).Update(ctx, fmt.Sprintf(`{"$set":{"val":%d}}`, n))
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkUpdate_NonUniqueIndex_1k(b *testing.B) {
	coll := setupBenchUniqueCollection(b, 1000, anystore.IndexInfo{Fields: []string{"uid"}})
	b.ResetTimer()
	for n := range b.N {
		_, err := coll.Find(`{"uid": {"$lt": 100}}`).Update(ctx, fmt.Sprintf(`{"$set":{"val":%d}}`, n))
		if err != nil {
			b.Fatal(err)
		}
	}
}

// --- Selectivity: High vs Low ---

func BenchmarkHighSelectivity_Index_10k(b *testing.B) {
	// a%100 → 100 docs match (1% selectivity)
	coll := setupBenchCollection(b, 10000, anystore.IndexInfo{Fields: []string{"a"}})
	benchCount(b, coll, `{"a": 50}`)
}

func BenchmarkLowSelectivity_Index_10k(b *testing.B) {
	// c%10 → 1000 docs match (10% selectivity)
	coll := setupBenchCollection(b, 10000, anystore.IndexInfo{Fields: []string{"c"}})
	benchCount(b, coll, `{"c": 5}`)
}

func BenchmarkLowSelectivity_FullScan_10k(b *testing.B) {
	coll := setupBenchCollection(b, 10000)
	benchCount(b, coll, `{"c": 5}`)
}

// --- FilterSort/SortNonPrefix: IndexSeek(b)+Sort vs IndexScan(a,b) with covering filter ---

func BenchmarkFilterSort_SortNonPrefix_500k(b *testing.B) {
	// Setup: 500k docs, compound index (a, b), single-field index (b).
	// Query: Find({"b": 25}).Sort("a")
	// b = i%50, so ~10k docs match (2% selectivity).
	n := 500000
	coll := setupBenchCollection(b, n,
		anystore.IndexInfo{Fields: []string{"a", "b"}},
		anystore.IndexInfo{Fields: []string{"b"}},
	)

	// Sub-benchmarks: default plan vs forced IndexScan with covering filter
	b.Run("Default", func(b *testing.B) {
		// CBO picks: IndexSeek(b) + Sort
		benchIter(b, coll.Find(`{"b": 25}`).Sort("a"))
	})

	b.Run("IndexScan_CoverFilter", func(b *testing.B) {
		// Force: IndexScan(a,b) with covering filter on b
		benchIter(b, coll.Find(`{"b": 25}`).Sort("a").IndexHint(
			anystore.IndexHint{IndexName: "a,b", Boost: 1000000},
		))
	})
}

func BenchmarkFilterSort_SortNonPrefix_10k(b *testing.B) {
	// Smaller dataset for quick iteration
	coll := setupBenchCollection(b, 10000,
		anystore.IndexInfo{Fields: []string{"a", "b"}},
		anystore.IndexInfo{Fields: []string{"b"}},
	)

	b.Run("Default", func(b *testing.B) {
		benchIter(b, coll.Find(`{"b": 25}`).Sort("a"))
	})

	b.Run("IndexScan_CoverFilter", func(b *testing.B) {
		benchIter(b, coll.Find(`{"b": 25}`).Sort("a").IndexHint(
			anystore.IndexHint{IndexName: "a,b", Boost: 1000000},
		))
	})
}

func BenchmarkFilterSort_SortNonPrefix_Limit_500k(b *testing.B) {
	// LIMIT query: Find({"b": 25}).Sort("a").Limit(10) with 500k docs.
	// This is where covering filter + sorted index scan should shine:
	// scan ~500 index entries to find 10 matches vs fetch+sort 10k docs.
	n := 500000
	coll := setupBenchCollection(b, n,
		anystore.IndexInfo{Fields: []string{"a", "b"}},
		anystore.IndexInfo{Fields: []string{"b"}},
	)

	b.Run("Default", func(b *testing.B) {
		benchIter(b, coll.Find(`{"b": 25}`).Sort("a").Limit(10))
	})

	b.Run("IndexScan_CoverFilter", func(b *testing.B) {
		benchIter(b, coll.Find(`{"b": 25}`).Sort("a").Limit(10).IndexHint(
			anystore.IndexHint{IndexName: "a,b", Boost: 1000000},
		))
	})
}

// ── Planner-CBO audit (act-19/20/21/22/23/24) ──
// act-19: $in multi-bound IndexScan Explain output and per-bound seek cost.
func TestIndex_Planner_InOperator_MultipleBounds(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"a"}}))

	for i := range 100 {
		require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(fmt.Sprintf(`{"id":%d,"a":%d}`, i, i))))
	}

	explain, err := coll.Find(`{"a":{"$in":[5,10,15,20]}}`).Explain(ctx)
	require.NoError(t, err)
	t.Log("Plan:", explain.Sql)
	t.Log("Rich:\n", explain.Plan)

	// Exactly 4 distinct fixed point bounds, one B-tree seek per value.
	assert.Equal(t,
		"IndexScan(a)[bounds=Bounds{['5','5'],['10','10'],['15','15'],['20','20']}] -> Fetch -> Filter -> Dedup(canonical)",
		explain.Sql)
	assert.NotContains(t, explain.Sql, "FullScan")
	// 4 seeks in the cost breakdown.
	assert.Contains(t, explain.Plan, "4×seek")

	// Correctness: exactly 4 docs, one per $in value, ascending scan order.
	count, err := coll.Find(`{"a":{"$in":[5,10,15,20]}}`).Count(ctx)
	require.NoError(t, err)
	assert.Equal(t, 4, count)
	assert.Equal(t, []string{"5", "10", "15", "20"},
		collectField(t, coll.Find(`{"a":{"$in":[5,10,15,20]}}`), "a"))
}

// act-20: Compound index equality-prefix + descending sort on the non-prefix
// field uses a reverse index scan, with no in-memory Sort.
func TestIndex_Planner_CompoundEqualityPrefix_ReverseSort(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"c", "a"}}))

	for i := range 100 {
		require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(fmt.Sprintf(`{"id":%d,"c":%d,"a":%d}`, i, i%10, i))))
	}

	explain, err := coll.Find(`{"c":5}`).Sort("-a").Explain(ctx)
	require.NoError(t, err)
	t.Log("Plan:", explain.Sql)

	assert.Contains(t, explain.Sql, "IndexScan(c,a)")
	assert.Contains(t, explain.Sql, "(reverse)")
	assert.Contains(t, explain.Sql, "[bounds=Bounds{['5','5']}]")
	assert.NotContains(t, explain.Sql, "-> Sort")

	// All c==5, a strictly descending.
	cVals := collectField(t, coll.Find(`{"c":5}`).Sort("-a"), "c")
	aVals := collectField(t, coll.Find(`{"c":5}`).Sort("-a"), "a")
	require.Len(t, aVals, 10)
	for _, cv := range cVals {
		assert.Equal(t, "5", cv)
	}
	for i := 1; i < len(aVals); i++ {
		prev, _ := strconv.Atoi(aVals[i-1])
		cur, _ := strconv.Atoi(aVals[i])
		assert.Greater(t, prev, cur, "a not strictly descending at %d", i)
	}
	assert.Equal(t, []string{"95", "85", "75", "65", "55", "45", "35", "25", "15", "5"}, aVals)
}

// act-21: No-filter no-sort query with usable indexes present still chooses FullScan.
func TestIndex_Planner_NoFilterNoSort_WithIndexesUsesFullScan(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"a"}}))
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"b"}}))

	for i := range 50 {
		require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(fmt.Sprintf(`{"id":%d,"a":%d,"b":%d}`, i, i%10, i%7))))
	}

	explain, err := coll.Find(nil).Explain(ctx)
	require.NoError(t, err)
	t.Log("Plan:", explain.Sql)

	assert.Contains(t, explain.Sql, "FullScan")
	assert.NotContains(t, explain.Sql, "IndexScan")

	// Both indexes reported, none used.
	assert.Len(t, explain.Indexes, 2)
	for _, idx := range explain.Indexes {
		assert.False(t, idx.Used, "index %s should not be used", idx.Name)
	}

	count, err := coll.Find(nil).Count(ctx)
	require.NoError(t, err)
	assert.Equal(t, 50, count)
}

// act-22: IndexHint on an index with neither bounds nor sort coverage is a silent no-op.
func TestIndex_Planner_HintOnUnusableIndex_IsNoOp(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"a"}}))
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"b"}}))

	for i := range 100 {
		require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(fmt.Sprintf(`{"id":%d,"a":%d,"b":%d}`, i, i%10, i%7))))
	}

	explain, err := coll.Find(`{"a":5}`).
		IndexHint(anystore.IndexHint{IndexName: "b", Boost: 1000000}).
		Explain(ctx)
	require.NoError(t, err)
	t.Log("Plan:", explain.Sql)

	// The hint on the unusable (b) index cannot conjure a candidate; (a) is used.
	assert.Contains(t, explain.Sql, "IndexScan(a)")
	assert.NotContains(t, explain.Sql, "IndexScan(b)")
	require.NotEmpty(t, explain.Indexes)
	assert.Equal(t, "a", explain.Indexes[0].Name)
	assert.True(t, explain.Indexes[0].Used)

	countHinted, err := coll.Find(`{"a":5}`).
		IndexHint(anystore.IndexHint{IndexName: "b", Boost: 1000000}).Count(ctx)
	require.NoError(t, err)
	assert.Equal(t, 10, countHinted)
	countPlain, err := coll.Find(`{"a":5}`).Count(ctx)
	require.NoError(t, err)
	assert.Equal(t, 10, countPlain)
}

// act-23: Partial-prefix query on a UNIQUE compound index uses range IndexScan,
// not the CoverLookup point-lookup path.
func TestIndex_Planner_UniqueCompound_PrefixUsesRangeScan(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"a", "b"}, Unique: true}))

	// Distinct (a,b) pairs: a=i%10, b=i -> 100 distinct pairs.
	for i := range 100 {
		require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(fmt.Sprintf(`{"id":%d,"a":%d,"b":%d}`, i, i%10, i))))
	}

	// Prefix-only: not a point lookup -> range IndexScan, returns all 10.
	explainPrefix, err := coll.Find(`{"a":5}`).Explain(ctx)
	require.NoError(t, err)
	t.Log("Prefix plan:", explainPrefix.Sql)
	assert.Contains(t, explainPrefix.Sql, "IndexScan(a,b)")
	assert.NotContains(t, explainPrefix.Sql, "CoverLookup")

	countPrefix, err := coll.Find(`{"a":5}`).Count(ctx)
	require.NoError(t, err)
	assert.Equal(t, 10, countPrefix)

	// Full equality -> CoverLookup point lookup, returns 1.
	explainFull, err := coll.Find(`{"a":5,"b":5}`).Explain(ctx)
	require.NoError(t, err)
	t.Log("Full plan:", explainFull.Sql)
	assert.Contains(t, explainFull.Sql, "CoverLookup(a,b)")

	countFull, err := coll.Find(`{"a":5,"b":5}`).Count(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, countFull)
}

// act-24: FullScan with no-sort + small limit uses the early-termination scan
// estimate; the index seek gets the same credit, and on a 50% range its five
// fetches price below the scan's ten reads.
func TestIndex_Planner_FullScanLimit_EarlyTerminationCost(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"a"}}))

	for i := range 2000 {
		require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(fmt.Sprintf(`{"id":%d,"a":%d}`, i, i%100))))
	}

	explain, err := coll.Find(`{"a":{"$gte":50}}`).Limit(5).Explain(ctx)
	require.NoError(t, err)
	t.Log("Plan:", explain.Sql)
	t.Log("Rich:\n", explain.Plan)

	assert.Equal(t, "IndexScan(a)[bounds=Bounds{['50','<string>')}] -> Fetch -> Filter -> Dedup(canonical) -> Limit(5)", explain.Sql)
	// About ten reads find five matches at 50%. The exact numbers follow the
	// range estimate, which interpolates over the pages of the index.
	assert.Regexp(t, `FullScan +cost=(2[89]|3\d|4[0-2])\.\d +est_rows=([89]|1[0-2])\n`, explain.Plan)
	assert.Contains(t, explain.Plan, "IndexSeek(a)              cost=18.0       est_rows=5", "five fetches, not the thousand in range")

	// Correctness: exactly 5 docs in the window.
	docs := collectDocs(t, coll.Find(`{"a":{"$gte":50}}`).Limit(5))
	assert.Len(t, docs, 5)
}

// An index filled in ascending order ends in a leaf that holds one entry just
// after the leaf before it filled up. A range over the newest few entries is
// still a few rows then, not a share of a full leaf, and is read by its index.
// Under the root of a tree no leaf starts with one entry yet, and the index here
// has two levels: the plan has to stay the same once one does.
func TestIndex_Planner_NewestOfAscendingIndex(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"ts"}}))
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"type"}}))
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"name"}}))

	for n := range 1500 {
		require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(fmt.Sprintf(
			`{"id":%d,"ts":%d,"type":"t%d","name":"n%04d"}`, n, n, n%50, n*7919%10000))))
		if n < 500 {
			continue
		}
		for _, q := range []anystore.Query{
			coll.Find(fmt.Sprintf(`{"ts":{"$gt":%d},"type":"t%d"}`, n-3, n%50)),
			coll.Find(fmt.Sprintf(`{"ts":{"$gt":%d}}`, n-3)).Sort("name").Limit(1),
		} {
			explain, err := q.Explain(ctx)
			require.NoError(t, err)
			require.Contains(t, explain.Sql, "(ts)", "%d documents\n%s", n+1, explain.Plan)
		}
	}
}

// setupBenchRangeDesc creates a collection with n docs carrying unique string
// pks ("docNNNNNNNN"), the shape of the descending-range over-scan report:
// with the End bound dropped, Find(id>lo AND id<hi).Sort("-id").Limit(k)
// started the reverse cursor at the LAST key and filter-discarded every row
// above hi — O(rows above hi) instead of O(k).
func setupBenchRangeDesc(b *testing.B, n int) anystore.Collection {
	b.Helper()
	fx := newFixture(b)
	coll, err := fx.CreateCollection(ctx, "rangedesc")
	require.NoError(b, err)
	docs := make([]*anyenc.Value, 0, 1000)
	for i := 0; i < n; i++ {
		docs = append(docs, anyenc.MustParseJson(fmt.Sprintf(`{"id":"doc%08d"}`, i)))
		if len(docs) == 1000 {
			require.NoError(b, coll.Insert(ctx, docs...))
			docs = docs[:0]
		}
	}
	if len(docs) > 0 {
		require.NoError(b, coll.Insert(ctx, docs...))
	}
	return coll
}

// BenchmarkRangeDescLimit_200k: descending two-sided pk range with a limit,
// near the bottom and near the top of the keyspace. With tight idBounds the
// two are equivalent (seek to hi, walk k rows); with the End dropped the
// near-bottom case scanned ~the whole collection per query.
func BenchmarkRangeDescLimit_200k(b *testing.B) {
	coll := setupBenchRangeDesc(b, 200_000)
	run := func(b *testing.B, filter string) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			it, err := coll.Find(filter).Sort("-id").Limit(10).Iter(ctx)
			require.NoError(b, err)
			n := 0
			for it.Next() {
				n++
			}
			require.NoError(b, it.Err())
			require.NoError(b, it.Close())
			if n != 10 {
				b.Fatalf("expected 10 rows, got %d", n)
			}
		}
	}
	b.Run("near_bottom", func(b *testing.B) {
		run(b, `{"id":{"$gt":"doc00000100","$lt":"doc00001000"}}`)
	})
	b.Run("near_top", func(b *testing.B) {
		run(b, `{"id":{"$gt":"doc00198000","$lt":"doc00199000"}}`)
	})
	b.Run("forward_count", func(b *testing.B) {
		// Forward no-limit overrun: Count(lo<id<hi) must stop at hi.
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			n, err := coll.Find(`{"id":{"$gt":"doc00000100","$lt":"doc00001000"}}`).Count(ctx)
			require.NoError(b, err)
			if n != 899 {
				b.Fatalf("expected 899, got %d", n)
			}
		}
	})
}

// A cost tie resolves on the index name, not on the order the collection lists
// its indexes in — creation order when live (EnsureIndex appends), catalog key
// order after a reopen — so every session picks the same plan.
func TestPlanner_PlanStableAcrossReopen(t *testing.T) {
	skipIfInMemory(t, "the database is closed and reopened")
	tmpDir, err := os.MkdirTemp("", "plan-order-*")
	require.NoError(t, err)
	defer os.RemoveAll(tmpDir)

	fx1 := newFixturePath(t, tmpDir)
	coll, err := fx1.CreateCollection(ctx, "objects")
	require.NoError(t, err)
	for _, name := range []string{"zzz", "mmm", "aaa"} {
		require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Name: name, Fields: []string{name}}))
	}
	// Identical cardinality on every indexed field => a genuine cost tie.
	for i := range 100 {
		require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(
			fmt.Sprintf(`{"id":%d,"zzz":%d,"mmm":%d,"aaa":%d}`, i, i%10, i%10, i%10))))
	}

	const tiedCond = `{"zzz":1,"mmm":1,"aaa":1}`
	freshNames := plannerIndexNames(coll)
	freshExplain, err := coll.Find(tiedCond).Explain(ctx)
	require.NoError(t, err)
	freshCosts := map[string]float64{}
	for _, ie := range freshExplain.Indexes {
		freshCosts[ie.Name] = ie.Cost
	}
	freshCount, err := coll.Find(tiedCond).Count(ctx)
	require.NoError(t, err)
	require.NoError(t, fx1.Close())

	fx2 := newFixturePath(t, tmpDir)
	coll2, err := fx2.OpenCollection(ctx, "objects")
	require.NoError(t, err)
	reopenedNames := plannerIndexNames(coll2)
	reopenedExplain, err := coll2.Find(tiedCond).Explain(ctx)
	require.NoError(t, err)
	reopenedCount, err := coll2.Find(tiedCond).Count(ctx)
	require.NoError(t, err)

	// This test only means something if the three seeks genuinely tie: the
	// name rung fires on an exact cost tie and nothing else. Assert it, so a
	// cost-model change that separates the costs fails loudly instead of
	// turning the test into a silent no-op.
	require.Len(t, freshCosts, 3)
	for name, cost := range freshCosts {
		assert.Equalf(t, freshCosts["aaa"], cost,
			"index %s must tie with the others for this test to exercise the tie-break", name)
	}

	// The two sessions see the indexes in different orders — creation order
	// live, catalog (name) order after a reopen. That is the input the planner
	// must not be sensitive to. Logged rather than asserted: normalizing the
	// load order is a legitimate future fix, and it must not fail this test.
	assert.ElementsMatch(t, freshNames, reopenedNames)
	t.Logf("index order: live=%v reopened=%v", freshNames, reopenedNames)

	assert.Equal(t, freshCount, reopenedCount, "row count must not depend on the session")
	assert.Equal(t, plannerUsedIndex(t, freshExplain), plannerUsedIndex(t, reopenedExplain),
		"a tied plan must resolve identically on a fresh and a reopened collection")
	assert.Equal(t, "aaa", plannerUsedIndex(t, freshExplain),
		"an exact cost tie resolves on the lowest index name")
	// The whole explain output — chosen plan, costs and the candidate listing —
	// is reproducible across sessions.
	assert.Equal(t, freshExplain.Plan, reopenedExplain.Plan)
}

func plannerIndexNames(coll anystore.Collection) []string {
	var names []string
	for _, idx := range coll.GetIndexes() {
		names = append(names, idx.Info().Name)
	}
	return names
}

func plannerUsedIndex(t *testing.T, explain anystore.Explain) string {
	t.Helper()
	var used []string
	for _, ie := range explain.Indexes {
		if ie.Used {
			used = append(used, ie.Name)
		}
	}
	return strings.Join(used, ",")
}

func plannerIndexUsed(explain anystore.Explain, name string) bool {
	for _, ie := range explain.Indexes {
		if ie.Used && ie.Name == name {
			return true
		}
	}
	return false
}

// A presence scan is priced, not preferred: it walks and fetches every entry
// of the sparse index, so it loses to a full scan once most documents carry
// the field.
func TestPlanner_PresenceScanCostedAgainstFullScan(t *testing.T) {
	for _, tc := range []struct {
		name      string
		every     int // one document in `every` lacks the field
		wantIndex bool
	}{
		{"dense", 400, false},
		{"rare", 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fx := newFixture(t)
			coll, err := fx.CreateCollection(ctx, "c")
			require.NoError(t, err)
			require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Name: "p", Fields: []string{"p"}, Sparse: true}))
			want := 0
			for i := range 400 {
				doc := fmt.Sprintf(`{"id":%d,"p":%d}`, i, i)
				if (tc.every == 0 && i%40 != 0) || (tc.every != 0 && i%tc.every == 1) {
					doc = fmt.Sprintf(`{"id":%d}`, i)
				} else {
					want++
				}
				require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(doc)))
			}
			q := coll.Find(`{"p":{"$exists":true}}`)
			explain, err := q.Explain(ctx)
			require.NoError(t, err)
			assert.Equal(t, tc.wantIndex, plannerIndexUsed(explain, "p"), explain.Sql)
			cnt, err := q.Count(ctx)
			require.NoError(t, err)
			assert.Equal(t, want, cnt)
		})
	}
}

// The presence predicate is priced from the sparse index's population
// in the combined selectivity, so a LIMIT does not make a full scan look
// cheaper than the index that holds exactly the matching documents.
func TestPlanner_PresenceScanUnderLimit(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "c")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx,
		anystore.IndexInfo{Name: "opt", Fields: []string{"opt"}, Sparse: true},
		anystore.IndexInfo{Name: "n", Fields: []string{"n"}},
	))
	var want []int
	for i := range 2000 {
		d := fmt.Sprintf(`{"id":%d,"n":%d}`, i, i%100)
		if i%100 == 0 {
			d = fmt.Sprintf(`{"id":%d,"n":%d,"opt":%d}`, i, i%100, i)
			want = append(want, i)
		}
		require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(d)))
	}
	for _, q := range []anystore.Query{
		coll.Find(`{"opt":{"$exists":true}}`).Limit(5),
		coll.Find(`{"opt":{"$exists":true}}`).Sort("n").Limit(5),
		coll.Find(`{"opt":{"$exists":true},"n":{"$lt":50}}`).Limit(5),
	} {
		ex, err := q.Explain(ctx)
		require.NoError(t, err)
		assert.True(t, plannerIndexUsed(ex, "opt"), ex.Plan)
		assert.Len(t, collectIntField(t, q, "id"), 5)
	}
	assert.Equal(t, want, collectIntField(t, coll.Find(`{"opt":{"$exists":true}}`).Sort("id"), "id"))
}

// fillRange inserts n docs {"id":i,"a":i} into a fresh collection with an
// index on the given field spec.
func fillRange(t *testing.T, fx *fixture, name, indexField string, n int) anystore.Collection {
	t.Helper()
	coll, err := fx.CreateCollection(ctx, name)
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Name: "a", Fields: []string{indexField}}))
	docs := make([]*anyenc.Value, 0, n)
	for i := 0; i < n; i++ {
		docs = append(docs, anyenc.MustParseJson(fmt.Sprintf(`{"id":%d,"a":%d}`, i, i)))
	}
	require.NoError(t, coll.Insert(ctx, docs...))
	return coll
}

// planSelectivity reads the filter-wide selectivity Explain prints
// ("Selectivity: 0.02 (…)").
func planSelectivity(t *testing.T, plan string) float64 {
	t.Helper()
	for _, l := range strings.Split(plan, "\n") {
		var sel float64
		if _, err := fmt.Sscanf(strings.TrimSpace(l), "Selectivity: %f", &sel); err == nil {
			return sel
		}
	}
	t.Fatalf("no selectivity line in plan:\n%s", plan)
	return 0
}

// candidateEstRows reads the est_rows Explain prints for the named candidate
// ("1. IndexSeek(tags)  cost=… est_rows=808").
func candidateEstRows(t *testing.T, plan, candidate string) float64 {
	t.Helper()
	for _, l := range strings.Split(plan, "\n") {
		if !strings.Contains(l, candidate+" ") {
			continue
		}
		if i := strings.Index(l, "est_rows="); i >= 0 {
			var rows float64
			if _, err := fmt.Sscanf(l[i:], "est_rows=%f", &rows); err == nil {
				return rows
			}
		}
	}
	t.Fatalf("no candidate %s in plan:\n%s", candidate, plan)
	return 0
}

// TestCBO_TightBounds_TwoSidedRange: the estimation channel rates a two-sided
// range by BOTH ends — (lo,hi), not the (lo,+inf) that And.IndexBounds keeps
// for the seek on an unproven index — so a ~2%-selective query is priced as
// such.
func TestCBO_TightBounds_TwoSidedRange(t *testing.T) {
	fx := newFixture(t)

	run := func(t *testing.T, coll anystore.Collection) {
		// a in (2000,2100) → ~2% of 5000 docs, mid-keyspace. Index must win.
		explain, err := coll.Find(`{"a":{"$gt":2000,"$lt":2100}}`).Explain(ctx)
		require.NoError(t, err)
		assert.Contains(t, explain.Sql, "Index",
			"mid-keyspace two-sided range must use the index, got: %s", explain.Sql)
		// The coarse per-field estimate (the "Selectivity:" header) is the
		// interpolated two-sided fraction, not (lo,+inf) and not the default.
		assert.Less(t, planSelectivity(t, explain.Plan), 0.1,
			"two-sided range selectivity must be rated by both ends:\n%s", explain.Plan)

		// Broad two-sided range (~98%) must still favor the full scan.
		explain, err = coll.Find(`{"a":{"$gt":50,"$lt":4950}}`).Explain(ctx)
		require.NoError(t, err)
		assert.Contains(t, explain.Sql, "FullScan",
			"broad two-sided range must stay on full scan, got: %s", explain.Sql)
	}

	t.Run("ascending index", func(t *testing.T) {
		run(t, fillRange(t, fx, "asc", "a", 5000))
	})
	t.Run("descending index", func(t *testing.T) {
		// Reverse-flagged fields are stored bit-inverted; the estimation
		// bounds must be transformed into stored-key space before ranking,
		// or the fraction clamps to ~0 and the fix silently goes inert.
		run(t, fillRange(t, fx, "desc", "-a", 5000))
	})
}

// TestQuery_PkContradiction_Unsat: a contradictory constraint on the primary
// key provably matches nothing — pk values are scalars by construction (array
// pks are rejected on write), so all four verbs short-circuit to zero.
func TestQuery_PkContradiction_Unsat(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "pkunsat")
	require.NoError(t, err)
	require.NoError(t, coll.Insert(ctx,
		anyenc.MustParseJson(`{"id":1,"a":1}`),
		anyenc.MustParseJson(`{"id":6,"a":2}`),
	))

	for _, filter := range []string{
		`{"id":{"$gt":5,"$lt":3}}`,
		`{"$and":[{"id":1},{"id":2}]}`,
		`{"id":{"$in":[1,2],"$gte":5}}`,
	} {
		t.Run(filter, func(t *testing.T) {
			assertQueryCount(t, coll.Find(filter), 0)

			it, err := coll.Find(filter).Iter(ctx)
			require.NoError(t, err)
			assert.False(t, it.Next(), "Iter must be empty")
			require.NoError(t, it.Err())
			require.NoError(t, it.Close())

			res, err := coll.Find(filter).Update(ctx, `{"$set":{"a":9}}`)
			require.NoError(t, err)
			assert.Equal(t, 0, res.Matched)

			dres, err := coll.Find(filter).Delete(ctx)
			require.NoError(t, err)
			assert.Equal(t, 0, dres.Modified)

			// Explain deliberately bypasses the short-circuit and still
			// produces a plan for debugging.
			explain, err := coll.Find(filter).Explain(ctx)
			require.NoError(t, err)
			assert.NotEmpty(t, explain.Sql)
		})
	}
	assertCollCount(t, coll, 2)
}

// TestQuery_ArrayContradiction_MustMatch pins the soundness boundary of the
// unsat short-circuit: a "contradictory" range on a NON-pk field still matches
// array values element-wise ({a:[6,1]}: 6>5 via one element, 1<3 via another),
// so it must NOT be short-circuited — on any verb, with or without an index.
func TestQuery_ArrayContradiction_MustMatch(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "arrunsat")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Name: "a", Fields: []string{"a"}}))
	require.NoError(t, coll.Insert(ctx,
		anyenc.MustParseJson(`{"id":1,"a":[6,1]}`),
		anyenc.MustParseJson(`{"id":2,"a":4}`),
	))

	const filter = `{"a":{"$gt":5,"$lt":3}}`
	hint := anystore.IndexHint{IndexName: "a", Boost: 1_000_000}

	// Sanity: the filter really matches the array doc.
	f := query.MustParseCondition(filter)
	require.True(t, f.Ok(anyenc.MustParseJson(`{"a":[6,1]}`), nil))

	for _, q := range []func() anystore.Query{
		func() anystore.Query { return coll.Find(filter) },
		func() anystore.Query { return coll.Find(filter).IndexHint(hint) },
	} {
		assertQueryCount(t, q(), 1)

		it, err := q().Iter(ctx)
		require.NoError(t, err)
		n := 0
		for it.Next() {
			n++
		}
		require.NoError(t, it.Err())
		require.NoError(t, it.Close())
		assert.Equal(t, 1, n, "Iter must yield the array doc")

		res, err := q().Update(ctx, `{"$set":{"touched":true}}`)
		require.NoError(t, err)
		assert.Equal(t, 1, res.Matched, "Update must match the array doc")
	}

	dres, err := coll.Find(filter).Delete(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, dres.Modified, "Delete must remove the array doc")
	assertCollCount(t, coll, 1)
}

// TestCBO_TightBounds_AscAndDescIndexesOneField pins calculateSelectivity's
// usedFields dedup when BOTH an ascending and a descending index cover the
// same field: whichever index enumerates first, the two-sided range is rated
// by both ends (each index's tight estimation bounds go through its own
// reverse-flag transform).
func TestCBO_TightBounds_AscAndDescIndexesOneField(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "ascdesc")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx,
		anystore.IndexInfo{Name: "asc", Fields: []string{"a"}},
		anystore.IndexInfo{Name: "desc", Fields: []string{"-a"}},
	))
	docs := make([]*anyenc.Value, 0, 5000)
	for i := 0; i < 5000; i++ {
		docs = append(docs, anyenc.MustParseJson(fmt.Sprintf(`{"id":%d,"a":%d}`, i, i)))
	}
	require.NoError(t, coll.Insert(ctx, docs...))

	explain, err := coll.Find(`{"a":{"$gt":2000,"$lt":2100}}`).Explain(ctx)
	require.NoError(t, err)
	assert.Contains(t, explain.Sql, "Index", "plan: %s", explain.Sql)
	assert.Less(t, planSelectivity(t, explain.Plan), 0.1,
		"two-sided range selectivity must be interpolated regardless of index order:\n%s", explain.Plan)
}

// TestCBO_RangeInterpolation_DenseIndex exercises the end-to-end plan-time
// B-tree page interpolation: on a DENSE index (every doc indexed), a selective
// range is rated at its measured ~1% and uses the index, while a broad range
// is rated broad and stays on a full scan — neither at the unmeasured
// default, which would also pick the index.
func TestCBO_RangeInterpolation_DenseIndex(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"a"}}))

	// 5000 docs with a = 0..4999 (uniform, dense index).
	const n = 5000
	docs := make([]*anyenc.Value, 0, n)
	for i := 0; i < n; i++ {
		docs = append(docs, anyenc.MustParseJson(fmt.Sprintf(`{"id":%d,"a":%d}`, i, i)))
	}
	require.NoError(t, coll.Insert(ctx, docs...))

	t.Run("selective range uses index", func(t *testing.T) {
		// a < 50  → ~1% of the collection. Index must win.
		explain, err := coll.Find(`{"a":{"$lt":50}}`).Explain(ctx)
		require.NoError(t, err)
		assert.Contains(t, explain.Sql, "Index",
			"selective range must use the index, got: %s", explain.Sql)
		assert.Less(t, planSelectivity(t, explain.Plan), 0.05, "measured, not the default:\n%s", explain.Plan)
	})

	t.Run("selective high range uses index", func(t *testing.T) {
		// a > 4950 → ~1% of the collection (one-sided $gt). Index must win.
		explain, err := coll.Find(`{"a":{"$gt":4950}}`).Explain(ctx)
		require.NoError(t, err)
		assert.Contains(t, explain.Sql, "Index",
			"selective one-sided range must use the index, got: %s", explain.Sql)
		assert.Less(t, planSelectivity(t, explain.Plan), 0.05, "measured, not the default:\n%s", explain.Plan)
	})

	t.Run("broad range stays full scan", func(t *testing.T) {
		// a > 50 → ~99% of the collection. Random-fetching ~all docs via the index
		// is far costlier than a sequential scan; full scan must win.
		explain, err := coll.Find(`{"a":{"$gt":50}}`).Explain(ctx)
		require.NoError(t, err)
		assert.Contains(t, explain.Sql, "FullScan",
			"broad range must stay on full scan, got: %s", explain.Sql)
	})
}

// TestCBO_RangeInterpolation_MultikeyIndex: a range over an ARRAY field is
// priced from the interpolated entry fraction too. A multikey index holds one
// entry per element, and the seek fetches once per in-range entry, so the
// fraction times the entry count prices the seek exactly and bounds the
// matched documents from above; the unmeasured default would price it at a
// quarter of the collection.
func TestCBO_RangeInterpolation_MultikeyIndex(t *testing.T) {
	fx := newFixture(t)
	const n = 5000

	run := func(t *testing.T, coll anystore.Collection, index, selective, broad string, want int) {
		explain, err := coll.Find(selective).Explain(ctx)
		require.NoError(t, err)
		assert.Contains(t, explain.Sql, "IndexScan("+index+")",
			"selective range over an array field must use the index, got: %s", explain.Sql)
		assert.Less(t, planSelectivity(t, explain.Plan), 0.1,
			"selectivity must be interpolated, not the default:\n%s", explain.Plan)
		// One in-range element per matching doc: the seek's rows are the
		// in-range entries, within interpolation error.
		rows := candidateEstRows(t, explain.Plan, "IndexSeek("+index+")")
		assert.Greater(t, rows, float64(want)/2, "est_rows far below the in-range entries:\n%s", explain.Plan)
		assert.Less(t, rows, float64(want)*2, "est_rows far above the in-range entries:\n%s", explain.Plan)
		count, err := coll.Find(selective).Count(ctx)
		require.NoError(t, err)
		assert.Equal(t, want, count)

		explain, err = coll.Find(broad).Explain(ctx)
		require.NoError(t, err)
		assert.Contains(t, explain.Sql, "FullScan",
			"broad range over an array field must stay on full scan, got: %s", explain.Sql)
	}

	t.Run("top-level array", func(t *testing.T) {
		coll, err := fx.CreateCollection(ctx, "tags")
		require.NoError(t, err)
		require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Name: "tags", Fields: []string{"tags"}}))
		docs := make([]*anyenc.Value, 0, n)
		for i := 0; i < n; i++ {
			// Three entries per doc over [0, 3n): the top 1.3% of entries
			// belong to the 200 docs with i >= 4800.
			docs = append(docs, anyenc.MustParseJson(fmt.Sprintf(`{"id":%d,"tags":[%d,%d,%d]}`, i, i, i+n, i+2*n)))
		}
		require.NoError(t, coll.Insert(ctx, docs...))
		run(t, coll, "tags", `{"tags":{"$gt":14799}}`, `{"tags":{"$gt":1000}}`, 200)
	})

	t.Run("array of objects path", func(t *testing.T) {
		coll, err := fx.CreateCollection(ctx, "items")
		require.NoError(t, err)
		require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Name: "items.v", Fields: []string{"items.v"}}))
		docs := make([]*anyenc.Value, 0, n)
		for i := 0; i < n; i++ {
			docs = append(docs, anyenc.MustParseJson(fmt.Sprintf(`{"id":%d,"items":[{"v":%d},{"v":%d}]}`, i, i, i+n)))
		}
		require.NoError(t, coll.Insert(ctx, docs...))
		run(t, coll, "items.v", `{"items.v":{"$gt":9899}}`, `{"items.v":{"$gt":500}}`, 100)
	})
}

// TestCBO_ElemMatch_RangeOnArrayIndex: a value-form $elemMatch binds its
// operators to one element, so a two-sided range inside it seeks the array
// index with BOTH ends — the plain {$gte,$lt} spelling can only seek one end,
// because each operator may be satisfied by a different element.
func TestCBO_ElemMatch_RangeOnArrayIndex(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "toks")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx,
		anystore.IndexInfo{Name: "toks", Fields: []string{"toks"}},
		anystore.IndexInfo{Name: "rtoks", Fields: []string{"-toks"}},
	))
	const n = 5000
	docs := make([]*anyenc.Value, 0, n)
	for i := 0; i < n; i++ {
		docs = append(docs, anyenc.MustParseJson(fmt.Sprintf(`{"id":%d,"toks":["w%05d","x%05d"]}`, i, i, i)))
	}
	require.NoError(t, coll.Insert(ctx, docs...))
	hint := func(name string, boost int) anystore.IndexHint {
		return anystore.IndexHint{IndexName: name, Boost: boost}
	}
	countWith := func(q string, hints ...anystore.IndexHint) int {
		c, err := coll.Find(q).IndexHint(hints...).Count(ctx)
		require.NoError(t, err)
		return c
	}

	q := `{"toks":{"$elemMatch":{"$gte":"w04900","$lt":"w04950"}}}`
	explain, err := coll.Find(q).IndexHint(hint("toks", 1000000)).Explain(ctx)
	require.NoError(t, err)
	assert.Contains(t, explain.Sql, "IndexScan(toks)", "plan: %s", explain.Sql)
	assert.Contains(t, explain.Sql, `['"w04900"','"w04950"')`, "both ends must bound the seek: %s", explain.Sql)
	assert.Equal(t, 50, countWith(q, hint("toks", 1000000)))
	// The reverse-declared index seeks the same range in inverted key space.
	explain, err = coll.Find(q).IndexHint(hint("rtoks", 1000000)).Explain(ctx)
	require.NoError(t, err)
	assert.Contains(t, explain.Sql, "IndexScan(rtoks)", "plan: %s", explain.Sql)
	assert.Equal(t, 50, countWith(q, hint("rtoks", 1000000)))
	// Unhinted, the planner's own choice seeks one of them.
	explain, err = coll.Find(q).Explain(ctx)
	require.NoError(t, err)
	assert.Contains(t, explain.Sql, "IndexScan(", "plan: %s", explain.Sql)
	assert.Equal(t, 50, countWith(q))
	scan, err := coll.Find(q).IndexHint(hint("toks", -1000000), hint("rtoks", -1000000)).Explain(ctx)
	require.NoError(t, err)
	assert.Contains(t, scan.Sql, "FullScan", "plan: %s", scan.Sql)
	assert.Equal(t, 50, countWith(q, hint("toks", -1000000), hint("rtoks", -1000000)))

	// No element can satisfy an empty intersection: nothing to seek, no match.
	empty := `{"toks":{"$elemMatch":{"$gt":"w04950","$lt":"w04900"}}}`
	assert.Equal(t, 0, countWith(empty))
	assert.Equal(t, 0, countWith(empty, hint("toks", 1000000)))

	// Without $elemMatch the operators range over different elements: every
	// doc's "x…" token satisfies $gte, and the "w…" token of every doc below
	// 4950 satisfies $lt. The seek keeps the first operator's half-open range
	// and the residual does the rest, so the index agrees with the scan.
	plain := `{"toks":{"$gte":"w04900","$lt":"w04950"}}`
	assert.Equal(t, 4950, countWith(plain))
	assert.Equal(t, 4950, countWith(plain, hint("toks", 1000000)))
	assert.Equal(t, 4950, countWith(plain, hint("rtoks", 1000000)))
}

// TestCBO_FanOutIndex_RatesSeekBounds: on an index whose entries outnumber
// the documents, a conjunction's intersection describes no document set (each
// operator may hold through a different element), so the filter-wide
// selectivity comes from the wide bounds the seek uses. Rating the
// intersection there would call a ~99% filter ~1% and send a LIMIT'd ordered
// scan on another index to a full scan of everything.
func TestCBO_FanOutIndex_RatesSeekBounds(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "toks")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx,
		anystore.IndexInfo{Name: "toks", Fields: []string{"toks"}},
		anystore.IndexInfo{Name: "n", Fields: []string{"n"}},
	))
	const n = 5000
	docs := make([]*anyenc.Value, 0, n)
	for i := 0; i < n; i++ {
		docs = append(docs, anyenc.MustParseJson(fmt.Sprintf(`{"id":%d,"n":%d,"toks":["w%05d","x%05d"]}`, i, i, i, i)))
	}
	require.NoError(t, coll.Insert(ctx, docs...))

	plain := `{"toks":{"$gte":"w04900","$lt":"w04950"}}`
	explain, err := coll.Find(plain).Explain(ctx)
	require.NoError(t, err)
	assert.GreaterOrEqual(t, planSelectivity(t, explain.Plan), 0.5,
		"a two-sided range over an array field matches through different elements:\n%s", explain.Plan)

	explain, err = coll.Find(plain).Sort("n").Limit(50).Explain(ctx)
	require.NoError(t, err)
	assert.Contains(t, explain.Sql, "IndexScan(n)",
		"an ordered scan that stops after ~50 rows must beat a full scan: %s", explain.Sql)
}

// TestCBO_PkRange_CreditsFullScan: a primary-key range restricts the scan
// itself, so it is priced at the fraction it covers — a 2% id range with a
// 30% indexed range is a short scan, not an index seek over 30%.
func TestCBO_PkRange_CreditsFullScan(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "pk")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Name: "s", Fields: []string{"s"}}))
	const n = 20000
	docs := make([]*anyenc.Value, 0, n)
	for i := 0; i < n; i++ {
		docs = append(docs, anyenc.MustParseJson(fmt.Sprintf(`{"id":%d,"s":%d}`, i, (i*7)%100)))
	}
	require.NoError(t, coll.Insert(ctx, docs...))

	q := `{"id":{"$gt":19599},"s":{"$gte":70}}`
	explain, err := coll.Find(q).Explain(ctx)
	require.NoError(t, err)
	assert.Contains(t, explain.Sql, "FullScan", "plan: %s", explain.Sql)
	assert.Contains(t, explain.Sql, "idBounds=", "the scan must carry the pk range: %s", explain.Sql)
	count, err := coll.Find(q).Count(ctx)
	require.NoError(t, err)
	seek, err := coll.Find(q).IndexHint(anystore.IndexHint{IndexName: "s", Boost: 1000000}).Count(ctx)
	require.NoError(t, err)
	assert.Equal(t, seek, count)
	assert.Equal(t, 120, count)

	// Without the pk range the 30% seek loses to the scan of everything.
	explain, err = coll.Find(`{"s":{"$gte":70}}`).Explain(ctx)
	require.NoError(t, err)
	assert.Contains(t, explain.Sql, "IndexScan(s)", "plan: %s", explain.Sql)
}

// TestCBO_MeasuredEmptyRange: a range the index holds nothing of is a
// measurement (a few entries at most), not an unmeasured range, so a LIMIT'd
// query seeks instead of scanning the collection for rows that are not there.
func TestCBO_MeasuredEmptyRange(t *testing.T) {
	fx := newFixture(t)
	coll := fillRange(t, fx, "empty", "a", 5000)
	explain, err := coll.Find(`{"a":{"$gt":100000}}`).Limit(10).Explain(ctx)
	require.NoError(t, err)
	assert.Contains(t, explain.Sql, "IndexScan(a)", "plan: %s", explain.Sql)
	count, err := coll.Find(`{"a":{"$gt":100000}}`).Limit(10).Count(ctx)
	require.NoError(t, err)
	assert.Equal(t, 0, count)
}

// TestCBO_KnnRangeResidualMeasured: the $knn driver/probe decision prices a
// range residual from the same interpolation as every other plan. A selective
// range probes the few candidates exactly; a broad one lets the ANN driver
// run. An unmeasured default would send both to the driver.
func TestCBO_KnnRangeResidualMeasured(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "knn_range")
	require.NoError(t, err)
	require.NoError(t, coll.CreateIndex(ctx, anystore.IndexInfo{
		Name: "emb", Kind: anystore.IndexKindVector,
		Vector: &anystore.VectorParams{Field: "v", Dim: 3, Metric: anystore.VectorL2, EfSearch: 64},
	}))
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Name: "a", Fields: []string{"a"}}))
	const n = 3000
	docs := make([]*anyenc.Value, 0, n)
	for i := 0; i < n; i++ {
		docs = append(docs, anyenc.MustParseJson(fmt.Sprintf(`{"id":%d,"v":[%d,1,2],"a":%d}`, i, i%50, i)))
	}
	require.NoError(t, coll.Insert(ctx, docs...))

	knn := `"v":{"$knn":{"$query":[3,1,2],"$k":4}}`
	explain, err := coll.Find(`{` + knn + `,"a":{"$gt":2970}}`).Explain(ctx)
	require.NoError(t, err)
	assert.Contains(t, explain.Sql, "VectorScore(", "a one-percent range probes its candidates: %s", explain.Sql)

	explain, err = coll.Find(`{` + knn + `,"a":{"$gt":300}}`).Explain(ctx)
	require.NoError(t, err)
	assert.Contains(t, explain.Sql, "KnnSearch(", "a ninety-percent range lets the driver run: %s", explain.Sql)
}

// queryIdsHinted runs Find(filter).Sort(sortSpec).Limit(limit).Offset(offset)
// forcing the named index so the IndexScan/IndexSeek path (the one the
// offset fast-skip optimizes) is exercised regardless of the cost model.
func queryIdsHinted(t *testing.T, coll anystore.Collection, idxName string, filter any, sortSpec string, limit, offset int) []int {
	t.Helper()
	q := coll.Find(filter).Sort(sortSpec)
	if idxName != "" {
		q = q.IndexHint(anystore.IndexHint{IndexName: idxName, Boost: 1_000_000})
	}
	if limit > 0 {
		q = q.Limit(uint(limit))
	}
	if offset > 0 {
		q = q.Offset(uint(offset))
	}
	iter, err := q.Iter(ctx)
	require.NoError(t, err)
	defer iter.Close()
	var ids []int
	for iter.Next() {
		d, derr := iter.Doc()
		require.NoError(t, derr)
		ids = append(ids, int(d.Value().GetInt("id")))
	}
	require.NoError(t, iter.Err())
	return ids
}

// TestOffsetSkip_IndexOrdered_PrefixSkip is the focused correctness proof for
// the indexed-sort OFFSET streaming-skip optimization. It asserts the core
// contract: applying Offset(O)[+Limit(L)] to an index-ordered scan yields
// EXACTLY full[O:O+L], where `full` is the same query's ordered output with
// no offset (so the fast-skip is disengaged for the baseline). This validates
// that the cursor-level skip is a pure prefix-skip of the deduped logical-row
// stream — including across btree page boundaries and through the
// scalar->multi-key transition for mixed/array single-field indexes.
func TestOffsetSkip_IndexOrdered_PrefixSkip(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "golden")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"a"}}))
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"b"}}))
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"a", "b"}}))
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"tags"}}))
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"m"}}))

	// 1500 docs: large enough that the (a)/(m)/(tags) indexes span many btree
	// pages, so high offsets cross page boundaries inside the cursor skip.
	const N = 1500
	for i := 0; i < N; i++ {
		// m: half scalar, half a 2-element array. A single-field index over m
		// therefore mixes scalar (multiKey=false) and array (multiKey=true)
		// entries, exercising the fast-skip's stop-at-first-multiKey fallback.
		var mField string
		if i%2 == 0 {
			mField = fmt.Sprintf(`"m":%d`, i%50)
		} else {
			mField = fmt.Sprintf(`"m":[%d,%d]`, i%50, (i%50)+1000)
		}
		doc := anyenc.MustParseJson(fmt.Sprintf(
			`{"id":%d,"a":%d,"b":%d,"tags":["tag-%d","cat-%d"],%s}`,
			i, i%100, (i/100)%50, i%20, i%10, mField))
		require.NoError(t, coll.Insert(ctx, doc))
	}

	offsets := []int{0, 1, 2, 7, 99, 100, 101, 250, 999, 1000, 1499, 1500, 1501, 3000}
	limits := []int{0, 1, 10, 137}

	cases := []struct {
		name string
		idx  string // forced index
		sort string
	}{
		{"single_scalar_a_asc", "a", "a"},         // single-field scalar — fast-skip ENGAGED
		{"single_scalar_a_desc", "a", "-a"},       // reverse fast-skip
		{"single_scalar_b_asc", "b", "b"},         // another scalar field
		{"single_array_tags_asc", "tags", "tags"}, // every doc multi-key — fast-skip bails immediately
		{"single_mixed_m_asc", "m", "m"},          // scalar->multiKey transition mid-skip
		{"single_mixed_m_desc", "m", "-m"},        // reverse, mixed
		{"compound_ab_a_asc", "a,b", "a"},         // compound index, scalar — fast-skip ENGAGED (1 entry/doc)
	}

	for _, c := range cases {
		c := c
		t.Run(c.name, func(t *testing.T) {
			// Baseline ordered stream with NO offset (fast-skip disengaged).
			full := queryIdsHinted(t, coll, c.idx, nil, c.sort, 0, 0)
			require.Lenf(t, full, N, "baseline must return all %d docs", N)

			for _, off := range offsets {
				for _, lim := range limits {
					got := queryIdsHinted(t, coll, c.idx, nil, c.sort, lim, off)

					lo := off
					if lo > len(full) {
						lo = len(full)
					}
					hi := len(full)
					if lim > 0 && lo+lim < hi {
						hi = lo + lim
					}
					want := append([]int(nil), full[lo:hi]...)

					require.Equalf(t, want, got,
						"case=%s off=%d lim=%d: Offset must be a pure prefix-skip of the index-ordered stream",
						c.name, off, lim)
				}
			}
		})
	}

	// Prove the optimization actually FIRES for the scalar single-field case:
	// Sort(a).Limit(10).Offset(1000) must fetch+parse only ~limit docs, not
	// ~limit+offset. The skipped 1000 rows are advanced at the index cursor
	// without any data-namespace fetch. For the array case (tags), every entry
	// is multi-key so the fast-skip bails immediately and the fetch count
	// stays ~limit+offset (slow-but-correct path preserved).
	t.Run("perf_proof_scalar_skips_fetch", func(t *testing.T) {
		pipeperf.Enable(true)
		defer pipeperf.Enable(false)

		const limit, offset = 10, 1000

		pipeperf.Reset()
		_ = queryIdsHinted(t, coll, "a", nil, "a", limit, offset)
		scalar := pipeperf.Snapshot().Planner

		pipeperf.Reset()
		_ = queryIdsHinted(t, coll, "tags", nil, "tags", limit, offset)
		array := pipeperf.Snapshot().Planner

		t.Logf("scalar(a): FetchYields=%d FetchNextCalls=%d", scalar.FetchYields, scalar.FetchNextCalls)
		t.Logf("array(tags): FetchYields=%d FetchNextCalls=%d", array.FetchYields, array.FetchNextCalls)

		// Scalar path: only the limit window is fetched (a small constant slack
		// well under the offset). Decisive proof the 1000 skipped rows are not
		// fetched.
		require.Lessf(t, int(scalar.FetchYields), limit+50,
			"scalar fast-skip must fetch ~limit docs, got %d (offset=%d)", scalar.FetchYields, offset)

		// Array path: the multi-key fallback still fetches across the offset
		// window (~limit+offset, scaled by the 2 entries/doc dedup), proving we
		// did NOT wrongly fast-skip a multi-key index.
		require.Greaterf(t, int(array.FetchYields), offset,
			"array index must keep the fetch-then-skip path, got %d fetches", array.FetchYields)
	})
}

func TestIndexScanCoveringFilterElision(t *testing.T) {
	newColl := func(t *testing.T, fx *fixture, arrayB bool) anystore.Collection {
		coll, err := fx.CreateCollection(ctx, "test")
		require.NoError(t, err)
		require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"a", "b"}}))
		var docs []*anyenc.Value
		for i := 0; i < 500; i++ {
			var doc string
			if arrayB {
				doc = fmt.Sprintf(`{"id":%d,"a":%d,"b":[%d,%d],"pad":"%s"}`, i, (7*i)%500, i%10, (i+3)%10, sortPad)
			} else {
				doc = fmt.Sprintf(`{"id":%d,"a":%d,"b":%d,"pad":"%s"}`, i, (7*i)%500, i%10, sortPad)
			}
			docs = append(docs, anyenc.MustParseJson(doc))
		}
		require.NoError(t, coll.Insert(ctx, docs...))
		return coll
	}

	for _, arrayB := range []bool{false, true} {
		name := "scalar-b"
		if arrayB {
			name = "multikey-b" // per-entry equality + DocDedup must stand in for the residual
		}
		t.Run(name, func(t *testing.T) {
			fx := newFixture(t)
			coll := newColl(t, fx, arrayB)

			elided := coll.Find(`{"b":5}`).Sort("a").Limit(100)
			shadow := coll.Find(`{"$and":[{"b":5},{"id":{"$exists":true}}]}`).Sort("a").Limit(100)
			got := collectIds(t, elided)
			want := collectIds(t, shadow)
			require.NotEmpty(t, want)
			assert.Equal(t, want, got)

			// No duplicate ids (multikey entries must still dedup without the
			// residual filter).
			seen := map[int]bool{}
			for _, id := range got {
				assert.False(t, seen[id], "duplicate id %d", id)
				seen[id] = true
			}

			// The covered scalar plan must have IndexFilter and no residual
			// Filter. A multikey (a,b) index gets no sort-service scan
			// candidate at all (array order is plan-dependent), so the elided
			// chain is unreachable there — only the differential equality
			// above applies.
			ex, err := elided.Explain(ctx)
			require.NoError(t, err)
			if !arrayB && assert.Contains(t, ex.Sql, "IndexFilter") {
				assert.NotContains(t, ex.Sql, "-> Filter ", "residual filter must be elided: %s", ex.Sql)
				assert.False(t, strings.HasSuffix(ex.Sql, "-> Filter") || strings.Contains(ex.Sql, "-> Filter -"),
					"residual filter must be elided: %s", ex.Sql)
			}
		})
	}

	t.Run("negative gates keep the residual", func(t *testing.T) {
		fx := newFixture(t)
		coll := newColl(t, fx, false)

		for _, tc := range []struct{ name, filter string }{
			{"uncovered extra field", `{"b":5,"pad":{"$exists":true}}`},
			{"two predicates on b", `{"b":{"$gte":5,"$lte":5}}`},
			{"in with two values", `{"b":{"$in":[5,6]}}`},
		} {
			t.Run(tc.name, func(t *testing.T) {
				ex, err := coll.Find(tc.filter).Sort("a").Limit(100).Explain(ctx)
				require.NoError(t, err)
				if strings.Contains(ex.Sql, "IndexFilter") {
					assert.Contains(t, ex.Sql, "-> Filter", "residual must stay for %s: %s", tc.filter, ex.Sql)
				}
			})
		}
	})
}

// The tests below differentially verify the two sort fast paths against
// equivalent queries that cannot take them:
//   - a filterless full scan + sort hands decoded bytes to SortIter
//     (Plan.DocRaw + RawSort) instead of parsing every row;
//   - an ordered index scan whose IndexFilterIter equality checks fully cover
//     the filter elides the post-fetch FilterIter.
// The shadow query carries an extra $exists conjunct on the pk, which every
// document satisfies but no index covers — forcing the parsed/filtered path
// while selecting the same documents.

// pad pushes every document above the 256-byte compression threshold so the
// raw path exercises s2-decoded bytes, matching production-shaped documents.
var sortPad = strings.Repeat("x", 300)

func sortFastpathFixture(t *testing.T, arrayVal bool) (*fixture, anystore.Collection) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(t, err)
	// 7i mod 101 permutes 0..100: unique scalar sort keys, insertion order
	// decorrelated from key order.
	var docs []*anyenc.Value
	for i := 0; i < 101; i++ {
		v := (7 * i) % 101
		var doc string
		if arrayVal {
			doc = fmt.Sprintf(`{"id":%d,"val":[%d,%d],"pad":"%s"}`, i, v, (v+13)%101, sortPad)
		} else {
			doc = fmt.Sprintf(`{"id":%d,"val":%d,"pad":"%s"}`, i, v, sortPad)
		}
		docs = append(docs, anyenc.MustParseJson(doc))
	}
	require.NoError(t, coll.Insert(ctx, docs...))
	return fx, coll
}

func collectIds(t *testing.T, q anystore.Query) []int {
	iter, err := q.Iter(ctx)
	require.NoError(t, err)
	defer iter.Close()
	var ids []int
	for iter.Next() {
		doc, err := iter.Doc()
		require.NoError(t, err)
		ids = append(ids, doc.Value().GetInt("id"))
	}
	require.NoError(t, iter.Err())
	return ids
}

func TestSortRawScan_MatchesParsedPath(t *testing.T) {
	for _, arrayVal := range []bool{false, true} {
		name := "scalar"
		if arrayVal {
			name = "array" // array sort field: raw path must fall back to parse
		}
		t.Run(name, func(t *testing.T) {
			_, coll := sortFastpathFixture(t, arrayVal)

			cases := []struct {
				sort          string
				limit, offset uint
			}{
				{"val", 10, 0},
				{"-val", 10, 0},
				{"val", 10, 25},
				{"val", 0, 0},  // full sort (TopK disabled)
				{"-val", 0, 0}, // full sort desc
			}
			for _, tc := range cases {
				t.Run(fmt.Sprintf("sort=%s limit=%d offset=%d", tc.sort, tc.limit, tc.offset), func(t *testing.T) {
					raw := coll.Find(nil).Sort(tc.sort)
					shadow := coll.Find(`{"id":{"$exists":true}}`).Sort(tc.sort)
					if tc.limit > 0 {
						raw, shadow = raw.Limit(tc.limit), shadow.Limit(tc.limit)
					}
					if tc.offset > 0 {
						raw, shadow = raw.Offset(tc.offset), shadow.Offset(tc.offset)
					}
					got := collectIds(t, raw)
					want := collectIds(t, shadow)
					require.NotEmpty(t, want)
					assert.Equal(t, want, got)
				})
			}

			// The fast path must actually be planned: filterless scan + sort.
			ex, err := coll.Find(nil).Sort("val").Limit(10).Explain(ctx)
			require.NoError(t, err)
			assert.Equal(t, "FullScan -> TopK(10) -> Limit(10)", ex.Sql)
		})
	}
}

// The unique-index CoverIter branch elides the residual FilterIter for
// covering counts (bounds fully represent the filter). These tests pin the
// Count == Iter parity on that branch: the elision must never change the
// counted set — including the gate-rejection shapes that must keep the
// residual, and the multikey dedup a unique array index needs.

func uniqueInColl(t *testing.T, n int) (fixture *fixture, coll anystore.Collection) {
	fx := newFixture(t)
	c, err := fx.CreateCollection(ctx, "users")
	require.NoError(t, err)
	require.NoError(t, c.CreateIndex(ctx, anystore.IndexInfo{Fields: []string{"email"}, Unique: true}))
	for i := 0; i < n; i++ {
		require.NoError(t, c.Insert(ctx, anyenc.MustParseJson(
			fmt.Sprintf(`{"id":%d,"email":"user%d@test.com","grp":%d}`, i, i, i%2))))
	}
	return fx, c
}

func countAndIterLen(t *testing.T, coll anystore.Collection, filter string) (int, int) {
	t.Helper()
	cnt, err := coll.Find(filter).Count(ctx)
	require.NoError(t, err)
	iterN := 0
	iter, err := coll.Find(filter).Iter(ctx)
	require.NoError(t, err)
	for iter.Next() {
		iterN++
	}
	require.NoError(t, iter.Err())
	require.NoError(t, iter.Close())
	return cnt, iterN
}

func TestUniqueInCountCovering(t *testing.T) {
	_, coll := uniqueInColl(t, 5000)

	var vals []string
	for i := 0; i < 100; i++ {
		vals = append(vals, fmt.Sprintf(`"user%d@test.com"`, i*7))
	}
	// Half the values miss (beyond the population): count = hits only.
	for i := 0; i < 50; i++ {
		vals = append(vals, fmt.Sprintf(`"missing%d@test.com"`, i))
	}
	in := fmt.Sprintf(`{"email":{"$in":[%s]}}`, strings.Join(vals, ","))

	cnt, iterN := countAndIterLen(t, coll, in)
	assert.Equal(t, 100, cnt)
	assert.Equal(t, cnt, iterN, "covering count must equal Iter cardinality")

	// Single-value Eq takes the same branch.
	cnt, iterN = countAndIterLen(t, coll, `{"email":"user42@test.com"}`)
	assert.Equal(t, 1, cnt)
	assert.Equal(t, cnt, iterN)

	// Duplicate $in values must not double-count the doc.
	cnt, _ = countAndIterLen(t, coll,
		`{"email":{"$in":["user7@test.com","user7@test.com"]}}`)
	assert.Equal(t, 1, cnt)
}

func TestUniqueInCountKeepsResidualWhenNotCovering(t *testing.T) {
	_, coll := uniqueInColl(t, 2000)

	// Second predicate on the bounded field: bounds over-approximate, the
	// residual must stay — $nin removes one of the $in hits.
	f := `{"email":{"$in":["user1@test.com","user2@test.com","user3@test.com"],"$nin":["user2@test.com"]}}`
	cnt, iterN := countAndIterLen(t, coll, f)
	assert.Equal(t, 2, cnt)
	assert.Equal(t, cnt, iterN)

	// Uncovered second field: the filter reaches beyond the index, residual
	// must stay — grp halves the hits.
	f = `{"email":{"$in":["user1@test.com","user2@test.com","user3@test.com","user4@test.com"]},"grp":0}`
	cnt, iterN = countAndIterLen(t, coll, f)
	assert.Equal(t, 2, cnt)
	assert.Equal(t, cnt, iterN)
}

// A unique index over an array field is still multikey: one doc fans out to
// one entry per element, uniqueness enforced per entry. A $in matching two
// elements of the SAME doc must count it once — the elision relies on the
// CoverIter multiKey tagging + DocDedupIter for this.
func TestUniqueInCountMultikeyDedup(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "docs")
	require.NoError(t, err)
	require.NoError(t, coll.CreateIndex(ctx, anystore.IndexInfo{Fields: []string{"aliases"}, Unique: true}))
	require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":1,"aliases":["a","b","c"]}`)))
	require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":2,"aliases":["d"]}`)))
	require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":3,"aliases":["e","f"]}`)))

	// "a" and "b" hit doc 1 through two of its entries; "d" hits doc 2.
	cnt, iterN := countAndIterLen(t, coll, `{"aliases":{"$in":["a","b","d"]}}`)
	assert.Equal(t, 2, cnt, "same-doc multi-element hits must dedup")
	assert.Equal(t, cnt, iterN)
}

// TestPlannerRegression_SameFieldConjunctsSeekMostSelective: a field several
// conjuncts constrain ($all, the $and spelling, {$in,$eq}, a two-sided range)
// seeds its seek with the most selective conjunct, whichever is listed first;
// the rest stays residual, so every spelling returns the same rows.
func TestPlannerRegression_SameFieldConjunctsSeekMostSelective(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "indexed")
	require.NoError(t, err)
	oracle, err := fx.CreateCollection(ctx, "oracle")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"tags"}}))
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"nums"}}))

	// tags: common 5000, a 2500, c 1000, rare 50; nums: two consecutive
	// values per doc, plus one doc whose elements straddle every range below.
	var docs []*anyenc.Value
	for i := range 5000 {
		tags := `"common"`
		if i%2 == 0 {
			tags += `,"a"`
		}
		if i%5 == 0 {
			tags += `,"c"`
		}
		if i%100 == 0 {
			tags += `,"rare"`
		}
		docs = append(docs, anyenc.MustParseJson(fmt.Sprintf(
			`{"id":%d,"tags":[%s],"nums":[%d,%d]}`, i, tags, i, i+1)))
	}
	docs = append(docs, anyenc.MustParseJson(`{"id":"straddle","tags":["common"],"nums":[50000,-5]}`))
	require.NoError(t, coll.Insert(ctx, docs...))
	require.NoError(t, oracle.Insert(ctx, docs...))

	cases := []struct {
		query  string
		index  string
		bound  string
		expect string
	}{
		{`{"tags":{"$all":["rare","common"]}}`, "tags", `'"rare"'`, "rare listed first"},
		{`{"tags":{"$all":["common","rare"]}}`, "tags", `'"rare"'`, "rare listed second"},
		{`{"$and":[{"tags":"common"},{"tags":"rare"}]}`, "tags", `'"rare"'`, "$and spelling"},
		{`{"tags":{"$in":["common","a"],"$eq":"rare"}}`, "tags", `'"rare"'`, "$in then $eq"},
		{`{"tags":{"$all":["nosuch","a"]}}`, "tags", `'"nosuch"'`, "absent value first"},
		{`{"tags":{"$all":["a","nosuch"]}}`, "tags", `'"nosuch"'`, "absent value second"},
		{`{"tags":{"$all":["c","a"]}}`, "tags", `'"c"'`, "rarer value first"},
		{`{"tags":{"$all":["a","c"]}}`, "tags", `'"c"'`, "rarer value second"},
		{`{"nums":{"$gt":-1,"$lt":10}}`, "nums", `'10')`, "upper side narrower"},
		{`{"nums":{"$gt":4990,"$lt":100000}}`, "nums", `('4990'`, "lower side narrower"},
	}
	for _, c := range cases {
		explain, err := coll.Find(c.query).Explain(ctx)
		require.NoError(t, err, c.expect)
		assert.Contains(t, explain.Sql, "IndexScan("+c.index+")", "%s: %s", c.expect, explain.Sql)
		assert.Contains(t, explain.Sql, c.bound, "%s: %s", c.expect, explain.Sql)

		want, err := oracle.Find(c.query).Count(ctx)
		require.NoError(t, err)
		got, err := coll.Find(c.query).Count(ctx)
		require.NoError(t, err)
		assert.Equal(t, want, got, "%s: rows must not depend on the seeding conjunct", c.expect)
	}

	// The straddling document matches each range through a different
	// element; whichever side seeds the seek must still find it.
	for _, q := range []string{`{"nums":{"$gt":-1,"$lt":10}}`, `{"nums":{"$lt":10,"$gt":-1}}`} {
		doc, err := coll.Find(q).Iter(ctx)
		require.NoError(t, err)
		ids := map[string]bool{}
		for doc.Next() {
			d, err := doc.Doc()
			require.NoError(t, err)
			ids[d.Value().GetString("id")] = true
		}
		require.NoError(t, doc.Close())
		assert.True(t, ids["straddle"], "%s: %v", q, ids)
	}

	// The selectivity estimate follows the chosen conjunct too: a LIMIT does
	// not talk the planner into a FullScan priced as if every doc matched.
	explain, err := coll.Find(`{"tags":{"$all":["common","rare"]}}`).Limit(5).Explain(ctx)
	require.NoError(t, err)
	assert.Contains(t, explain.Sql, "IndexScan(tags)", explain.Sql)

	// A sort on the field: the seek-best side may cut on the sort side,
	// which loses the index order for a scan over possibly multikey data,
	// so the other side is a second candidate of the same index. The ordered
	// scan is priced for the stretch it walks before the pick's cut, so it
	// wins only when that stretch is short: with a LIMIT, when the pick's
	// cut sits near the scan's entry side. Over these two-element arrays a
	// descending scan enters through every whole-array entry, which sort
	// above the numbers, so it never wins there. Both candidates return the
	// oracle's rows in order, and Explain lists the index once.
	sorted := func(q anystore.Query) []string {
		it, err := q.Iter(ctx)
		require.NoError(t, err)
		var ids []string
		for it.Next() {
			d, err := it.Doc()
			require.NoError(t, err)
			ids = append(ids, d.Value().GetString("id"))
		}
		require.NoError(t, it.Close())
		return ids
	}
	orderedCases := []struct {
		query, sort string
		expect      string // plan string fragments
		ordered     bool
	}{
		// Descending: the $lt pick cuts above; the $gt side enters at +inf,
		// through the whole-array entries.
		{`{"nums":{"$gt":-1,"$lt":4990}}`, "-nums", "", false},
		{`{"nums":{"$lt":300,"$gt":-1}}`, "-nums", "", false},
		// Ascending: the $gt pick cuts below; the $lt side enters at -inf.
		{`{"nums":{"$gt":10,"$lt":100000}}`, "nums", "'100000')", true},
		{`{"nums":{"$gt":4990,"$lt":100000}}`, "nums", "('4990'", false},
	}
	for _, c := range orderedCases {
		explain, err := coll.Find(c.query).Sort(c.sort).Limit(3).Explain(ctx)
		require.NoError(t, err, c.query)
		assert.Contains(t, explain.Sql, c.expect, "%s: %s", c.query, explain.Sql)
		if c.ordered {
			assert.Contains(t, explain.Sql, "IndexScan(nums)", "%s: %s", c.query, explain.Sql)
			assert.NotContains(t, explain.Sql, "Sort", "%s: %s", c.query, explain.Sql)
			assert.NotContains(t, explain.Sql, "TopK", "%s: %s", c.query, explain.Sql)
			assert.Contains(t, explain.Plan, "[ordered]", "%s: %s", c.query, explain.Plan)
		} else {
			assert.Contains(t, explain.Sql, "TopK(3)", "%s: %s", c.query, explain.Sql)
		}
		assert.Equal(t, sorted(oracle.Find(c.query).Sort(c.sort).Limit(3)), sorted(coll.Find(c.query).Sort(c.sort).Limit(3)), c.query)
		names := map[string]int{}
		for _, ie := range explain.Indexes {
			names[ie.Name]++
		}
		assert.Equal(t, 1, names["nums"], "%s: %v", c.query, explain.Indexes)
	}

	// Without a LIMIT the ordered scan walks everything: the narrower seek
	// plus an in-memory sort wins.
	desc := `{"nums":{"$gt":-1,"$lt":1500}}`
	explain, err = coll.Find(desc).Sort("-nums").Explain(ctx)
	require.NoError(t, err)
	assert.Contains(t, explain.Sql, "'1500')", explain.Sql)
	assert.Contains(t, explain.Sql, "-> Sort", explain.Sql)
	assert.Equal(t, sorted(oracle.Find(desc).Sort("-nums")), sorted(coll.Find(desc).Sort("-nums")))

	// Over scalar entries (the multikey flag set by an array document since
	// deleted) a descending scan enters right at the top: with the pick's
	// cut near it, the ordered scan wins.
	scalar, err := fx.CreateCollection(ctx, "scalar")
	require.NoError(t, err)
	scalarOracle, err := fx.CreateCollection(ctx, "scalar_oracle")
	require.NoError(t, err)
	require.NoError(t, scalar.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"nums"}}))
	docs = docs[:0]
	for i := range 5000 {
		docs = append(docs, anyenc.MustParseJson(fmt.Sprintf(`{"id":%d,"nums":%d}`, i, i)))
	}
	require.NoError(t, scalar.Insert(ctx, docs...))
	require.NoError(t, scalarOracle.Insert(ctx, docs...))
	require.NoError(t, scalar.Insert(ctx, anyenc.MustParseJson(`{"id":"arr","nums":[1,2]}`)))
	require.NoError(t, scalar.DeleteId(ctx, "arr"))
	explain, err = scalar.Find(`{"nums":{"$gt":-1,"$lt":4990}}`).Sort("-nums").Limit(3).Explain(ctx)
	require.NoError(t, err)
	assert.Contains(t, explain.Sql, "IndexScan(nums)(reverse)", explain.Sql)
	assert.Contains(t, explain.Sql, "('-1'", explain.Sql)
	assert.NotContains(t, explain.Sql, "TopK", explain.Sql)
	assert.Contains(t, explain.Plan, "[ordered]", explain.Plan)
	assert.Equal(t, sorted(scalarOracle.Find(`{"nums":{"$gt":-1,"$lt":4990}}`).Sort("-nums").Limit(3)),
		sorted(scalar.Find(`{"nums":{"$gt":-1,"$lt":4990}}`).Sort("-nums").Limit(3)))
	explain, err = scalar.Find(`{"nums":{"$gt":-1,"$lt":300}}`).Sort("-nums").Limit(3).Explain(ctx)
	require.NoError(t, err)
	assert.Contains(t, explain.Sql, "TopK(3)", "the cut sits far from the top: %s", explain.Sql)
}

// TestPlannerRegression_OrderedLeadInMultiPointPick: the ordered candidate's
// walk is charged up to the point of a multi-point pick at which the points'
// counts add up to the LIMIT — the gaps between points are crossed too.
func TestPlannerRegression_OrderedLeadInMultiPointPick(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "indexed")
	require.NoError(t, err)
	oracle, err := fx.CreateCollection(ctx, "oracle")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"v"}}))
	var docs []*anyenc.Value
	for i := range 20000 {
		v := i
		if i >= 15000 {
			v = 19000
		}
		docs = append(docs, anyenc.MustParseJson(fmt.Sprintf(`{"id":%d,"v":%d}`, i, v)))
	}
	require.NoError(t, coll.Insert(ctx, docs...))
	require.NoError(t, oracle.Insert(ctx, docs...))
	require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":"arr","v":[1,2]}`)))
	require.NoError(t, coll.DeleteId(ctx, "arr"))
	const q = `{"v":{"$in":[5,19000],"$lt":1000000000}}`
	for _, limit := range []uint{3, 10, 100} {
		explain, err := coll.Find(q).Sort("v").Limit(limit).Explain(ctx)
		require.NoError(t, err)
		assert.Contains(t, explain.Sql, "TopK(", "limit %d: the walk from 5 to 19000 crosses 15000 entries: %s", limit, explain.Sql)
		assert.Equal(t, collectSortedIDs(t, oracle.Find(q).Sort("v").Limit(limit)), collectSortedIDs(t, coll.Find(q).Sort("v").Limit(limit)))
	}
}

// TestPlannerRegression_SparseIndexNeverRatesOverAPlainOne: a sparse index
// holds no entry for a document missing the field, so it under-counts null
// and absence; a plain index leading with the field rates the conjuncts
// before it, whatever its arity.
func TestPlannerRegression_SparseIndexNeverRatesOverAPlainOne(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "indexed")
	require.NoError(t, err)
	oracle, err := fx.CreateCollection(ctx, "oracle")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Name: "a_sparse", Fields: []string{"a"}, Sparse: true}))
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Name: "a_b", Fields: []string{"a", "b"}}))
	var docs []*anyenc.Value
	for i := range 20000 {
		if i < 2000 {
			docs = append(docs, anyenc.MustParseJson(fmt.Sprintf(`{"id":%d,"a":%d,"b":%d}`, i, i, i%7)))
		} else {
			docs = append(docs, anyenc.MustParseJson(fmt.Sprintf(`{"id":%d,"b":%d}`, i, i%7)))
		}
	}
	require.NoError(t, coll.Insert(ctx, docs...))
	require.NoError(t, oracle.Insert(ctx, docs...))
	for _, q := range []string{
		`{"a":{"$gte":1900,"$in":[null,50]}}`,
		`{"a":{"$in":[null,50],"$gte":1900}}`,
	} {
		explain, err := coll.Find(q).Explain(ctx)
		require.NoError(t, err)
		assert.Contains(t, explain.Sql, "IndexScan(a_b)", "%s: %s", q, explain.Sql)
		assert.Contains(t, explain.Sql, "'1900'", "%s: the $gte side, rated by the plain index: %s", q, explain.Sql)
		want, err := oracle.Find(q).Count(ctx)
		require.NoError(t, err)
		got, err := coll.Find(q).Count(ctx)
		require.NoError(t, err)
		assert.Equal(t, want, got, q)
	}
}

// collectSortedIDs drains a query and returns its ids in iteration order.
func collectSortedIDs(t *testing.T, q anystore.Query) []string {
	t.Helper()
	it, err := q.Iter(ctx)
	require.NoError(t, err)
	var ids []string
	for it.Next() {
		d, err := it.Doc()
		require.NoError(t, err)
		ids = append(ids, d.Value().GetString("id"))
	}
	require.NoError(t, it.Close())
	return ids
}

// TestPlannerRegression_SameFieldConjunctsReverseIndex: the conjunct pick,
// the ordered candidate and its lead-in pricing hold on a reverse-declared
// index, whose keys are stored inverted and whose scan direction flips.
func TestPlannerRegression_SameFieldConjunctsReverseIndex(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "indexed")
	require.NoError(t, err)
	oracle, err := fx.CreateCollection(ctx, "oracle")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Name: "nums_desc", Fields: []string{"-nums"}}))
	var docs []*anyenc.Value
	for i := range 5000 {
		docs = append(docs, anyenc.MustParseJson(fmt.Sprintf(`{"id":%d,"nums":[%d,%d]}`, i, i, i+1)))
	}
	require.NoError(t, coll.Insert(ctx, docs...))
	require.NoError(t, oracle.Insert(ctx, docs...))

	// Stored keys are inverted, so the plan string shows no readable values;
	// the plan shape and the rows are what is pinned. A descending sort is a
	// forward scan here and still enters through the whole-array entries.
	for _, c := range []struct {
		query, sort string
		ordered     bool
	}{
		{`{"nums":{"$gt":-1,"$lt":10}}`, "", false},
		{`{"nums":{"$gt":4990,"$lt":100000}}`, "", false},
		{`{"nums":{"$gt":-1,"$lt":4990}}`, "-nums", false},
		{`{"nums":{"$lt":300,"$gt":-1}}`, "-nums", false},
		{`{"nums":{"$gt":10,"$lt":100000}}`, "nums", true},
		{`{"nums":{"$gt":4990,"$lt":100000}}`, "nums", false},
	} {
		q := coll.Find(c.query)
		oq := oracle.Find(c.query)
		if c.sort != "" {
			q = q.Sort(c.sort).Limit(3)
			oq = oq.Sort(c.sort).Limit(3)
		}
		explain, err := q.Explain(ctx)
		require.NoError(t, err, c.query)
		if c.sort == "" || c.ordered {
			assert.Contains(t, explain.Sql, "IndexScan(nums_desc)", "%s: %s", c.query, explain.Sql)
		}
		if c.sort != "" {
			if c.ordered {
				assert.NotContains(t, explain.Sql, "Sort", "%s: %s", c.query, explain.Sql)
				assert.NotContains(t, explain.Sql, "TopK", "%s: %s", c.query, explain.Sql)
				assert.Contains(t, explain.Plan, "[ordered]", "%s: %s", c.query, explain.Plan)
			} else {
				assert.Contains(t, explain.Sql, "TopK(3)", "%s: %s", c.query, explain.Sql)
			}
		}
		assert.Equal(t, collectSortedIDs(t, oq), collectSortedIDs(t, q), c.query)
	}
}

// TestPlannerRegression_SameFieldConjunctsUnratedField: a field only a
// compound index leads INTO is not rated; its first conjunct seeds the seek
// in every spelling, and rows do not depend on it.
func TestPlannerRegression_SameFieldConjunctsUnratedField(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "indexed")
	require.NoError(t, err)
	oracle, err := fx.CreateCollection(ctx, "oracle")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Name: "x_tags", Fields: []string{"x", "tags"}}))
	var docs []*anyenc.Value
	for i := range 2000 {
		tags := `"common"`
		if i%50 == 0 {
			tags += `,"rare"`
		}
		docs = append(docs, anyenc.MustParseJson(fmt.Sprintf(`{"id":%d,"x":%d,"tags":[%s]}`, i, i%4, tags)))
	}
	require.NoError(t, coll.Insert(ctx, docs...))
	require.NoError(t, oracle.Insert(ctx, docs...))
	for _, c := range []struct{ query, seeds string }{
		{`{"x":0,"tags":{"$all":["rare","common"]}}`, `/"rare"'`},
		{`{"x":0,"tags":{"$all":["common","rare"]}}`, `/"common"'`},
	} {
		explain, err := coll.Find(c.query).IndexHint(anystore.IndexHint{IndexName: "x_tags", Boost: 1_000_000}).Explain(ctx)
		require.NoError(t, err)
		assert.Contains(t, explain.Sql, "IndexScan(x_tags)", explain.Sql)
		assert.Contains(t, explain.Sql, c.seeds, "%s: %s", c.query, explain.Sql)
		want, err := oracle.Find(c.query).Count(ctx)
		require.NoError(t, err)
		got, err := coll.Find(c.query).Count(ctx)
		require.NoError(t, err)
		assert.Equal(t, want, got, c.query)
	}
}

// TestPlannerRegression_ConjunctRatingIndexIsOrderIndependent: two indexes
// lead with the field; a live collection lists them in creation order, a
// reopened one in name order. The rating index — and so the plan — must not
// depend on that: a non-sparse index rates before a sparse one, which holds
// no entry for documents missing the field.
func TestPlannerRegression_ConjunctRatingIndexIsOrderIndependent(t *testing.T) {
	skipIfInMemory(t, "the collection is reopened from disk")
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "reopen")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Name: "a_sparse", Fields: []string{"a"}, Sparse: true}))
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Name: "a_plain", Fields: []string{"a"}}))
	var docs []*anyenc.Value
	for i := range 2000 {
		docs = append(docs, anyenc.MustParseJson(fmt.Sprintf(`{"id":%d}`, i)))
	}
	for i := range 200 {
		docs = append(docs, anyenc.MustParseJson(fmt.Sprintf(`{"id":"a%d","a":%d}`, i, i)))
	}
	require.NoError(t, coll.Insert(ctx, docs...))
	require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":"arr","a":[1,2]}`)))
	require.NoError(t, coll.DeleteId(ctx, "arr"))

	const q = `{"a":{"$in":[null,50],"$gte":40}}`
	live, err := coll.Find(q).Explain(ctx)
	require.NoError(t, err)
	liveCount, err := coll.Find(q).Count(ctx)
	require.NoError(t, err)
	require.NoError(t, fx.Close())

	fx2 := newFixturePath(t, fx.tmpDir)
	coll2, err := fx2.OpenCollection(ctx, "reopen")
	require.NoError(t, err)
	reopened, err := coll2.Find(q).Explain(ctx)
	require.NoError(t, err)
	assert.Equal(t, live.Sql, reopened.Sql)
	assert.Contains(t, reopened.Sql, "IndexScan(a_plain)", reopened.Sql)
	reopenedCount, err := coll2.Find(q).Count(ctx)
	require.NoError(t, err)
	assert.Equal(t, liveCount, reopenedCount)
	assert.Equal(t, 1, reopenedCount, "$in admits null and 50, $gte 40 keeps only 50")
}

// TestPlannerRegression_CountVerifyChainMultiPredicateField: Count may verify
// an uncovered field through its own index only when ONE predicate
// constrains it. A field's bounds are one of its conjuncts — the planner's
// pick — so verifying that point alone would drop the others from the count.
func TestPlannerRegression_CountVerifyChainMultiPredicateField(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "indexed")
	require.NoError(t, err)
	oracle, err := fx.CreateCollection(ctx, "oracle")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Name: "x", Fields: []string{"x"}}))
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Name: "tags", Fields: []string{"tags"}}))
	cycle := []string{`["a","c"]`, `["b"]`, `["a","b"]`, `["c"]`}
	var docs []*anyenc.Value
	for i := range 2000 {
		docs = append(docs, anyenc.MustParseJson(fmt.Sprintf(`{"id":%d,"x":%d,"tags":%s}`, i, i%100, cycle[i%4])))
	}
	require.NoError(t, coll.Insert(ctx, docs...))
	require.NoError(t, oracle.Insert(ctx, docs...))
	hint := anystore.IndexHint{IndexName: "x", Boost: 1_000_000}
	for _, q := range []string{
		`{"x":1,"tags":{"$in":["a","c"],"$eq":"b"}}`,
		`{"x":1,"$and":[{"tags":{"$in":["a","c"]}},{"tags":"b"}]}`,
		`{"x":3,"tags":{"$all":["a","b"]}}`,
		`{"x":3,"tags":{"$all":["b","a"]}}`,
		`{"x":2,"tags":{"$in":["a","b"],"$ne":"c"}}`,
	} {
		want, err := oracle.Find(q).Count(ctx)
		require.NoError(t, err)
		got, err := coll.Find(q).Count(ctx)
		require.NoError(t, err)
		assert.Equal(t, want, got, q)
		got, err = coll.Find(q).IndexHint(hint).Count(ctx)
		require.NoError(t, err)
		assert.Equal(t, want, got, "%s (hinted)", q)
	}
}

// TestPlannerRegression_ArrayBracketNeverProvidesOrder: a bound reaching
// into the array type bracket selects whole-array entries, where a document
// surfaces regardless of its extreme element; such a bound never lets the
// index provide the sort, whichever conjunct it rides in on.
func TestPlannerRegression_ArrayBracketNeverProvidesOrder(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "indexed")
	require.NoError(t, err)
	oracle, err := fx.CreateCollection(ctx, "oracle")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Name: "ix", Fields: []string{"tags"}}))
	docs := []*anyenc.Value{
		anyenc.MustParseJson(`{"id":"a","tags":[1,9]}`),
		anyenc.MustParseJson(`{"id":"b","tags":[2,"y"]}`),
		anyenc.MustParseJson(`{"id":"c","tags":[3]}`),
		anyenc.MustParseJson(`{"id":"o1","tags":[{"k":5},{"k":0}]}`),
		anyenc.MustParseJson(`{"id":"o2","tags":[{"k":1}]}`),
	}
	for i := range 600 {
		docs = append(docs, anyenc.MustParseJson(fmt.Sprintf(`{"id":"f%d","tags":[%d,%d]}`, i, 100+2*i, 101+2*i)))
	}
	require.NoError(t, coll.Insert(ctx, docs...))
	require.NoError(t, oracle.Insert(ctx, docs...))
	for _, c := range []struct {
		query, sort string
		limit       int
	}{
		{`{"tags":{"$lte":30,"$type":"array"}}`, "-tags", 1},
		{`{"tags":{"$type":"array","$lte":30}}`, "-tags", 1},
		{`{"tags":{"$ne":"zz","$type":"array"}}`, "tags", 0},
		{`{"tags":{"$type":"array"}}`, "-tags", 2},
		{`{"tags":{"$type":"array"}}`, "tags", 3},
	} {
		q := coll.Find(c.query).Sort(c.sort)
		oq := oracle.Find(c.query).Sort(c.sort)
		if c.limit > 0 {
			q, oq = q.Limit(uint(c.limit)), oq.Limit(uint(c.limit))
		}
		explain, err := q.Explain(ctx)
		require.NoError(t, err)
		assert.Equal(t, collectSortedIDs(t, oq), collectSortedIDs(t, q), "%s %s: %s", c.query, c.sort, explain.Sql)
	}
}

// TestPlannerRegression_EqualitySelectivityStoredSpace: the selectivity of an
// equality is read from the sketch in the index's stored key space — a
// reverse-declared index stores its keys inverted — and a multi-point $in
// matches the sum of its points, so the FullScan yield and the LIMIT pricing
// see the same count the seek estimate does.
func TestPlannerRegression_EqualitySelectivityStoredSpace(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "sel")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Name: "a_fwd", Fields: []string{"a"}}))
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Name: "b_rev", Fields: []string{"-b"}}))
	var docs []*anyenc.Value
	for i := range 5000 {
		v := "cold" + fmt.Sprint(i)
		if i%10 == 0 {
			v = "hot"
		}
		docs = append(docs, anyenc.MustParseJson(fmt.Sprintf(`{"id":%d,"a":%q,"b":%q,"t":%d}`, i, v, v, i%50)))
	}
	require.NoError(t, coll.Insert(ctx, docs...))

	selectivity := func(q string) string {
		explain, err := coll.Find(q).Explain(ctx)
		require.NoError(t, err)
		for _, line := range strings.Split(explain.Plan, "\n") {
			if strings.Contains(line, "Selectivity:") {
				return strings.TrimSpace(line)
			}
		}
		t.Fatalf("no selectivity line: %s", explain.Plan)
		return ""
	}
	// Sketch buckets collide differently in the two key spaces, so the counts
	// agree to within the hash noise, not exactly.
	assert.Contains(t, selectivity(`{"a":"hot"}`), "Selectivity: 0.10 (")
	assert.Contains(t, selectivity(`{"b":"hot"}`), "Selectivity: 0.10 (", "a reverse index rates the value in its stored space")
	assert.Contains(t, selectivity(`{"a":{"$in":["hot","cold1","cold2"]}}`), "Selectivity: 0.10 (", "hot plus two single docs, not the first point alone")
	assert.Contains(t, selectivity(`{"b":{"$in":["hot","cold1","cold2"]}}`), "Selectivity: 0.10 (")
	assert.Contains(t, selectivity(`{"a":{"$in":["cold1","cold2","hot"]}}`), "Selectivity: 0.10 (", "whichever point sorts first")

	// With the count right, a LIMIT'd unsorted seek is priced for the rows
	// the LimitIter lets it fetch, as the full scan is for the rows it reads.
	for _, q := range []string{`{"b":"hot"}`, `{"a":{"$in":["cold1","hot"]}}`, `{"b":{"$in":["cold1","hot"]}}`} {
		explain, err := coll.Find(q).Limit(5).Explain(ctx)
		require.NoError(t, err)
		assert.Contains(t, explain.Sql, "IndexScan(", "%s: %s", q, explain.Sql)
		assert.Contains(t, explain.Sql, "-> Limit(5)", "%s: %s", q, explain.Sql)
	}
}

func TestPlanner_CompoundOpenEnd_NoNulLeakOrDroppedEdge(t *testing.T) {
	collect := func(t *testing.T, q anystore.Query) []string {
		t.Helper()
		it, err := q.Iter(ctx)
		require.NoError(t, err)
		defer func() { _ = it.Close() }()
		var ids []string
		for it.Next() {
			d, err := it.Doc()
			require.NoError(t, err)
			ids = append(ids, d.Value().GetString("id"))
		}
		require.NoError(t, it.Err())
		return ids
	}

	// 1. 3-field scalar-proven indexes across all 4 (a, b) direction pairs:
	//    indexScanCoversFilter elides FilterIter when c==1 is covered by
	//    IndexFilterIter. None of "x\x00" (which would slip under a +0x01
	//    reverse-End pad), "x\x00\x00", "x\x00\xff" (on the old double-0xFF
	//    boundary), or "x\x00foo" may leak into forward or reverse scans, nor
	//    may MergeOverlappingBounds bridge the b==5 gap across $in:["x","x\x00"].
	for _, fields := range [][]string{
		{"a", "b", "c"},
		{"a", "-b", "c"},
		{"-a", "b", "c"},
		{"-a", "-b", "c"},
	} {
		t.Run("nul_leak/"+fmt.Sprint(fields), func(t *testing.T) {
			fx := newFixture(t)
			coll, err := fx.CreateCollection(ctx, "docs")
			require.NoError(t, err)
			oracle, err := fx.CreateCollection(ctx, "oracle")
			require.NoError(t, err)

			var ar anyenc.Arena
			insertBoth := func(id, av string, bv, cv int) {
				o := ar.NewObject()
				o.Set("id", ar.NewString(id))
				o.Set("a", ar.NewString(av))
				o.Set("b", ar.NewNumberInt(bv))
				o.Set("c", ar.NewNumberInt(cv))
				require.NoError(t, coll.Insert(ctx, o))
				require.NoError(t, oracle.Insert(ctx, o))
			}

			for i := 0; i < 40; i++ {
				insertBoth(fmt.Sprintf("filler_%02d", i), "other", i, 2)
			}
			insertBoth("m1", "x", 1, 1)
			insertBoth("m2", "x", 10, 1)
			insertBoth("m3", "x", 20, 1)
			insertBoth("wrong_c", "x", 10, 2)
			insertBoth("non_match_b5", "x", 5, 1)
			insertBoth("leak_nul_empty", "x\x00", 5, 1)
			insertBoth("leak_nul_two", "x\x00\x00", 5, 1)
			insertBoth("leak_nul_ff", "x\x00\xff", 5, 1)
			insertBoth("leak_nul_foo", "x\x00foo", 5, 1)
			insertBoth("match_nul_b9", "x\x00", 9, 1)

			require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{
				Name:   "idx_abc",
				Fields: fields,
			}))

			inCond := func() *anyenc.Value {
				// {"a":{"$in":["x","x\x00"]},"b":{"$ne":5},"c":1}
				root := ar.NewObject()
				inObj := ar.NewObject()
				arr := ar.NewArray()
				arr.SetArrayItem(0, ar.NewString("x"))
				arr.SetArrayItem(1, ar.NewString("x\x00"))
				inObj.Set("$in", arr)
				root.Set("a", inObj)
				neObj := ar.NewObject()
				neObj.Set("$ne", ar.NewNumberInt(5))
				root.Set("b", neObj)
				root.Set("c", ar.NewNumberInt(1))
				return root
			}()

			for _, tc := range []struct {
				cond        any
				elidesResid bool
			}{
				{`{"a":"x","b":{"$ne":5},"c":1}`, true},
				{inCond, false},
			} {
				for _, srt := range []string{"b", "-b"} {
					explain, err := coll.Find(tc.cond).Sort(srt).Explain(ctx)
					require.NoError(t, err)
					assert.Contains(t, explain.Sql, "IndexScan(idx_abc)", explain.Sql)
					if tc.elidesResid {
						assert.Contains(t, explain.Sql, "IndexFilter(field=2)", explain.Sql)
						assert.NotContains(t, explain.Sql, "-> Filter", explain.Sql)
					}

					want := collect(t, oracle.Find(tc.cond).Sort(srt))
					got := collect(t, coll.Find(tc.cond).Sort(srt))
					assert.Equal(t, want, got, "sort=%s plan=%s", srt, explain.Sql)

					wantLim := collect(t, oracle.Find(tc.cond).Sort(srt).Limit(1))
					gotLim := collect(t, coll.Find(tc.cond).Sort(srt).Limit(1))
					assert.Equal(t, wantLim, gotLim, "limit=1 sort=%s", srt)
				}

				wantCnt, err := oracle.Find(tc.cond).Count(ctx)
				require.NoError(t, err)
				gotCnt, err := coll.Find(tc.cond).Count(ctx)
				require.NoError(t, err)
				assert.Equal(t, wantCnt, gotCnt)
			}
		})
	}

	// 2. Group-wise sort ([group]) over a 2-field scalar index (a, ±b):
	//    locateGroupEnd and GroupStop read the open-End ceiling directly.
	for _, fields := range [][]string{{"a", "b"}, {"a", "-b"}} {
		t.Run("group_scan/"+fmt.Sprint(fields), func(t *testing.T) {
			fx := newFixture(t)
			coll, err := fx.CreateCollection(ctx, "docs")
			require.NoError(t, err)
			oracle, err := fx.CreateCollection(ctx, "oracle")
			require.NoError(t, err)

			var ar anyenc.Arena
			insertBoth := func(id, av string, bv, cv int) {
				o := ar.NewObject()
				o.Set("id", ar.NewString(id))
				o.Set("a", ar.NewString(av))
				o.Set("b", ar.NewNumberInt(bv))
				o.Set("c", ar.NewNumberInt(cv))
				require.NoError(t, coll.Insert(ctx, o))
				require.NoError(t, oracle.Insert(ctx, o))
			}

			for i := 0; i < 120; i++ {
				insertBoth(fmt.Sprintf("filler_%03d", i), "other", i, i)
			}
			for i := 0; i < 40; i++ {
				insertBoth(fmt.Sprintf("xm_%03d", i), "x", 10+i/2, 100-i)
				insertBoth(fmt.Sprintf("xnul_%03d", i), "x\x00", 5, i)
			}

			require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{
				Name:   "idx_ab",
				Fields: fields,
			}))

			cond := `{"a":"x","b":{"$ne":5}}`
			for _, dir := range []string{"b", "-b"} {
				explain, err := coll.Find(cond).Sort(dir, "c").Limit(2).Explain(ctx)
				require.NoError(t, err)
				assert.Contains(t, explain.Sql, "TopK(2,group)", explain.Sql)

				want := collect(t, oracle.Find(cond).Sort(dir, "c").Limit(2))
				got := collect(t, coll.Find(cond).Sort(dir, "c").Limit(2))
				assert.Equal(t, want, got, "dir=%s plan=%s", dir, explain.Sql)
			}
		})
	}

	// 3. Compound descending tail with a 1-byte bare-tag $ne ($ne: false,
	//    $ne: true, $ne: null): preserving StartIsTypeEdge when cur.End is
	//    empty prevents padReverseBounds from appending +0x01 and dropping keys
	//    whose first inverted payload byte is 0x00 (strings starting with 0xFF).
	t.Run("preserve_start_type_edge_desc_tail", func(t *testing.T) {
		fx := newFixture(t)
		coll, err := fx.CreateCollection(ctx, "docs")
		require.NoError(t, err)
		oracle, err := fx.CreateCollection(ctx, "oracle")
		require.NoError(t, err)

		var ar anyenc.Arena
		put := func(doc *anyenc.Value) {
			require.NoError(t, coll.Insert(ctx, doc))
			require.NoError(t, oracle.Insert(ctx, doc))
		}
		for i := 0; i < 40; i++ {
			o := ar.NewObject()
			o.Set("id", ar.NewString(fmt.Sprintf("f_%02d", i)))
			o.Set("a", ar.NewString("other"))
			o.Set("b", ar.NewNumberInt(i))
			o.Set("c", ar.NewNumberInt(2))
			put(o)
		}
		addCase := func(id, av string, bv *anyenc.Value) {
			o := ar.NewObject()
			o.Set("id", ar.NewString(id))
			o.Set("a", ar.NewString(av))
			o.Set("b", bv)
			o.Set("c", ar.NewNumberInt(1))
			put(o)
		}
		addCase("str_ff", "x", ar.NewString("\xff"))
		addCase("str_ff_tail", "x", ar.NewString("\xffabc"))
		addCase("str_a", "x", ar.NewString("a"))
		addCase("max_float", "x", ar.NewNumberFloat64(math.MaxFloat64))
		addCase("bool_false", "x", ar.NewFalse())
		addCase("bool_true", "x", ar.NewTrue())
		addCase("nul_leak", "x\x00", ar.NewFalse())
		wrongC := ar.NewObject()
		wrongC.Set("id", ar.NewString("wrong_c"))
		wrongC.Set("a", ar.NewString("x"))
		wrongC.Set("b", ar.NewString("a"))
		wrongC.Set("c", ar.NewNumberInt(2))
		put(wrongC)

		require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{
			Name:   "idx_a_negb_c",
			Fields: []string{"a", "-b", "c"},
		}))

		for _, cond := range []string{
			`{"a":"x","b":{"$ne":false},"c":1}`,
			`{"a":"x","b":{"$ne":true},"c":1}`,
			`{"a":"x","b":{"$ne":null},"c":1}`,
		} {
			for _, srt := range []string{"-b", "b"} {
				explain, err := coll.Find(cond).Sort(srt).Explain(ctx)
				require.NoError(t, err)
				assert.Contains(t, explain.Sql, "IndexScan(idx_a_negb_c)", explain.Sql)
				assert.Contains(t, explain.Sql, "IndexFilter(field=2)", explain.Sql)
				assert.NotContains(t, explain.Sql, "-> Filter", explain.Sql)

				want := collect(t, oracle.Find(cond).Sort(srt))
				got := collect(t, coll.Find(cond).Sort(srt))
				assert.Equal(t, want, got, "cond=%s sort=%s plan=%s", cond, srt, explain.Sql)
			}
			wantCnt, err := oracle.Find(cond).Count(ctx)
			require.NoError(t, err)
			gotCnt, err := coll.Find(cond).Count(ctx)
			require.NoError(t, err)
			assert.Equal(t, wantCnt, gotCnt, cond)
		}
	})
}

// estimateFill inserts n documents, doc(i) each.
func estimateFill(t *testing.T, coll anystore.Collection, n int, doc func(i int) string) {
	t.Helper()
	for start := 0; start < n; start += 1000 {
		var vals []*anyenc.Value
		for i := start; i < min(start+1000, n); i++ {
			vals = append(vals, anyenc.MustParseJson(doc(i)))
		}
		require.NoError(t, coll.Insert(ctx, vals...))
	}
}

// planReads returns what a query's iterator chain reads from, without the
// bounds, and the index entries and the documents by key the run reads.
func planReads(t *testing.T, q func() anystore.Query) (source string, reads uint64, rows int) {
	t.Helper()
	ex, err := q().Explain(ctx)
	require.NoError(t, err)
	source, _, _ = strings.Cut(iteratorLine(t, ex), " -> ")
	source, _, _ = strings.Cut(source, "[")
	pipeperf.Reset()
	rows = len(collectIdsString(t, q()))
	p := qplannerSnapshot().Planner
	return source, p.IndexYields + p.FetchYields, rows
}

// A limited query stops at its last row. Its reader asks once more to learn
// that the rows ended, and that must not look for another match: here it is
// the rest of the index away.
func TestPlanner_LimitReadsNoFurtherRow(t *testing.T) {
	const n = 5000
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "limit")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"m"}}))
	estimateFill(t, coll, n, func(i int) string {
		return fmt.Sprintf(`{"id":"d%05d","m":%d,"rare":%v}`, i, i, i == 9 || i == 19)
	})
	qplannerEnableCounters(t)
	for _, tc := range []struct{ offset, limit, reads uint }{
		{0, 1, 10},
		{0, 2, 20},
		{1, 1, 20},
		{0, 3, n}, // there is no third match: only the end of the index says so
	} {
		source, reads, rows := planReads(t, func() anystore.Query {
			return coll.Find(`{"rare":true}`).Sort("m").Offset(tc.offset).Limit(tc.limit).IndexHint(anystore.IndexHint{IndexName: "m", Boost: 1e9})
		})
		require.Equal(t, "IndexScan(m)", source)
		assert.EqualValues(t, min(tc.limit, 2-tc.offset), rows)
		assert.EqualValues(t, 2*tc.reads, reads, "index entries and documents, offset %d limit %d", tc.offset, tc.limit)
	}
}

// A list of values is rated by all of them: beside a rare first value the
// heavy second one is most of the collection, and the other index reads
// twenty documents where the list's reads 18,000.
func TestPlanner_ListRatedByAllPoints(t *testing.T) {
	const n = 20000
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "points")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx,
		anystore.IndexInfo{Fields: []string{"a"}},
		anystore.IndexInfo{Fields: []string{"b"}},
		anystore.IndexInfo{Kind: anystore.IndexKindFulltext, Fields: []string{"body"}}))
	estimateFill(t, coll, n, func(i int) string {
		a := 2
		if i%4000 == 0 {
			a = 1
		} else if i%10 == 0 {
			a = 3
		}
		return fmt.Sprintf(`{"id":"d%05d","a":%d,"b":%d,"body":"alpha"}`, i, a, i%1000)
	})
	qplannerEnableCounters(t)
	for name, q := range map[string]func() anystore.Query{
		"sort":        func() anystore.Query { return coll.Find(`{"a":{"$in":[1,2]},"b":7}`).Sort("a") },
		"sort, limit": func() anystore.Query { return coll.Find(`{"a":{"$in":[1,2]},"b":7}`).Sort("a").Limit(50) },
		"$or":         func() anystore.Query { return coll.Find(`{"$or":[{"a":1},{"a":2}],"b":7}`).Sort("a").Limit(50) },
		"$text": func() anystore.Query {
			return coll.Find(`{"$text":{"$search":"alpha"},"a":{"$in":[1,2]},"b":7}`).Sort("a").Limit(50)
		},
	} {
		source, reads, rows := planReads(t, q)
		assert.Equal(t, "IndexScan(b)", source, name)
		assert.Equal(t, 20, rows, name)
		assert.LessOrEqual(t, reads, uint64(40), name)
	}

	// The count of a value is its bucket's in the sketch, a thousandth of the
	// index for a value of one document. That is counted once: eight values of
	// one document each are fewer than the 160 documents of the other index.
	short, err := fx.CreateCollection(ctx, "short")
	require.NoError(t, err)
	require.NoError(t, short.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"a"}}, anystore.IndexInfo{Fields: []string{"b"}}))
	estimateFill(t, short, n, func(i int) string {
		return fmt.Sprintf(`{"id":"d%05d","a":%d,"b":%t}`, i, i, i == 7 || i >= 100 && i < 259)
	})
	for _, sort := range []string{"a", "-a", "b"} {
		source, reads, rows := planReads(t, func() anystore.Query {
			return short.Find(`{"a":{"$in":[0,1,2,3,4,5,6,7]},"b":true}`).Sort(sort)
		})
		assert.True(t, strings.HasPrefix(source, "IndexScan(a)"), "sort %q: %s", sort, source)
		assert.Equal(t, 1, rows, "sort %q", sort)
		assert.LessOrEqual(t, reads, uint64(20), "sort %q", sort)
	}

	// A list of 900 ids is not taken for most of the collection either.
	ids, err := fx.CreateCollection(ctx, "ids")
	require.NoError(t, err)
	require.NoError(t, ids.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"a"}}))
	estimateFill(t, ids, n, func(i int) string { return fmt.Sprintf(`{"id":"d%05d","a":%d}`, i, i*7919%n) })
	var in []string
	for i := range 900 {
		in = append(in, fmt.Sprint(i*20))
	}
	for _, sort := range []string{"a", "-a", ""} {
		source, reads, rows := planReads(t, func() anystore.Query {
			q := ids.Find(`{"a":{"$in":[` + strings.Join(in, ",") + `]}}`)
			if sort != "" {
				q = q.Sort(sort)
			}
			return q
		})
		assert.True(t, strings.HasPrefix(source, "IndexScan(a)"), "sort %q: %s", sort, source)
		assert.Equal(t, 900, rows, "sort %q", sort)
		assert.LessOrEqual(t, reads, uint64(1800), "sort %q", sort)
	}
}

// A range that ends at a value held by nearly all of the documents takes
// them in or leaves them out as its operator says, on an index of either
// direction and on a compound one.
func TestPlanner_RangeEndsAtHeavyValue(t *testing.T) {
	const n = 10000
	fx := newFixture(t)
	for _, field := range []string{"e", "-e", "e,x", "-e,x", "g,e"} {
		coll, err := fx.CreateCollection(ctx, "ends "+field)
		require.NoError(t, err)
		require.NoError(t, coll.EnsureIndex(ctx,
			anystore.IndexInfo{Name: "ends", Fields: strings.Split(field, ",")},
			anystore.IndexInfo{Name: "b", Fields: []string{"b"}}))
		estimateFill(t, coll, n, func(i int) string { // zero in 99 of 100, 50 above it and 50 below
			e := 0
			if i%100 == 0 {
				e = 1 + i
				if i%200 == 0 {
					e = -e
				}
			}
			return fmt.Sprintf(`{"id":"d%05d","e":%d,"b":%d,"g":1,"x":%d}`, i, e, i%1000, i%3)
		})
		qplannerEnableCounters(t)
		for _, tc := range []struct {
			filter, source string
			rows           int
			reads          uint64
		}{
			{`{"g":1,"e":{"$gt":0}}`, "IndexScan(ends)", 50, 100},
			{`{"g":1,"e":{"$lt":0}}`, "IndexScan(ends)", 50, 100},
			{`{"g":1,"e":{"$ne":0}}`, "IndexScan(ends)", 100, 200},
			{`{"g":1,"e":{"$lte":0}}`, "FullScan(filtered)", 9950, 0},
			{`{"g":1,"e":{"$gte":0}}`, "FullScan(filtered)", 9950, 0},
			{`{"g":1,"e":{"$lte":0},"b":7}`, "IndexScan(b)", 10, 20},
			{`{"g":1,"e":{"$gte":0},"b":7}`, "IndexScan(b)", 10, 20},
			{`{"g":1,"$or":[{"e":0},{"e":{"$gt":9900}}],"b":7}`, "IndexScan(b)", 10, 20},
		} {
			name := field + " " + tc.filter
			source, reads, rows := planReads(t, func() anystore.Query { return coll.Find(tc.filter) })
			assert.Equal(t, tc.source, source, name)
			assert.Equal(t, tc.rows, rows, name)
			assert.LessOrEqual(t, reads, tc.reads, name)
		}
	}
}

// The matches of a filter need not be spread over the keys. In a queue they lie
// behind the finished documents, all of which a walk by primary key passes
// first; the index holds the matches in key order and reads the limit alone.
func TestPlanner_LimitedKeyWalkOfQueue(t *testing.T) {
	const n, limit = 4000, 64
	fx := newFixture(t)
	qplannerEnableCounters(t)
	for _, finished := range []int{1000, 1900, 3000} {
		coll, err := fx.CreateCollection(ctx, fmt.Sprintf("queue%d", finished))
		require.NoError(t, err)
		require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"pending"}, Sparse: true}))
		estimateFill(t, coll, n, func(i int) string {
			if i < finished {
				return fmt.Sprintf(`{"id":"d%05d"}`, i)
			}
			return fmt.Sprintf(`{"id":"d%05d","pending":1}`, i)
		})
		source, reads, rows := planReads(t, func() anystore.Query { return coll.Find(`{"pending":1}`).Sort("id").Limit(limit) })
		assert.Equal(t, "IndexScan(pending)", source, finished)
		assert.Equal(t, limit, rows, finished)
		assert.LessOrEqual(t, reads, uint64(2*limit+10), finished)
	}
}

// Conditions on the primary key beside an index of another field. The
// documents of a range are read in sequence and cost less than the fetches of
// the index, ids are looked up one by one and cost as much, and a pattern the
// bounds do not hold takes its share of the documents in them.
func TestPlanner_PrimaryKeyBesideIndex(t *testing.T) {
	const n = 4000
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "keys")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"v"}}, anystore.IndexInfo{Fields: []string{"x"}}))
	estimateFill(t, coll, n, func(i int) string {
		return fmt.Sprintf(`{"id":"d%05d","v":%d,"x":%t}`, i, i*1777%n, i%2 == 0)
	})
	var ids []string
	for i := range 400 {
		ids = append(ids, fmt.Sprintf(`"d%05d"`, i*10))
	}
	qplannerEnableCounters(t)
	for _, tc := range []struct{ filter, source string }{
		{`{"id":{"$gte":"d03550"},"v":{"$lt":300}}`, "FullScan"},
		{`{"id":{"$in":[` + strings.Join(ids, ",") + `]},"v":{"$lt":300}}`, "IndexScan(v)"},
	} {
		source, _, _ := planReads(t, func() anystore.Query { return coll.Find(tc.filter) })
		assert.Equal(t, tc.source, source, "%.40s", tc.filter)
	}
	ex, err := coll.Find(`{"id":{"$gte":"d00100","$regex":"7$"},"x":true}`).Sort("id").Limit(10).Explain(ctx)
	require.NoError(t, err)
	assert.InDelta(t, 80, candidateNumber(t, ex, "FullScan", "est_rows="), 5, ex.Plan) // 10 rows, half of the documents, a default of 1/4
}

// The part of the sketch's buckets that a list's values share counts once in
// the rate of the filter too: a hundred of 20,000 values are no tenth of the
// documents, and a walk by primary key does not meet ten of them in a hundred.
func TestPlanner_LimitedKeyWalkForList(t *testing.T) {
	const n = 20000
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "walk")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"a"}}))
	estimateFill(t, coll, n, func(i int) string { return fmt.Sprintf(`{"id":"d%05d","a":%d}`, i, i) })
	var in []string
	for i := range 100 {
		in = append(in, fmt.Sprint(n-1-i*100))
	}
	qplannerEnableCounters(t)
	source, reads, rows := planReads(t, func() anystore.Query {
		return coll.Find(`{"a":{"$in":[` + strings.Join(in, ",") + `]}}`).Sort("id").Limit(10)
	})
	assert.Equal(t, "IndexScan(a)", source)
	assert.Equal(t, 10, rows)
	assert.LessOrEqual(t, reads, uint64(200))
}

// Bounds on three fields that are the whole filter rate it for every plan. The
// full scan met a default for each field no index leads with and expected 700
// rows to sort where the index expected the 11,200 there are.
func TestPlanner_CompoundBoundsRateFullScan(t *testing.T) {
	const n = 40000
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "three")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"a", "b", "c"}}))
	estimateFill(t, coll, n, func(i int) string {
		return fmt.Sprintf(`{"id":"d%05d","a":%t,"b":true,"c":false,"d":%d}`, i, i%25 < 7, i*7919%n)
	})
	qplannerEnableCounters(t)
	source, reads, rows := planReads(t, func() anystore.Query { return coll.Find(`{"a":true,"b":true,"c":false}`).Sort("d") })
	assert.Equal(t, "IndexScan(a,b,c)", source)
	assert.Equal(t, 11200, rows)
	assert.LessOrEqual(t, reads, uint64(2*rows))
}

// The bounds of an index that are the whole filter say how many rows there
// are at most, where every field before the last holds one value a document
// and the statistics know the index. Another index that expects fewer is right.
// The matches lie last in the order of the sort: a plan that takes them for
// many walks the index on m to its end.
func TestPlanner_CompoundBoundsRateNoMoreThanTheirFields(t *testing.T) {
	const n = 8000
	list := func(k int, f func(i int) string) string {
		vals := make([]string, k)
		for i := range vals {
			vals[i] = f(i)
		}
		return strings.Join(vals, ",")
	}
	long := strings.Repeat("x", 1100)
	twenty := list(20, func(i int) string { return fmt.Sprint(i + 1) })
	fx := newFixture(t)
	qplannerEnableCounters(t)
	for name, tc := range map[string]struct {
		indexes []anystore.IndexInfo
		doc     func(i int) string
		filter  string
		whole   bool // sorted by the index's own fields, without a limit
		source  string
		rows    int
		reads   uint64
	}{
		"an array in the first field": { // twenty entries of the bounds for one row
			indexes: []anystore.IndexInfo{{Fields: []string{"b"}}, {Fields: []string{"a", "b"}}},
			doc: func(i int) string {
				if i >= n-80 {
					return fmt.Sprintf(`{"id":"d%05d","a":[%s],"b":1,"m":%d}`, i, twenty, i)
				}
				return fmt.Sprintf(`{"id":"d%05d","a":%d,"b":%d,"m":%d}`, i, 1000+i%500, 2+i%50, i)
			},
			filter: `{"a":{"$in":[` + twenty + `]},"b":1}`,
			source: "IndexScan(b)", rows: 10, reads: 160,
		},
		"a long list on a unique pair": { // one entry a value at most, and most have none
			indexes: []anystore.IndexInfo{{Fields: []string{"b"}}, {Fields: []string{"a", "b"}, Unique: true}},
			doc: func(i int) string {
				b := 2 + i%300
				if i >= n-200 && i%4 == 0 {
					b = 1
				}
				return fmt.Sprintf(`{"id":"d%05d","a":%d,"b":%d,"m":%d}`, i, i, b, i)
			},
			filter: `{"a":{"$in":[` + list(n/4, func(i int) string { return fmt.Sprint(i * 4) }) + `]},"b":1}`,
			source: "IndexScan(b)", rows: 10, reads: 100,
		},
		"a long list behind a rare value": {
			indexes: []anystore.IndexInfo{{Fields: []string{"a"}}, {Fields: []string{"a", "b"}}},
			doc: func(i int) string {
				return fmt.Sprintf(`{"id":"d%05d","a":%d,"b":%d,"m":%d}`, i, i%100, i, i)
			},
			filter: `{"a":10,"b":{"$in":[` + list(800, func(i int) string { return fmt.Sprint(i*10 + 9) }) + `]}}`,
			source: "IndexScan(a)", rows: 0, reads: 160,
		},
		"a value longer than a kilobyte": { // every fortieth document is above the end
			indexes: []anystore.IndexInfo{{Fields: []string{"long", "b"}}},
			doc: func(i int) string {
				b := 0
				if i%40 == 0 {
					b = 5
				} else if i%45 == 1 {
					b = -1
				}
				return fmt.Sprintf(`{"id":"d%05d","long":"%s","b":%d,"m":%d}`, i, long, b, i)
			},
			filter: `{"long":"` + long + `","b":{"$lte":0}}`,
			source: "IndexScan(m)", rows: 10, reads: 30,
		},
		"conditions that exclude one another": {
			indexes: []anystore.IndexInfo{{Fields: []string{"a", "b"}}},
			doc: func(i int) string {
				return fmt.Sprintf(`{"id":"d%05d","a":1,"b":%d,"m":%d}`, i, 1+i%2000/1999, i)
			},
			filter: `{"a":1,"$and":[{"b":1},{"b":2}]}`, whole: true,
			source: "FullScan(filtered)", rows: 0, reads: 0,
		},
		"a long list on a sparse unique pair": { // fifty entries for all the ids
			indexes: []anystore.IndexInfo{{Fields: []string{"id", "b"}, Unique: true, Sparse: true}},
			doc: func(i int) string {
				if i >= n-200 && i%4 == 0 {
					return fmt.Sprintf(`{"id":"d%05d","b":1,"m":%d}`, i, i)
				}
				return fmt.Sprintf(`{"id":"d%05d","m":%d}`, i, i)
			},
			filter: `{"id":{"$in":[` + list(n/5, func(i int) string { return fmt.Sprintf(`"d%05d"`, i*5) }) + `]},"b":1}`,
			source: "CoverLookup(id,b)", rows: 10, reads: 20,
		},
		"a list whose buckets hold other pairs": { // two of its fifty pairs exist
			indexes: []anystore.IndexInfo{{Fields: []string{"b"}}, {Fields: []string{"a"}}, {Fields: []string{"a", "b"}}},
			doc: func(i int) string {
				a := i % 400
				b := 100 + a%25
				if a%25 == 0 {
					b = 7
				}
				return fmt.Sprintf(`{"id":"d%05d","a":%d,"b":%d,"m":%d}`, i, a, b, i*7919%n)
			},
			filter: `{"a":{"$in":[` + list(50, func(i int) string { return fmt.Sprint(i) }) + `]},"b":7}`,
			source: "IndexScan(a,b)", rows: 10, reads: 80,
		},
	} {
		for _, turned := range []bool{false, true} { // as after a reopen, which lists the indexes by name
			name := fmt.Sprintf("%s, turned %t", name, turned)
			indexes := append(slices.Clone(tc.indexes), anystore.IndexInfo{Fields: []string{"m"}})
			if turned {
				slices.Reverse(indexes)
			}
			coll, err := fx.CreateCollection(ctx, name)
			require.NoError(t, err)
			require.NoError(t, coll.EnsureIndex(ctx, indexes...))
			estimateFill(t, coll, n, tc.doc)
			q := func() anystore.Query { return coll.Find(tc.filter).Sort("m").Limit(10) }
			if tc.whole {
				q = func() anystore.Query { return coll.Find(tc.filter).Sort("a", "b") }
			}
			source, reads, rows := planReads(t, q)
			assert.Equal(t, tc.source, source, name)
			assert.Equal(t, tc.rows, rows, name)
			assert.LessOrEqual(t, reads, tc.reads, name)
		}
	}
}

// A conjunction that is a point where every document holds one value rates the
// field it stands on alone. The ranges of the field behind it meet in a
// different element each, so no entry lies between them.
func TestPlanner_ArrayBehindTightField(t *testing.T) {
	const n = 8000
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "behind")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"a", "b"}}, anystore.IndexInfo{Fields: []string{"m"}}))
	estimateFill(t, coll, n, func(i int) string { return fmt.Sprintf(`{"id":"d%05d","a":1,"b":[0,100],"m":%d}`, i, i) })
	qplannerEnableCounters(t)
	source, reads, rows := planReads(t, func() anystore.Query {
		return coll.Find(`{"a":{"$gte":1,"$lte":1},"b":{"$gt":10,"$lt":90}}`).Sort("m").Limit(20)
	})
	assert.Equal(t, "IndexScan(m)", source)
	assert.Equal(t, 20, rows)
	assert.LessOrEqual(t, reads, uint64(200))
}

// numbers is a list of n numbers from a value on, step apart.
func numbers(from, n, step int) string {
	vals := make([]string, n)
	for i := range vals {
		vals[i] = fmt.Sprint(from + i*step)
	}
	return strings.Join(vals, ",")
}

// The buckets of a sketch hold other values as well, and their part of a list's
// count is an estimate itself. Beside a few heavy values it can be far too high,
// and what is left of the list then passes for a few entries.
func TestPlanner_ListBesideHeavyValues(t *testing.T) {
	fx := newFixture(t)
	qplannerEnableCounters(t)
	for name, tc := range map[string]struct {
		n     int
		a     func(i int) int
		b     int // one document in so many
		list  string
		rows  int
		reads uint64
	}{
		"rare values beside twenty heavy ones": {41000, func(i int) int {
			if i < 40000 {
				return i % 20
			}
			return 1000 + i%100
		}, 410, numbers(1000, 100, 1), 2, 200},
		"small values beside forty heavy ones": {30000, func(i int) int {
			if i < 27000 {
				return i % 40
			}
			return 40 + i%200
		}, 150, numbers(40, 200, 1), 20, 400},
		"small values beside two heavy ones": {30000, func(i int) int {
			if i < 27000 {
				return 3 + i/15000*12
			}
			return 40 + i%200
		}, 150, numbers(40, 200, 1), 20, 400},
		"sixteen heavy values and 484 absent ones": {50000, func(i int) int { return i % 40 }, 251, numbers(24, 500, 1), 80, 400},
		"two heavy values and thirty absent ones":  {50000, func(i int) int { return i % 40 }, 251, numbers(38, 32, 1), 10, 400},
	} {
		coll, err := fx.CreateCollection(ctx, name)
		require.NoError(t, err)
		require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"a"}}, anystore.IndexInfo{Fields: []string{"b"}}))
		estimateFill(t, coll, tc.n, func(i int) string {
			return fmt.Sprintf(`{"id":"d%05d","a":%d,"b":%t}`, i, tc.a(i), i%tc.b == 0)
		})
		source, reads, rows := planReads(t, func() anystore.Query { return coll.Find(`{"a":{"$in":[` + tc.list + `]},"b":true}`) })
		assert.Equal(t, "IndexScan(b)", source, name)
		assert.Equal(t, tc.rows, rows, name)
		assert.LessOrEqual(t, reads, tc.reads, name)
	}
}

// Of the indexes that lead with a field, one that lacks documents of the filter
// does not rate it, nor one whose bucket for the value holds a heavy one too
// while another's does not. The order of the indexes picks neither.
func TestPlanner_FieldRatedByTheBestLeadingIndex(t *testing.T) {
	const n = 20000
	// A value that shares its bucket with 0 in a descending index, not in an
	// ascending one.
	down := qplanner.NewIndexSketch(qplanner.DefaultSketchSize, 1)
	stored := func(v int) []byte {
		key := anyenc.AppendAnyValue(nil, v)
		for i := range key {
			key[i] = ^key[i]
		}
		return key
	}
	down.Increment(0, stored(0))
	owner := 1
	for down.Estimate(0, stored(owner)) == 0 {
		owner++
	}
	fx := newFixture(t)
	qplannerEnableCounters(t)
	for name, tc := range map[string]struct {
		indexes []anystore.IndexInfo
		doc     func(i int) string
		filter  string
		source  string
		rows    int
		reads   uint64
	}{
		"a sparse index that lacks documents": {
			indexes: []anystore.IndexInfo{{Fields: []string{"a", "b"}}, {Fields: []string{"b", "z"}, Sparse: true}, {Fields: []string{"b"}}},
			doc: func(i int) string {
				z := ""
				if i%1000 < 5 {
					z = `,"z":1`
				}
				return fmt.Sprintf(`{"id":"d%05d","a":%d,"b":%d,"m":%d%s}`, i, i%2, i/2%5, i, z)
			},
			filter: `{"a":0,"b":1}`,
			source: "IndexScan(m)", rows: 10, reads: 210,
		},
		"one that lacks them alone": {
			indexes: []anystore.IndexInfo{{Fields: []string{"b", "z"}, Sparse: true}, {Fields: []string{"b"}}},
			doc: func(i int) string {
				z := ""
				if i%1000 == 0 {
					z = `,"z":1`
				}
				return fmt.Sprintf(`{"id":"d%05d","b":%d,"m":%d%s}`, i, i%5, i, z)
			},
			filter: `{"b":0}`,
			source: "IndexScan(m)", rows: 10, reads: 120,
		},
		"one that lacks them, and no other": { // its count is too low, and closer than a default
			indexes: []anystore.IndexInfo{{Fields: []string{"b", "z"}, Sparse: true}},
			doc: func(i int) string {
				z := ""
				if i%2 == 0 {
					z = `,"z":1`
				}
				return fmt.Sprintf(`{"id":"d%05d","b":%d,"m":%d%s}`, i, i/2%2000, i, z)
			},
			filter: `{"b":1}`,
			source: "FullScan(filtered)", rows: 10, reads: 0,
		},
		"a descending one alone": { // counts the values as it stores them
			indexes: []anystore.IndexInfo{{Fields: []string{"-a", "b"}}},
			doc:     func(i int) string { return fmt.Sprintf(`{"id":"d%05d","a":%d,"b":%d,"m":%d}`, i, i%5, i%5, i) },
			filter:  `{"a":1,"b":1}`,
			source:  "IndexScan(m)", rows: 10, reads: 120,
		},
		"a heavy value in the bucket": {
			indexes: []anystore.IndexInfo{{Fields: []string{"a"}}, {Fields: []string{"-a", "b"}}},
			doc: func(i int) string {
				a := 0
				if i >= n-30 {
					a = owner
				} else if i%3 == 0 {
					a = owner + 1 + i%128
				}
				return fmt.Sprintf(`{"id":"d%05d","a":%d,"b":%d,"m":%d}`, i, a, i%5, i)
			},
			filter: fmt.Sprintf(`{"a":%d}`, owner),
			source: "IndexScan(a)", rows: 10, reads: 60,
		},
		"a heavy value in the bucket, in a list": {
			indexes: []anystore.IndexInfo{{Fields: []string{"a"}}, {Fields: []string{"-a", "b"}}},
			doc: func(i int) string {
				a := 0
				if i >= n-30 {
					a = owner
				} else if i%3 == 0 {
					a = owner + 1 + i%128
				}
				return fmt.Sprintf(`{"id":"d%05d","a":%d,"b":%d,"m":%d}`, i, a, i%5, i)
			},
			filter: fmt.Sprintf(`{"a":{"$in":[%d,-7]}}`, owner),
			source: "IndexScan(a)", rows: 10, reads: 60,
		},
	} {
		for _, turned := range []bool{false, true} { // as after a reopen, which lists the indexes by name
			name := fmt.Sprintf("%s, turned %t", name, turned)
			indexes := append(slices.Clone(tc.indexes), anystore.IndexInfo{Fields: []string{"m"}})
			if turned {
				slices.Reverse(indexes)
			}
			coll, err := fx.CreateCollection(ctx, name)
			require.NoError(t, err)
			require.NoError(t, coll.EnsureIndex(ctx, indexes...))
			estimateFill(t, coll, n, tc.doc)
			source, reads, rows := planReads(t, func() anystore.Query { return coll.Find(tc.filter).Sort("m").Limit(10) })
			assert.Equal(t, tc.source, source, name)
			assert.Equal(t, tc.rows, rows, name)
			assert.LessOrEqual(t, reads, tc.reads, name)
		}
	}
}

// The count of a pair is its bucket's. One far above that of a field alone is a
// heavy pair's in the same bucket, and says nothing. The count of a long list of
// pairs stands out from the other pairs in its buckets when all of them are there.
func TestPlanner_PairsInSharedBuckets(t *testing.T) {
	const n = 40000
	fx := newFixture(t)
	qplannerEnableCounters(t)
	for name, tc := range map[string]struct {
		unique bool
		doc    func(i int) string
		filter string
		limit  int
		source string
		reads  uint64
	}{
		"a heavy pair": { // (0,0), half of the documents, shares the bucket of (6,5)
			doc: func(i int) string {
				a, b := 0, 0
				if i%2 == 0 {
					a, b = i/2%20, i/40%20
				}
				return fmt.Sprintf(`{"id":"d%05d","a":%d,"b":%d,"m":%d}`, i, a, b, i)
			},
			filter: `{"a":6,"b":5}`, limit: 10,
			source: "IndexScan(a,b)", reads: 100,
		},
		"a pair of fewer entries than either field": { // the bucket of (6,5) again, 25 of its 850 entries
			doc: func(i int) string {
				a, b := 1+i%40, 1+i/40%40
				if i%50 == 0 {
					a, b = 0, 0
				}
				return fmt.Sprintf(`{"id":"d%05d","a":%d,"b":%d,"m":%d}`, i, a, b, i*7919%n)
			},
			filter: `{"a":6,"b":5}`, limit: 5,
			source: "IndexScan(a,b)", reads: 50,
		},
		"a long list": {
			doc: func(i int) string {
				return fmt.Sprintf(`{"id":"d%05d","a":%d,"b":%d,"m":%d}`, i, i%40, i, i*7919%n)
			},
			filter: `{"a":1,"b":{"$in":[` + numbers(1, 1000, 40) + `]}}`, limit: 4,
			source: "IndexScan(m)", reads: 400,
		},
		"a long list, unique": {
			unique: true,
			doc: func(i int) string {
				return fmt.Sprintf(`{"id":"d%05d","a":%d,"b":%d,"m":%d}`, i, i%40, i, i*7919%n)
			},
			filter: `{"a":1,"b":{"$in":[` + numbers(1, 1000, 40) + `]}}`, limit: 4,
			source: "IndexScan(m)", reads: 400,
		},
	} {
		coll, err := fx.CreateCollection(ctx, name)
		require.NoError(t, err)
		require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"a"}}, anystore.IndexInfo{Fields: []string{"b"}},
			anystore.IndexInfo{Fields: []string{"a", "b"}, Unique: tc.unique}, anystore.IndexInfo{Fields: []string{"m"}}))
		estimateFill(t, coll, n, tc.doc)
		source, reads, rows := planReads(t, func() anystore.Query { return coll.Find(tc.filter).Sort("m").Limit(uint(tc.limit)) })
		assert.Equal(t, tc.source, source, name)
		assert.Equal(t, tc.limit, rows, name)
		assert.LessOrEqual(t, reads, tc.reads, name)
	}
}

// A list and a range on one field meet in one of the list's values. An index
// that has held an array is seeked by the whole list, and the filter is rated
// by the value.
func TestPlanner_ListAndRangeWithoutProof(t *testing.T) {
	const n = 20000
	fx := newFixture(t)
	qplannerEnableCounters(t)
	coll, err := fx.CreateCollection(ctx, "meet")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"a"}}, anystore.IndexInfo{Fields: []string{"b"}}, anystore.IndexInfo{Fields: []string{"m"}}))
	require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":"array","a":[0,1]}`)))
	require.NoError(t, coll.DeleteId(ctx, "array"))
	estimateFill(t, coll, n, func(i int) string {
		a := 3
		if r := i % 100; r < 10 {
			a = 0
		} else if r == 10 {
			a = 1
		} else if r < 70 {
			a = 2
		}
		return fmt.Sprintf(`{"id":"d%05d","a":%d,"b":%t,"m":%d}`, i, a, i%19 == 0, i)
	})
	source, reads, rows := planReads(t, func() anystore.Query {
		return coll.Find(`{"a":{"$in":[1,3],"$lte":2},"b":true}`).Sort("m").Limit(5)
	})
	assert.Equal(t, "IndexScan(b)", source)
	assert.Equal(t, 5, rows)
	assert.LessOrEqual(t, reads, uint64(2110))
}

// The same on an index that goes on with another field, one that holds arrays
// or none, and on a unique index. In a sparse index the arrays cannot be told
// from its numbers, and a document can meet the two conditions in two elements.
func TestPlanner_ListAndRangeOfLeadingField(t *testing.T) {
	const n = 20000
	fx := newFixture(t)
	qplannerEnableCounters(t)
	some := func(i int) int { // 1 in one of a hundred, 2 and 3 in most
		switch r := i % 100; {
		case r < 10:
			return 0
		case r == 10:
			return 1
		case r < 70:
			return 2
		}
		return 3
	}
	for name, tc := range map[string]struct {
		index  anystore.IndexInfo
		doc    func(i int) string
		filter string
		limit  int
		source string
		rows   int
		reads  uint64
		scalar bool // only while the index has not held an array
	}{
		"arrays behind it": {
			index:  anystore.IndexInfo{Fields: []string{"a", "b", "tags"}},
			doc:    func(i int) string { return fmt.Sprintf(`"a":%d,"b":%t,"tags":[2,3]`, some(i), i%19 == 0) },
			filter: `{"a":{"$in":[1,3],"$lte":2},"b":true}`, limit: 10,
			source: "IndexScan(a,b,tags)", rows: 10, reads: 1400,
		},
		"no arrays": {
			index:  anystore.IndexInfo{Fields: []string{"a", "b"}},
			doc:    func(i int) string { return fmt.Sprintf(`"a":%d,"b":%t,"c":%t`, some(i), i%19 == 0, i%2 == 0) },
			filter: `{"a":{"$in":[1,3],"$lte":2},"b":true,"c":true}`, limit: 10,
			source: "IndexScan(a,b)", rows: 10, reads: 700, // all of 1 and 3 where it has held an array
		},
		"no arrays, and a condition on no index": { // what is left of the list says that the walk along m is long
			index: anystore.IndexInfo{Fields: []string{"a", "b"}},
			doc: func(i int) string {
				a := 2
				if i%20 == 0 {
					a = 1
				} else if i%20 < 10 {
					a = 3
				}
				return fmt.Sprintf(`"a":%d,"b":true,"c":%t`, a, i%200 == 0)
			},
			filter: `{"a":{"$in":[1,3],"$lte":2},"b":true,"c":true}`, limit: 20,
			source: "IndexScan(a,b)", rows: 20, reads: 2000, scalar: true,
		},
		"unique": {
			index:  anystore.IndexInfo{Fields: []string{"a"}, Unique: true},
			doc:    func(i int) string { return fmt.Sprintf(`"a":%d`, i) },
			filter: `{"a":{"$in":[` + numbers(0, 1000, 1) + `],"$gte":995}}`, limit: 10,
			source: "CoverLookup(a)", rows: 5, reads: 1000,
		},
		"sparse, two elements": {
			index: anystore.IndexInfo{Fields: []string{"a"}, Sparse: true},
			doc: func(i int) string {
				if i%10 == 0 {
					return `"a":[1,3]`
				} else if i%10 == 1 {
					return `"a":1`
				}
				return `"c":1`
			},
			filter: `{"a":{"$in":[2,3],"$lte":2}}`, limit: 10,
			source: "IndexScan(m)", rows: 10, reads: 250,
		},
	} {
		for _, held := range []bool{false, true} { // the index has held an array
			if held && tc.scalar {
				continue
			}
			coll, err := fx.CreateCollection(ctx, fmt.Sprint(name, held))
			require.NoError(t, err)
			require.NoError(t, coll.EnsureIndex(ctx, tc.index, anystore.IndexInfo{Fields: []string{"m"}}))
			if held {
				require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":"array","a":[-1,-2]}`)))
				require.NoError(t, coll.DeleteId(ctx, "array"))
			}
			estimateFill(t, coll, n, func(i int) string {
				return fmt.Sprintf(`{"id":"d%05d","m":%d,%s}`, i, i*7919%n, tc.doc(i))
			})
			source, reads, rows := planReads(t, func() anystore.Query { return coll.Find(tc.filter).Sort("m").Limit(uint(tc.limit)) })
			assert.Equal(t, tc.source, source, "%s, held %t", name, held)
			assert.Equal(t, tc.rows, rows, "%s, held %t", name, held)
			assert.LessOrEqual(t, reads, tc.reads, "%s, held %t", name, held)
		}
	}
}

// A reopen lists the indexes by name instead of by age. Two that count a value
// differently rate it the same in either order: one that descends has other
// buckets, and one with a field of an array of objects behind the value holds
// a document more than once.
func TestPlanner_ReopenKeepsThePlan(t *testing.T) {
	skipIfInMemory(t, "the test reopens the database")
	qplannerEnableCounters(t)
	down := qplanner.NewIndexSketch(qplanner.DefaultSketchSize, 1)
	stored := func(a int) []byte {
		key := anyenc.AppendAnyValue(nil, a)
		for i := range key {
			key[i] = ^key[i]
		}
		return key
	}
	down.Increment(0, stored(0))
	shared := 1 // in the bucket of 0 where the index descends
	for down.Estimate(0, stored(shared)) == 0 {
		shared++
	}
	for name, tc := range map[string]struct {
		indexes []anystore.IndexInfo // the names turn their order around
		doc     func(i int) string
		filter  string
		source  string
	}{
		"a covered field": {
			indexes: []anystore.IndexInfo{{Name: "z", Fields: []string{"-a"}}, {Name: "y", Fields: []string{"a"}}, {Name: "m", Fields: []string{"m", "a"}}},
			doc: func(i int) string {
				if i%50 == 0 {
					return fmt.Sprintf(`"a":%d`, shared)
				}
				return `"a":0`
			},
			filter: fmt.Sprintf(`{"a":%d}`, shared),
			source: "IndexScan(m)",
		},
		"an array of objects": {
			indexes: []anystore.IndexInfo{{Name: "z", Fields: []string{"x.y", "w", "x.z"}}, {Name: "y", Fields: []string{"x.y", "w"}}, {Name: "m", Fields: []string{"m"}}},
			doc: func(i int) string {
				if i%10 == 0 {
					return `"w":1,"extra":true,"x":[{"y":1,"z":1},{"y":2,"z":0},{"y":1,"z":2}]`
				}
				return `"w":1,"extra":true,"x":[{"y":2,"z":0}]`
			},
			filter: `{"x.y":1,"w":1,"extra":true}`,
		},
	} {
		dir := t.TempDir()
		fx := newFixturePath(t, dir)
		coll, err := fx.CreateCollection(ctx, "order")
		require.NoError(t, err)
		for _, info := range tc.indexes {
			require.NoError(t, coll.EnsureIndex(ctx, info))
		}
		const n = 10000
		estimateFill(t, coll, n, func(i int) string { return fmt.Sprintf(`{"id":"d%05d","m":%d,%s}`, i, i*7919%n, tc.doc(i)) })
		q := func() anystore.Query { return coll.Find(tc.filter).Sort("m").Limit(15) }
		plan := func() string {
			ex, err := q().Explain(ctx)
			require.NoError(t, err)
			return ex.Plan
		}
		before, names := plan(), plannerIndexNames(coll)
		require.NoError(t, fx.Close())
		fx = newFixturePath(t, dir)
		coll, err = fx.OpenCollection(ctx, "order")
		require.NoError(t, err)
		require.NotEqual(t, names, plannerIndexNames(coll), name)
		assert.Equal(t, before, plan(), name)
		if tc.source != "" {
			source, _, _ := planReads(t, q)
			assert.Equal(t, tc.source, source, name)
		}
	}
}

// A walk along the values of a list seeks each of them, those the index does
// not hold as well: 150 entries for 8,000 values cost more than the other index.
func TestPlanner_ListOfAbsentValuesSeeksThemAll(t *testing.T) {
	const n = 60000
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "absent")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"a"}, Unique: true, Sparse: true}, anystore.IndexInfo{Fields: []string{"b"}}))
	estimateFill(t, coll, n, func(i int) string {
		if i%400 == 0 {
			return fmt.Sprintf(`{"id":"d%05d","b":%d,"a":%d}`, i, i%283, i/8)
		}
		return fmt.Sprintf(`{"id":"d%05d","b":%d}`, i, i%283)
	})
	for limit, want := range map[uint]string{0: "IndexScan(b)", 1: "IndexScan(b)"} {
		ex, err := coll.Find(`{"a":{"$in":[` + numbers(0, 8000, 1) + `]},"b":0}`).Sort("a").Limit(limit).Explain(ctx)
		require.NoError(t, err)
		assert.Contains(t, iteratorLine(t, ex), want, "limit %d", limit)
		assert.GreaterOrEqual(t, candidateNumber(t, ex, "IndexScan(a)", "cost="), 4000.0, "limit %d", limit)
	}
}

// The candidates of a text search that an index bounds meet its own conditions,
// so a walk in the sort order ends after the few that miss the others; and all
// that pass are sorted, whichever side they come from.
func TestPlanner_TextPassRateInsideBounds(t *testing.T) {
	const n = 10000
	fx := newFixture(t)
	qplannerEnableCounters(t)
	coll, err := fx.CreateCollection(ctx, "textpass")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"a", "m"}}, anystore.IndexInfo{Fields: []string{"b"}},
		anystore.IndexInfo{Fields: []string{"c"}}, anystore.IndexInfo{Kind: anystore.IndexKindFulltext, Fields: []string{"body"}}))
	estimateFill(t, coll, n, func(i int) string {
		return fmt.Sprintf(`{"id":"d%05d","a":%d,"m":%d,"b":%d,"c":%t,"body":"alpha"}`, i, i%10, i, i/10%50, i%10 < 7)
	})
	ex, err := coll.Find(`{"$text":{"$search":"alpha"},"a":1,"b":3}`).Sort("m").Limit(1).Explain(ctx)
	require.NoError(t, err)
	assert.InDelta(t, 325, candidateNumber(t, ex, "FtsProbeScan(a,m)", "cost="), 10) // 50 entries, not 500
	assert.Contains(t, ex.Plan, "Plan: FtsProbeScan(a,m)")
	ex, err = coll.Find(`{"$text":{"$search":"alpha"},"c":true}`).Sort("m").Explain(ctx)
	require.NoError(t, err)
	assert.Greater(t, candidateNumber(t, ex, "FtsProbeSeek(c)", "cost="), candidateNumber(t, ex, "FtsSearch", "cost="))
}

// A value too long to pad at the end of a range (maxRatedPad) ranks before its
// own entries: a range that ends with it is rated without them, and one that
// starts behind it with them.
func TestPlanner_RangeEndsAtLongValue(t *testing.T) {
	const n = 40
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "long")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"a"}}))
	short, long := strings.Repeat("x", 1000), strings.Repeat("x", 64<<10)
	for value, want := range map[string]map[string]float64{short: {"$gt": 1, "$lte": n}, long: {"$gt": n, "$lte": 1}} {
		_, err := coll.Find(nil).Delete(ctx)
		require.NoError(t, err)
		estimateFill(t, coll, n, func(i int) string { return fmt.Sprintf(`{"id":"d%05d","a":%q}`, i, value) })
		for op, rows := range want {
			ex, err := coll.Find(fmt.Sprintf(`{"a":{%q:%q}}`, op, value)).Explain(ctx)
			require.NoError(t, err)
			assert.Equal(t, rows, candidateNumber(t, ex, "IndexSeek(a)", "est_rows="), "%s, %d bytes", op, len(value))
		}
	}
}

// The place in the tree of a value too long to pad says nothing of its entries:
// the pair keeps the count of the sketch.
func TestPlanner_PairWithLongValue(t *testing.T) {
	const n = 1000
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "long pair")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"a"}}, anystore.IndexInfo{Fields: []string{"a", "b"}}))
	long := strings.Repeat("x", 64<<10)
	estimateFill(t, coll, n, func(i int) string {
		if i%10 == 0 {
			return fmt.Sprintf(`{"id":"d%05d","a":1,"b":%q}`, i, long)
		}
		return fmt.Sprintf(`{"id":"d%05d","a":%d,"b":"x"}`, i, i)
	})
	ex, err := coll.Find(fmt.Sprintf(`{"a":1,"b":%q}`, long)).Explain(ctx)
	require.NoError(t, err)
	assert.Contains(t, ex.Plan, "Selectivity: 0.10 (")
}

// Each of these queries has an index that finds its rows in a few reads. One
// estimate that is off by the kind of the index, or by the shape of the
// condition, sends it along the index of the sort instead.
func TestPlanner_FewRowsBesideTheSortIndex(t *testing.T) {
	const n = 10000
	var ids, numbers []string
	for i := range 500 {
		ids = append(ids, fmt.Sprintf(`"d%05d"`, i*20))
		numbers = append(numbers, fmt.Sprint(i))
	}
	plain := func(fields ...string) anystore.IndexInfo { return anystore.IndexInfo{Fields: fields} }
	sparse := func(fields ...string) anystore.IndexInfo { return anystore.IndexInfo{Fields: fields, Sparse: true} }
	pairs := func(i int) string { return fmt.Sprintf(`"a":%d,"b":true,"c":%t`, i%50, i >= n-500) }
	fx := newFixture(t)
	qplannerEnableCounters(t)
	for name, tc := range map[string]struct {
		indexes []anystore.IndexInfo
		doc     func(i int) string // the fields beside id and m
		filter  string
		limit   uint
		rows    int
		source  string
		reads   uint64
	}{
		"a range of one value": {
			indexes: []anystore.IndexInfo{plain("a", "b")}, doc: pairs,
			filter: `{"a":{"$gte":1,"$lte":1},"b":true,"c":true}`, limit: 10, rows: 10, source: "IndexScan(a,b)", reads: 400,
		},
		"a range of one value, descending": {
			indexes: []anystore.IndexInfo{plain("-a", "b")}, doc: pairs,
			filter: `{"a":{"$gte":1,"$lte":1},"b":true,"c":true}`, limit: 10, rows: 10, source: "IndexScan(-a,b)(reverse)", reads: 400,
		},
		"null, and a sparse index of the others": {
			indexes: []anystore.IndexInfo{plain("a"), sparse("a"), plain("b"), plain("m", "a")},
			doc: func(i int) string {
				b := i >= n*86/100 && i < n*90/100
				if i < n*90/100 {
					return fmt.Sprintf(`"b":%t`, b)
				}
				return fmt.Sprintf(`"a":%d,"b":%t`, i, b)
			},
			filter: `{"a":null,"b":true}`, limit: 20, rows: 20, source: "IndexScan(b)", reads: 800,
		},
		"presence behind a value": {
			indexes: []anystore.IndexInfo{plain("a"), sparse("a", "c")},
			doc: func(i int) string {
				if i >= n-50 {
					return fmt.Sprintf(`"a":%d,"c":1`, i%2)
				}
				return fmt.Sprintf(`"a":%d`, i%2)
			},
			filter: `{"a":1,"c":{"$exists":true}}`, limit: 10, rows: 10, source: "IndexScan(a,c)", reads: 50,
		},
		"presence before a value": {
			indexes: []anystore.IndexInfo{sparse("a", "b")},
			doc: func(i int) string {
				if i >= n-50 {
					return `"a":1,"b":1`
				}
				return `"e":1`
			},
			filter: `{"a":{"$exists":true},"b":1}`, limit: 10, rows: 10, source: "IndexScan(a,b)", reads: 100,
		},
		"presence behind a value, the fields the other way around": {
			indexes: []anystore.IndexInfo{plain("a"), sparse("c", "a")},
			doc: func(i int) string {
				if i >= n-50 {
					return fmt.Sprintf(`"a":%d,"c":1`, i%2)
				}
				return fmt.Sprintf(`"a":%d`, i%2)
			},
			filter: `{"a":1,"c":{"$exists":true}}`, limit: 10, rows: 10, source: "IndexScan(c,a)", reads: 100,
		},
		"presence before a value that has an index": {
			indexes: []anystore.IndexInfo{plain("b"), sparse("a", "b")},
			doc: func(i int) string {
				if i >= n-50 {
					return `"a":1,"b":1`
				}
				return fmt.Sprintf(`"b":%d`, i%2)
			},
			filter: `{"a":{"$exists":true},"b":1}`, limit: 10, rows: 10, source: "IndexScan(a,b)", reads: 100,
		},
		"presence in no document": {
			indexes: []anystore.IndexInfo{sparse("d")},
			doc:     func(int) string { return `"e":1` },
			filter:  `{"d":{"$exists":true}}`, limit: 10, source: "IndexScan(d)",
		},
		"a long list on an index of no document": {
			indexes: []anystore.IndexInfo{{Fields: []string{"id", "d"}, Sparse: true, Unique: true}},
			doc:     func(int) string { return `"e":1` },
			filter:  `{"id":{"$in":[` + strings.Join(ids, ",") + `]},"d":1}`, limit: 10, source: "CoverLookup(id,d)",
		},
		"more points than documents on an index of no document": {
			indexes: []anystore.IndexInfo{{Fields: []string{"id", "d"}, Sparse: true, Unique: true}},
			doc:     func(int) string { return `"e":1` },
			filter:  `{"id":{"$in":[` + strings.Join(ids, ",") + `]},"d":{"$in":[` + strings.Join(numbers[:50], ",") + `]}}`, limit: 10, source: "FullScan",
		},
	} {
		coll, err := fx.CreateCollection(ctx, name)
		require.NoError(t, err)
		for i, info := range append(tc.indexes, plain("m")) {
			if i > 0 && slices.Equal(info.Fields, tc.indexes[0].Fields) {
				info.Name = "others"
			}
			require.NoError(t, coll.EnsureIndex(ctx, info))
		}
		estimateFill(t, coll, n, func(i int) string { return fmt.Sprintf(`{"id":"d%05d","m":%d,%s}`, i, i, tc.doc(i)) })
		source, reads, rows := planReads(t, func() anystore.Query { return coll.Find(tc.filter).Sort("m").Limit(tc.limit) })
		assert.Equal(t, tc.source, source, name)
		assert.Equal(t, tc.rows, rows, name)
		assert.LessOrEqual(t, reads, tc.reads, name)
	}
}

// The entries of a sparse index do not show that it holds arrays, whose
// elements meet the two ends of a range one each: a rate by both ends would
// make half the collection look like nothing.
func TestPlanner_ArraysInSparseIndex(t *testing.T) {
	const n = 10000
	fx := newFixture(t)
	qplannerEnableCounters(t)
	coll, err := fx.CreateCollection(ctx, "arrays")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"a"}, Sparse: true}, anystore.IndexInfo{Fields: []string{"m"}}))
	estimateFill(t, coll, n, func(i int) string {
		a := ""
		if i%20 < 5 {
			a = `,"a":[1,100]`
		} else if i%20 == 5 {
			a = `,"a":101`
		}
		return fmt.Sprintf(`{"id":"d%05d","m":%d%s}`, i, i, a)
	})
	for _, filter := range []string{`{"a":{"$gt":10,"$lt":90}}`, `{"a":{"$in":[50,100,101],"$lte":50}}`} {
		source, reads, rows := planReads(t, func() anystore.Query { return coll.Find(filter).Sort("m").Limit(10) })
		assert.Equal(t, "IndexScan(m)", source, filter)
		assert.Equal(t, 10, rows, filter)
		assert.LessOrEqual(t, reads, uint64(100), filter)
	}
}

// Two sparse indexes led by the key hold much the same documents. Their share
// is counted once.
func TestPlanner_SparseIndexesLedByKeyOverlap(t *testing.T) {
	const n = 40000
	fx := newFixture(t)
	qplannerEnableCounters(t)
	for _, turned := range []bool{false, true} {
		coll, err := fx.CreateCollection(ctx, fmt.Sprintf("overlap %t", turned))
		require.NoError(t, err)
		indexes := []anystore.IndexInfo{{Fields: []string{"id", "d", "e"}, Sparse: true}, {Fields: []string{"id", "d"}, Sparse: true}, {Fields: []string{"m"}}}
		if turned {
			slices.Reverse(indexes)
		}
		require.NoError(t, coll.EnsureIndex(ctx, indexes...))
		estimateFill(t, coll, n, func(i int) string {
			more := ""
			if i%10 == 0 {
				more = fmt.Sprintf(`,"d":%d,"e":%d`, i/10%4, i/40%4)
			} else if i%50 == 1 {
				more = `,"d":2`
			}
			return fmt.Sprintf(`{"id":"d%05d","m":%d%s}`, i, i*7919%n, more)
		})
		source, reads, rows := planReads(t, func() anystore.Query {
			return coll.Find(`{"id":{"$gte":"d"},"d":1,"e":1}`).Sort("m").Limit(5)
		})
		assert.Equal(t, "IndexScan(m)", source, "turned %t", turned)
		assert.Equal(t, 5, rows, "turned %t", turned)
		assert.LessOrEqual(t, reads, uint64(2000), "turned %t", turned)
	}
}

// Two sparse indexes on the same two fields, each led by another, hold the same
// documents: the share of those that have the fields counts once, not in the
// rate of either range. And one on another field takes its own share.
func TestPlanner_SparseIndexesOnTheSameFields(t *testing.T) {
	const n = 20000
	fx := newFixture(t)
	qplannerEnableCounters(t)
	for _, turned := range []bool{false, true} {
		coll, err := fx.CreateCollection(ctx, fmt.Sprintf("same %t", turned))
		require.NoError(t, err)
		indexes := []anystore.IndexInfo{{Fields: []string{"a", "b"}, Sparse: true}, {Fields: []string{"b", "a"}, Sparse: true},
			{Fields: []string{"c"}, Sparse: true}, {Fields: []string{"d", "c"}, Sparse: true}, {Fields: []string{"m"}}}
		if turned {
			slices.Reverse(indexes)
		}
		require.NoError(t, coll.EnsureIndex(ctx, indexes...))
		estimateFill(t, coll, n, func(i int) string {
			more := ""
			if i%20 == 0 {
				more = fmt.Sprintf(`,"a":%d,"b":%d`, i+1, i+101)
			}
			if i%5 == 0 {
				more += fmt.Sprintf(`,"c":%d`, i)
			}
			if i%10 == 0 {
				more += fmt.Sprintf(`,"d":%d`, i)
			}
			return fmt.Sprintf(`{"id":"d%05d","m":%d%s}`, i, i*7919%n, more)
		})
		q := func() anystore.Query { return coll.Find(`{"a":{"$gt":0},"b":{"$gt":0}}`).Sort("m").Limit(20) }
		source, reads, rows := planReads(t, q)
		assert.Equal(t, "IndexScan(m)", source, "turned %t", turned)
		assert.Equal(t, 20, rows, "turned %t", turned)
		assert.LessOrEqual(t, reads, uint64(900), "turned %t", turned)
		for filter, docs := range map[string]float64{
			`{"a":{"$gt":0},"b":{"$gt":0}}`:                1000,
			`{"a":{"$gt":10000},"b":{"$gt":0}}`:            500,
			`{"a":{"$gt":0},"b":{"$gt":0},"c":{"$gte":0}}`: 200, // as if c had nothing to do with a and b
			`{"c":{"$gte":0},"d":{"$gte":0}}`:              2000,
			`{"c":{"$gte":0},"d":{"$gte":10000}}`:          1000,
		} {
			ex, err := coll.Find(filter).Explain(ctx)
			require.NoError(t, err)
			_, share, _ := strings.Cut(ex.Plan, "Selectivity: ")
			_, share, _ = strings.Cut(share, "(")
			var got float64
			_, err = fmt.Sscanf(share, "%f", &got)
			require.NoError(t, err)
			assert.InDelta(t, docs, got, docs/5, "%s, turned %t", filter, turned)
		}
	}
}

// An index that has held an array is read from one end of a range to the end of
// the index, and the filter is rated by both ends: a walk along another index
// does not meet its ten rows in twenty.
func TestPlanner_TwoSidedRangeWithoutProof(t *testing.T) {
	const n = 8000
	fx := newFixture(t)
	qplannerEnableCounters(t)
	for _, fields := range []string{"a", "a,b"} {
		coll, err := fx.CreateCollection(ctx, "sides "+fields)
		require.NoError(t, err)
		require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: strings.Split(fields, ",")}, anystore.IndexInfo{Fields: []string{"m"}}))
		require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":"array","a":[0],"b":1,"m":0}`)))
		require.NoError(t, coll.DeleteId(ctx, "array"))
		estimateFill(t, coll, n, func(i int) string {
			return fmt.Sprintf(`{"id":"d%05d","a":%d,"b":1,"m":%d}`, i, i, i*7919%n)
		})
		source, _, rows := planReads(t, func() anystore.Query {
			return coll.Find(`{"a":{"$gte":4000,"$lt":4020}}`).Sort("m").Limit(10)
		})
		assert.NotEqual(t, "IndexScan(m)", source, fields)
		assert.Equal(t, 10, rows, fields)
	}
}

// A range that ends at a heavy value of a descending field, behind an equality
// and in front of it. Its entries lie before those of the smaller values there,
// and the bound's end takes them in or leaves them out as the scan does.
func TestPlanner_CompoundRangeDescending(t *testing.T) {
	const n = 10000
	fx := newFixture(t)
	qplannerEnableCounters(t)
	for _, fields := range [][]string{{"n", "-v"}, {"-v", "n"}} {
		index := strings.Join(fields, ",")
		coll, err := fx.CreateCollection(ctx, index)
		require.NoError(t, err)
		require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: fields}, anystore.IndexInfo{Fields: []string{"m"}}))
		estimateFill(t, coll, n, func(i int) string { // "b" in six of ten, 40 before it and the others behind
			v := fmt.Sprintf("c%05d", i)
			if i%10 < 6 {
				v = "b"
			} else if i%250 == 7 {
				v = fmt.Sprintf("a%05d", i)
			}
			return fmt.Sprintf(`{"id":"d%05d","n":7,"v":"%s","m":%d}`, i, v, i)
		})
		for _, tc := range []struct {
			filter, source string
			reads          uint64
		}{
			{`{"n":7,"v":{"$lt":"b"}}`, "IndexScan(" + index + ")", 80},
			{`{"n":7,"v":{"$lte":"b"}}`, "IndexScan(m)", 60},
		} {
			source, reads, rows := planReads(t, func() anystore.Query { return coll.Find(tc.filter).Sort("m").Limit(10) })
			assert.Equal(t, tc.source, strings.TrimSuffix(source, "(reverse)"), "%s on %s", tc.filter, index)
			assert.Equal(t, 10, rows, "%s on %s", tc.filter, index)
			assert.LessOrEqual(t, reads, tc.reads, "%s on %s", tc.filter, index)
		}
	}
}

// A sparse index without fields holds no document, and no plan reads it.
func TestPlanner_SparseIndexWithoutFields(t *testing.T) {
	const n = 120
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "none")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Name: "none", Sparse: true}))
	estimateFill(t, coll, n, func(i int) string { return fmt.Sprintf(`{"id":"d%03d","a":%d,"z":%d}`, i, i, i%7) })
	for name, q := range map[string]func() anystore.Query{
		"every document": func() anystore.Query { return coll.Find(nil).Sort("z", "id") },
		"presence":       func() anystore.Query { return coll.Find(`{"a":{"$exists":true}}`).Sort("z", "id") },
		"hinted": func() anystore.Query {
			return coll.Find(nil).IndexHint(anystore.IndexHint{IndexName: "none", Boost: 1000000})
		},
	} {
		assert.Len(t, collectIdsString(t, q()), n, name)
		count, err := q().Count(ctx)
		require.NoError(t, err)
		assert.Equal(t, n, count, name)
	}
}

// Conditions on two fields of an index that runs its fields in different
// directions. The index held an array once: it is seeked by the first condition,
// and rates that one alone, in the direction of its field.
func TestPlanner_EstimateOfMixedDirections(t *testing.T) {
	const n = 4000
	fx := newFixture(t)
	qplannerEnableCounters(t)
	for _, fields := range [][]string{{"a", "b"}, {"-a", "b"}, {"a", "-b"}, {"-a", "-b"}} {
		name := strings.Join(fields, ",")
		coll, err := fx.CreateCollection(ctx, name)
		require.NoError(t, err)
		require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: fields}, anystore.IndexInfo{Fields: []string{"m"}}))
		require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":"array","a":[1,2],"b":["a","c"],"m":0}`)))
		estimateFill(t, coll, n, func(i int) string {
			b := "a"
			if i%20 == 0 {
				b = "z"
			}
			return fmt.Sprintf(`{"id":"d%05d","a":1,"b":"%s","m":%d}`, i, b, i*7919%n)
		})
		require.NoError(t, coll.DeleteId(ctx, "array"))
		source, reads, rows := planReads(t, func() anystore.Query {
			return coll.Find(`{"a":{"$gte":1,"$lte":1},"b":{"$regex":"^a"}}`).Sort("m").Limit(10)
		})
		assert.Equal(t, "IndexScan(m)", source, name)
		assert.Equal(t, 10, rows, name)
		assert.LessOrEqual(t, reads, uint64(40), name)
	}
}

// The walk along a descending index to the first string a prefix admits: the
// strings the prefix begins are not passed on the way.
func TestPlanner_LeadInToPrefixDescending(t *testing.T) {
	const n = 8000
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "lead")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"-s"}}))
	estimateFill(t, coll, n, func(i int) string {
		if i == 7 {
			return fmt.Sprintf(`{"id":"d%05d","s":["c","d"]}`, i)
		}
		if i%20 == 0 {
			return fmt.Sprintf(`{"id":"d%05d","s":"b"}`, i)
		}
		return fmt.Sprintf(`{"id":"d%05d","s":"a\u0000x"}`, i)
	})
	qplannerEnableCounters(t)
	source, reads, rows := planReads(t, func() anystore.Query {
		return coll.Find(`{"s":{"$gte":"0","$regex":"^a\\x00"}}`).Sort("-s").Limit(10)
	})
	assert.Equal(t, "IndexScan(-s)", source)
	assert.Equal(t, 10, rows)
	assert.LessOrEqual(t, reads, uint64(n/10+50))

	// The scan opens the upper end of its bounds to keep the order, and the
	// range is rated by the ends it had: every string there continues "a".
	ex, err := coll.Find(`{"s":{"$gt":"a"}}`).Sort("-s").Limit(10).Explain(ctx)
	require.NoError(t, err)
	assert.InDelta(t, 10, candidateNumber(t, ex, "IndexScan(-s)", "est_rows="), 1, ex.Plan)
}

// A sparse index led by the primary key holds the documents that carry its
// other fields. Their share counts where the key's conditions are rated apart.
func TestPlanner_SparseIndexLedByKey(t *testing.T) {
	const n = 8000
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "sparse")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"id", "d"}, Sparse: true}, anystore.IndexInfo{Fields: []string{"m"}}))
	estimateFill(t, coll, n, func(i int) string {
		if i%100 == 0 {
			return fmt.Sprintf(`{"id":"d%05d","d":1,"m":%d}`, i, n-i)
		}
		return fmt.Sprintf(`{"id":"d%05d","m":%d}`, i, n-i)
	})
	qplannerEnableCounters(t)
	for _, filter := range []string{
		`{"d":{"$exists":true},"id":{"$gte":"d00000"}}`,
		`{"d":1,"id":{"$gte":"d00000"}}`,
	} {
		source, reads, rows := planReads(t, func() anystore.Query { return coll.Find(filter).Sort("m").Limit(5) })
		assert.Equal(t, "IndexScan(id,d)", source, filter)
		assert.Equal(t, 5, rows, filter)
		assert.LessOrEqual(t, reads, uint64(160), filter)
	}
}

// The primary-key bounds are conjuncts of the filter. An index that orders
// the sort is priced by how few of its entries they pass: ten ids out of
// 3,000 are ten lookups by key, not a scan of the index for the first match.
func TestPlanner_PrimaryKeyBoundsCapSelectivity(t *testing.T) {
	const n = 3000
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "pkcap")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"m"}}))
	for start := 0; start < n; start += 1000 {
		var vals []*anyenc.Value
		for i := start; i < start+1000; i++ {
			vals = append(vals, anyenc.MustParseJson(fmt.Sprintf(`{"id":"d%04d","m":%d}`, i, i)))
		}
		require.NoError(t, coll.Insert(ctx, vals...))
	}
	var ids []string
	for i := n - 10; i < n; i++ {
		ids = append(ids, fmt.Sprintf(`"d%04d"`, i))
	}
	qplannerEnableCounters(t)
	for _, filter := range []string{
		fmt.Sprintf(`{"id":{"$in":[%s]}}`, strings.Join(ids, ",")),
		fmt.Sprintf(`{"id":{"$gte":"d%04d"}}`, n-10),
	} {
		q := coll.Find(filter).Sort("m").Limit(1)
		ex, err := q.Explain(ctx)
		require.NoError(t, err)
		assert.Contains(t, ex.Plan, "Plan: FullScan", filter)
		pipeperf.Reset()
		assert.Equal(t, []string{fmt.Sprintf("d%04d", n-10)}, collectIdsString(t, q), filter)
		assert.Zero(t, qplannerSnapshot().Planner.IndexYields, filter)
	}
}

// A scan inside the primary-key bounds reads only what they hold, and the
// rest of the filter passes there at its own rate: the first row behind a
// range's start, not the walk of an index for it.
func TestPlanner_PrimaryKeyScanInsideBounds(t *testing.T) {
	const n = 6000
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "pkinside")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"x"}}))
	for start := 0; start < n; start += 1000 {
		var vals []*anyenc.Value
		for i := start; i < start+1000; i++ {
			vals = append(vals, anyenc.MustParseJson(fmt.Sprintf(`{"id":"d%04d","x":%t}`, i, i%12 != 0)))
		}
		require.NoError(t, coll.Insert(ctx, vals...))
	}
	var spread []string
	for i := 30; i < n; i += 60 {
		spread = append(spread, fmt.Sprintf(`"d%04d"`, i))
	}
	qplannerEnableCounters(t)
	for _, tc := range []struct {
		name string
		mk   func() anystore.Query
		want string
	}{
		{"a range", func() anystore.Query { return coll.Find(`{"id":{"$gte":"d5900"},"x":true}`).Sort("id").Limit(1) }, "d5900"},
		{"a range, no sort", func() anystore.Query { return coll.Find(`{"id":{"$gte":"d5900"},"x":true}`).Limit(1) }, "d5900"},
		{"ids", func() anystore.Query {
			return coll.Find(`{"id":{"$in":[` + strings.Join(spread, ",") + `]},"x":true}`).Sort("id").Limit(1)
		}, "d0030"},
	} {
		ex, err := tc.mk().Explain(ctx)
		require.NoError(t, err, tc.name)
		assert.Contains(t, ex.Plan, "Plan: FullScan", "%s: %s", tc.name, ex.Plan)
		pipeperf.Reset()
		assert.Equal(t, []string{tc.want}, collectIdsString(t, tc.mk()), tc.name)
		assert.Zero(t, qplannerSnapshot().Planner.IndexYields, tc.name)
	}
}

// Fixed ids are conjuncts of a $text query's residual too: a probe along an
// index that orders the sort passes no larger share of its entries than
// they admit, and ten ids are ten lookups.
func TestPlanner_TextFixedIdsCapTheProbeScan(t *testing.T) {
	const n = 6000
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "textids")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx,
		anystore.IndexInfo{Kind: anystore.IndexKindFulltext, Fields: []string{"body"}},
		anystore.IndexInfo{Fields: []string{"m"}}))
	var last []string
	for start := 0; start < n; start += 1000 {
		var vals []*anyenc.Value
		for i := start; i < start+1000; i++ {
			vals = append(vals, anyenc.MustParseJson(fmt.Sprintf(`{"id":"d%04d","m":%d,"k":%d,"body":"alpha"}`, i, i, n-i)))
			if i >= n-10 {
				last = append(last, fmt.Sprintf(`"d%04d"`, i))
			}
		}
		require.NoError(t, coll.Insert(ctx, vals...))
	}
	qplannerEnableCounters(t)
	for _, sort := range [][]any{{"m"}, {"m", "k"}} {
		mk := func() anystore.Query {
			return coll.Find(`{"$text":{"$search":"alpha"},"id":{"$in":[` + strings.Join(last, ",") + `]}}`).Sort(sort...).Limit(1)
		}
		pipeperf.Reset()
		assert.Equal(t, []string{fmt.Sprintf("d%04d", n-10)}, collectIdsString(t, mk()), "%v", sort)
		p := qplannerSnapshot().Planner
		assert.LessOrEqual(t, p.IndexYields+p.FetchYields, uint64(40), "%v", sort)
	}
}

// candidateNumber reads a number of a candidate's line in an Explain: what
// follows key on the first line that names the candidate.
func candidateNumber(t testing.TB, ex anystore.Explain, candidate, key string) float64 {
	t.Helper()
	for line := range strings.SplitSeq(ex.Plan, "\n") {
		if _, rest, ok := strings.Cut(line, key); ok && strings.Contains(line, candidate) {
			var n float64
			_, err := fmt.Sscanf(rest, "%f", &n)
			require.NoError(t, err, line)
			return n
		}
	}
	require.Failf(t, "no such candidate", "%s %s in:\n%s", candidate, key, ex.Plan)
	return 0
}

// The filter has two rates beside primary-key bounds. Inside the bounds the
// rest of it passes at its own rate, its conditions on the key left out: an
// index that holds the key does not rate them again. Over the collection
// the two rates multiply, as any two conditions do, for a plan that does
// not seek by the bounds.
func TestPlanner_PrimaryKeyRates(t *testing.T) {
	const n = 10000
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "pkrates")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx,
		anystore.IndexInfo{Fields: []string{"m"}},
		anystore.IndexInfo{Fields: []string{"x"}},
		anystore.IndexInfo{Kind: anystore.IndexKindFulltext, Fields: []string{"body"}}))
	keyed, err := fx.CreateCollection(ctx, "pkrates_keyed")
	require.NoError(t, err)
	require.NoError(t, keyed.EnsureIndex(ctx,
		anystore.IndexInfo{Fields: []string{"id", "k"}},
		anystore.IndexInfo{Fields: []string{"x"}}))
	var ids []string
	for start := 0; start < n; start += 1000 {
		var vals []*anyenc.Value
		for i := start; i < start+1000; i++ {
			// x holds for one row in fifty, the ids asked for are one in
			// forty-nine: five rows are both.
			vals = append(vals, anyenc.MustParseJson(fmt.Sprintf(`{"id":"d%05d","m":%d,"x":%t,"k":%d,"body":"alpha"}`, i, i, i%50 == 1, n-i)))
			if i%49 == 1 {
				ids = append(ids, fmt.Sprintf(`"d%05d"`, i))
			}
		}
		require.NoError(t, coll.Insert(ctx, vals...))
		require.NoError(t, keyed.Insert(ctx, vals...))
	}
	qplannerEnableCounters(t)
	in := `"id":{"$in":[` + strings.Join(ids, ",") + `]}`

	// Two measured conditions: the index that orders the sort passes one
	// entry in 2,450, not one in 50.
	both := func() anystore.Query { return coll.Find(`{` + in + `,"x":true}`).Sort("-m").Limit(1) }
	ex, err := both().Explain(ctx)
	require.NoError(t, err)
	assert.GreaterOrEqual(t, candidateNumber(t, ex, "IndexScan(m)", "est_rows="), 1000.0, ex.Plan)
	pipeperf.Reset()
	assert.Equal(t, []string{"d09801"}, collectIdsString(t, both()))
	p := qplannerSnapshot().Planner
	assert.LessOrEqual(t, p.IndexYields+p.FetchYields, uint64(450), ex.Plan)

	// An index that holds the key rates the key's range, one row in a
	// hundred here; the scan inside the range is not charged for it again.
	inside := keyed.Find(`{"id":{"$gte":"d09900"}}`).Sort("id").Limit(1)
	ex, err = inside.Explain(ctx)
	require.NoError(t, err)
	assert.LessOrEqual(t, candidateNumber(t, ex, "FullScan", "est_rows="), 5.0, ex.Plan)
	// Nor beside another condition: one row in fifty passes that one.
	inside = keyed.Find(`{"id":{"$gte":"d05900"},"x":true}`).Sort("id").Limit(1)
	ex, err = inside.Explain(ctx)
	require.NoError(t, err)
	assert.InDelta(t, 50, candidateNumber(t, ex, "FullScan", "est_rows="), 10, ex.Plan)

	// A range of the key under $text: the search's candidates are gated by
	// it before they are fetched, one of 10,000 here, and no index is
	// walked for the first of them.
	for _, sort := range [][]any{{"m"}, {"m", "k"}} {
		ranged := func() anystore.Query {
			return coll.Find(`{"$text":{"$search":"alpha"},"id":{"$gte":"d09999"}}`).Sort(sort...).Limit(1)
		}
		pipeperf.Reset()
		assert.Equal(t, []string{"d09999"}, collectIdsString(t, ranged()), "%v", sort)
		p = qplannerSnapshot().Planner
		assert.LessOrEqual(t, p.IndexYields+p.FetchYields, uint64(50), "%v", sort)
	}
}

// The two rates of a collection whose key has another name. A scan in the order
// of the key ends at the tenth row inside the bounds, and an expression on the
// key that they do not hold passes one document in four.
func TestPlanner_CustomKeyRates(t *testing.T) {
	const n = 10000
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "custom", anystore.CollectionOptions{PrimaryKey: "uuid"})
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"uuid", "a"}},
		anystore.IndexInfo{Fields: []string{"a", "uuid"}}, anystore.IndexInfo{Fields: []string{"m"}}))
	estimateFill(t, coll, n, func(i int) string {
		return fmt.Sprintf(`{"uuid":"d%05d","id":"x%05d","a":%d,"m":%d}`, i, i, i%2, i)
	})
	for filter, want := range map[string]float64{
		`{"uuid":{"$gte":"d09000"}}`:                     10,
		`{"uuid":{"$gte":"d09000"},"a":0}`:               20,
		`{"uuid":{"$gte":"d09000","$regex":"^d09.*5$"}}`: 40,
	} {
		ex, err := coll.Find(filter).Sort("uuid").Limit(10).Explain(ctx)
		require.NoError(t, err)
		assert.InDelta(t, want, candidateNumber(t, ex, "FullScan", "est_rows="), 2, "%s\n%s", filter, ex.Plan)
	}
}

// The probe of the listed ids reads no other documents: the share of the ids in
// the collection does not lengthen its walk to the rows of a limit.
func TestPlanner_TextListedIDs(t *testing.T) {
	const n = 10000
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "textids")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Kind: anystore.IndexKindFulltext, Fields: []string{"body"}}))
	estimateFill(t, coll, n, func(i int) string { return fmt.Sprintf(`{"id":"d%05d","body":"alpha"}`, i) })
	ids := make([]string, 1000)
	for i := range ids {
		ids[i] = fmt.Sprintf(`"d%05d"`, i)
	}
	q := coll.Find(`{"$text":{"$search":"alpha"},"id":{"$in":[` + strings.Join(ids, ",") + `]}}`).Limit(100)
	ex, err := q.Explain(ctx)
	require.NoError(t, err)
	assert.Contains(t, ex.Plan, "Plan: FtsProbeIds")
	assert.Less(t, candidateNumber(t, ex, "FtsProbeIds", "cost="), 4000.0, ex.Plan)
}

// A $text residual that is the key's range alone passes every candidate the
// range admits: a probe along the index that orders the sort is priced by
// the range's share and the matches', and meets its first row within a few
// dozen entries.
func TestPlanner_TextKeyRangeAlone(t *testing.T) {
	const n = 6000
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "textrange")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx,
		anystore.IndexInfo{Kind: anystore.IndexKindFulltext, Fields: []string{"body"}},
		anystore.IndexInfo{Fields: []string{"m"}}))
	for start := 0; start < n; start += 1000 {
		var vals []*anyenc.Value
		for i := start; i < start+1000; i++ {
			body := "beta"
			if i%10 == 3 {
				body = "alpha"
			}
			vals = append(vals, anyenc.MustParseJson(fmt.Sprintf(`{"id":"d%04d","m":%d,"body":%q}`, i, (i*7)%n, body)))
		}
		require.NoError(t, coll.Insert(ctx, vals...))
	}
	qplannerEnableCounters(t)
	mk := func() anystore.Query {
		return coll.Find(`{"$text":{"$search":"alpha"},"id":{"$lt":"d1000"}}`).Sort("m").Limit(1)
	}
	ex, err := mk().Explain(ctx)
	require.NoError(t, err)
	assert.True(t, strings.HasPrefix(iteratorLine(t, ex), "IndexScan(m) -> FtsProbe"), ex.Plan)
	pipeperf.Reset()
	require.Len(t, collectIdsString(t, mk()), 1)
	assert.LessOrEqual(t, qplannerSnapshot().Planner.IndexYields, uint64(600), ex.Plan)
}

// Bounds on several fields that are the whole of the filter yield nothing but
// its rows. These are not rated by the conditions once more, by a default for a
// field the index does not lead with: a limit ends the scan where it is reached.
func TestPlanner_CompoundBoundsRatedOnce(t *testing.T) {
	const n = 16000
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "compound")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx,
		anystore.IndexInfo{Name: "abc", Fields: []string{"a", "b", "c"}},
		anystore.IndexInfo{Kind: anystore.IndexKindFulltext, Fields: []string{"body"}}))
	estimateFill(t, coll, n, func(i int) string { // 1 in one of 32, 2 in the others
		a := 2
		if i%32 == 0 {
			a = 1
		}
		return fmt.Sprintf(`{"id":"d%05d","a":%d,"b":true,"c":false,"d":%d,"body":"alpha"}`, i, a, i%2)
	})
	qplannerEnableCounters(t)
	for _, filter := range []string{`{"a":{"$in":[1,2]},"b":true,"c":false}`, `{"a":2,"b":true,"c":false}`} {
		q := func() anystore.Query { return coll.Find(filter).Sort("a").Limit(1000) }
		ex, err := q().Explain(ctx)
		require.NoError(t, err)
		assert.Equal(t, 1000.0, candidateNumber(t, ex, "IndexSeek(abc)", "est_rows="), "%s\n%s", filter, ex.Plan)
		assert.Equal(t, 1000.0, candidateNumber(t, ex, "IndexScan(abc)", "est_rows="), "%s\n%s", filter, ex.Plan)
		source, reads, rows := planReads(t, q)
		assert.Equal(t, "IndexScan(abc)", source, filter)
		assert.Equal(t, 1000, rows, filter)
		assert.LessOrEqual(t, reads, uint64(2010), filter)
	}
	// With a condition the bounds do not hold, the defaults of b and c count.
	for filter, rows := range map[string]float64{
		`{"a":{"$gt":0},"b":true,"c":false}`: 1600, // bounds on the first field alone
		`{"a":2,"b":true,"c":false,"d":1}`:   1600,
	} {
		ex, err := coll.Find(filter).Sort("a").Limit(100).Explain(ctx)
		require.NoError(t, err)
		assert.InDelta(t, rows, candidateNumber(t, ex, "IndexSeek(abc)", "est_rows="), rows/4, "%s\n%s", filter, ex.Plan)
	}
	// Under $text the probe along the index passes what the search does.
	source, reads, rows := planReads(t, func() anystore.Query {
		return coll.Find(`{"$text":{"$search":"alpha"},"a":{"$in":[1,2]},"b":true,"c":false}`).Sort("a").Limit(1000)
	})
	assert.Equal(t, "IndexScan(abc)", source)
	assert.Equal(t, 1000, rows)
	assert.LessOrEqual(t, reads, uint64(2010))
	ex, err := coll.Find(`{"$text":{"$search":"alpha"},"a":1,"b":true,"c":false}`).Limit(10).Explain(ctx)
	require.NoError(t, err)
	assert.Less(t, candidateNumber(t, ex, "FtsProbeSeek(abc)", "cost="), 2000.0, "every match is a row\n%s", ex.Plan)

	// A sort in groups ends with the group that fills the limit: ten rows of a
	// hundred small groups, not a part of the heavy one behind them.
	groups, err := fx.CreateCollection(ctx, "compound groups")
	require.NoError(t, err)
	require.NoError(t, groups.EnsureIndex(ctx, anystore.IndexInfo{Name: "abc", Fields: []string{"a", "b", "c"}}))
	estimateFill(t, groups, 1000, func(i int) string {
		c := 0
		if i%10 == 0 {
			c = -1 - i/10
		}
		return fmt.Sprintf(`{"id":"d%05d","a":true,"b":false,"c":%d,"name":%d}`, i, c, i*7%1000)
	})
	source, reads, rows = planReads(t, func() anystore.Query {
		return groups.Find(`{"a":true,"b":false,"c":{"$lte":0}}`).Sort("c", "name").Limit(10)
	})
	assert.Equal(t, "IndexScan(abc)", source)
	assert.Equal(t, 10, rows)
	assert.LessOrEqual(t, reads, uint64(30))
}

// The bounds of an index hold one conjunct on a field where a disjunction is
// the other: the documents of its values are few among the entries, and a limit
// is not reached with the first ones.
func TestPlanner_DisjunctionBesideCompoundBounds(t *testing.T) {
	const n = 10000
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "beside")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Name: "ab", Fields: []string{"a", "b"}}, anystore.IndexInfo{Name: "aid", Fields: []string{"a", "id"}}))
	estimateFill(t, coll, n, func(i int) string { return fmt.Sprintf(`{"id":"d%05d","a":true,"b":%d}`, i, i%100) })
	var or []string
	for i := 99; i < n; i += 100 {
		or = append(or, fmt.Sprintf(`{"id":"d%05d"}`, i))
	}
	qplannerEnableCounters(t)
	for _, tc := range []struct {
		filter, sort string
		limit        uint
		rows         int
	}{
		{`{"a":true,"b":{"$gte":0},"$or":[{"b":0},{"b":49}],"id":{"$lt":"d01000"}}`, "b", 30, 20},
		{`{"a":true,"id":{"$gte":""},"$or":[` + strings.Join(or, ",") + `]}`, "id", 100, 100},
	} {
		source, reads, rows := planReads(t, func() anystore.Query { return coll.Find(tc.filter).Sort("a", tc.sort).Limit(tc.limit) })
		assert.Equal(t, "FullScan", source, tc.filter)
		assert.Equal(t, tc.rows, rows, tc.filter)
		assert.Zero(t, reads, tc.filter)
	}
}

// The bounds of a disjunction take one condition of each branch: a branch with
// two on the key, a range of both ends, admits more than it passes, and the
// scan inside the bounds is not taken to yield all that it reads.
func TestPlanner_PrimaryKeyRangesUnderOr(t *testing.T) {
	const n = 10000
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "pkor")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"m"}}))
	estimateFill(t, coll, n, func(i int) string { return fmt.Sprintf(`{"id":"d%05d","m":%d}`, i, i*7919%n) })
	qplannerEnableCounters(t)
	source, reads, rows := planReads(t, func() anystore.Query {
		return coll.Find(`{"$or":[{"id":{"$gte":"d00000","$lt":"d00050"}},{"id":{"$gte":"d05000","$lt":"d05050"}}]}`).Sort("m")
	})
	assert.Equal(t, "FullScan", source)
	assert.Equal(t, 100, rows)
	assert.Zero(t, reads, "the index is not read whole for a hundred documents")

	// An id beside a range is one lookup, whether or not a document has it.
	or := []string{`{"id":{"$gte":"d09990"}}`}
	for i := range 300 {
		or = append(or, fmt.Sprintf(`{"id":"b%05d"}`, i))
	}
	ex, err := coll.Find(`{"$or":[` + strings.Join(or, ",") + `]}`).Sort("m").Explain(ctx)
	require.NoError(t, err)
	assert.InDelta(t, 310, candidateNumber(t, ex, "FullScan", "est_rows="), 5, ex.Plan)
}

// The walk of an ordered candidate up to the rows a list of values admits is
// rated by the values' own counts: beside a value that fills the index the
// others are few, not none, and the walk ends at the first of them, not behind
// the last.
func TestPlanner_OrderedLeadInOfList(t *testing.T) {
	const n, distinct, listed = 20000, 2000, 600
	const heavy = 10718 // shares no bucket of the sketch with a listed value
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "leadin")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"a"}}))
	estimateFill(t, coll, n, func(i int) string { // the array keeps the bounds of the two conditions apart
		switch {
		case i < distinct:
			return fmt.Sprintf(`{"id":"d%05d","a":%d}`, i, i)
		case i == n-1:
			return fmt.Sprintf(`{"id":"d%05d","a":[%d]}`, i, heavy)
		}
		return fmt.Sprintf(`{"id":"d%05d","a":%d}`, i, heavy)
	})
	var in []string
	for i := range listed {
		in = append(in, fmt.Sprint(i))
	}
	q := func() anystore.Query {
		return coll.Find(fmt.Sprintf(`{"a":{"$in":[%s],"$lte":%d}}`, strings.Join(in, ","), heavy)).Sort("a").Limit(10)
	}
	ex, err := q().Explain(ctx)
	require.NoError(t, err)
	assert.LessOrEqual(t, candidateNumber(t, ex, "IndexSeek(a)[ordered]", "est_rows="), 500.0,
		"some 380 entries hold ten of the listed values where they are spread evenly, and the walk to them is short\n%s", ex.Plan)
	qplannerEnableCounters(t)
	_, reads, rows := planReads(t, q)
	assert.Equal(t, 10, rows)
	assert.LessOrEqual(t, reads, uint64(40), "the list's entries are not all read and sorted")

	// The walk ends at the entries of a listed value that fills the index, it
	// does not cross them, whichever way the index stores the value.
	const total = 10000
	for _, tc := range []struct{ index, filter, sort string }{
		{"a", `{"a":{"$in":[1,5],"$gte":-10000}}`, "-a"},
		{"-a", `{"a":{"$in":[5,7],"$lte":100000}}`, "a"},
	} {
		coll, err := fx.CreateCollection(ctx, "leadin to "+tc.index)
		require.NoError(t, err)
		require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Name: "a", Fields: []string{tc.index}}))
		estimateFill(t, coll, total, func(i int) string { // 5 but for one in fifty above it and one below
			a := "5"
			switch {
			case i == 0:
				a = "[5]"
			case i%50 == 0:
				a = fmt.Sprint(i)
			case i%50 == 1:
				a = fmt.Sprint(-i)
			}
			return fmt.Sprintf(`{"id":"d%05d","a":%s}`, i, a)
		})
		q := func() anystore.Query { return coll.Find(tc.filter).Sort(tc.sort).Limit(10) }
		ex, err := q().Explain(ctx)
		require.NoError(t, err)
		assert.InDelta(t, 270, candidateNumber(t, ex, "IndexSeek(a)[ordered]", "est_rows="), 100, "%s\n%s", tc.index, ex.Plan)
		_, reads, rows := planReads(t, q)
		assert.Equal(t, 10, rows, tc.index)
		assert.LessOrEqual(t, reads, uint64(500), tc.index)
	}
}

// What a filter asks beyond the bounds of a compound index is still rated: a
// limit is not taken to end the walk of the index at once, and an index that
// holds the rare condition is read instead.
func TestPlanner_ResidualOfCompoundBounds(t *testing.T) {
	const n = 10000
	fx := newFixture(t)
	index := func(name string, sparse bool, fields ...string) anystore.IndexInfo {
		return anystore.IndexInfo{Name: name, Fields: fields, Sparse: sparse}
	}
	rare := func(i, of int, field string) string {
		if i%of != of/2 {
			return ""
		}
		return fmt.Sprintf(`,"%s":%d`, field, i)
	}
	ranked := func(i int) string { return fmt.Sprintf(`{"id":"d%05d","a":true,"b":%d,"c":%t}`, i, i, i%25 == 0) }
	rankedBy := []anystore.IndexInfo{index("ab", false, "a", "b"), index("c", false, "c")}
	tenth := func(i int) string { return fmt.Sprintf(`{"id":"d%05d","a":true,"b":%t}`, i, i%10 == 9) }
	var nine []anystore.IndexInfo
	for _, field := range strings.Split("a,b,c,d,e,f,g,h,z", ",") {
		nine = append(nine, index(field, false, field))
	}
	qplannerEnableCounters(t)
	for _, tc := range []struct {
		name    string
		indexes []anystore.IndexInfo
		doc     func(i int) string
		filter  string
		sort    []any
		limit   uint
		source  string
		reads   uint64
	}{
		{"the ninth rated field", append(nine, index("abm", false, "a", "b", "m")), func(i int) string {
			return fmt.Sprintf(`{"id":"d%05d","a":true,"b":true,"c":true,"d":true,"e":true,"f":true,"g":true,"h":true,"z":%t,"m":%d}`, i, i%1000 == 500, i)
		}, `{"a":true,"b":true,"c":true,"d":true,"e":true,"f":true,"g":true,"h":true,"z":true}`, []any{"m"}, 1, "IndexScan(z)", 40},
		{"presence of a field beside one the index holds",
			[]anystore.IndexInfo{index("abc", true, "a", "b", "c"), index("cd", true, "c", "d")}, func(i int) string {
				return fmt.Sprintf(`{"id":"d%05d","a":true,"b":true,"c":%d%s}`, i, i, rare(i, 2500, "d"))
			}, `{"a":true,"b":true,"c":{"$exists":true},"d":{"$exists":true}}`, []any{"c"}, 1, "IndexScan(cd)", 10},
		{"presence of a field beside the key",
			[]anystore.IndexInfo{index("abm", false, "a", "b", "m"), index("cid", true, "c", "id")}, func(i int) string {
				return fmt.Sprintf(`{"id":"d%05d","a":true,"b":true,"m":%d%s}`, i, i, rare(i, 500, "c"))
			}, `{"a":true,"b":true,"id":{"$gte":"d"},"c":{"$exists":true}}`, []any{"m"}, 3, "IndexScan(cid)", 50},
		{"a negated range", rankedBy, ranked, `{"a":true,"b":{"$gte":0,"$not":{"$gte":10}},"c":true}`, []any{"b"}, 8, "IndexScan(c)", 800},
		{"$nor", rankedBy, ranked, `{"a":true,"b":{"$gte":0},"$nor":[{"b":{"$gte":10}}],"c":true}`, []any{"b"}, 8, "IndexScan(c)", 800},
		{"branches of two ends", rankedBy, ranked,
			`{"a":true,"$or":[{"b":{"$gte":0,"$lt":10}},{"b":{"$gte":10,"$lt":20}}],"c":true}`, []any{"b"}, 8, "IndexScan(c)", 800},
		{"$ne over arrays", rankedBy[:1], func(i int) string {
			return fmt.Sprintf(`{"id":"d%05d","a":true,"b":[0,1,2,3,4,5,6]}`, i)
		}, `{"a":true,"b":{"$ne":0}}`, nil, 1, "FullScan(filtered)", 0},
		{"$or across the fields", []anystore.IndexInfo{index("abc", false, "a", "b", "c")}, func(i int) string {
			return fmt.Sprintf(`{"id":"d%05d","a":%d,"b":%d,"c":%d}`, i, 1+i%2, 1+i/2%2, 1+i/4%2)
		}, `{"a":{"$in":[1,2]},"b":{"$in":[1,2]},"c":{"$in":[1,2]},"$or":[{"a":1},{"b":1},{"c":1}]}`, []any{"a", "b", "c", "id"}, 100, "IndexScan(abc)", 250},
		{"$or of conditions on all of the fields", rankedBy[:1], func(i int) string {
			b := "closed"
			if i%20 == 9 {
				b = "open"
			} else if i%20 == 19 {
				b = "pending"
			}
			return fmt.Sprintf(`{"id":"d%05d","a":true,"b":"%s"}`, i, b)
		}, `{"$or":[{"a":true,"b":"open"},{"a":true,"b":"pending"}]}`, nil, 200, "IndexScan(ab)", 410},
		{"$or of $elemMatch", []anystore.IndexInfo{index("ax", false, "a", "items.x"), rankedBy[1]}, func(i int) string {
			items := fmt.Sprintf(`{"x":%d}`, 1+max(0, 1-i%10))
			if i%2500 == 0 {
				items = "[" + items + "]"
			}
			return fmt.Sprintf(`{"id":"d%05d","a":true,"items":%s,"c":%t}`, i, items, i%25 == 0)
		}, `{"a":true,"c":true,"$or":[{"items":{"$elemMatch":{"x":1}}},{"items":{"$elemMatch":{"x":2}}}]}`, []any{"items.x"}, 8, "IndexScan(c)", 800},
		{"presence beside a value", rankedBy[:1], tenth, `{"a":true,"b":{"$eq":true,"$exists":true}}`, []any{"id"}, 200, "IndexScan(ab)", 410},
		// One element of an array is not all of them, nor one in both ranges.
		{"$ne over arrays of a sparse index", []anystore.IndexInfo{index("ab", true, "a", "b"), rankedBy[1]}, func(i int) string {
			b := ""
			if i%10 == 0 {
				b = `,"b":[0,1,2,3,4,5,6]`
			}
			return fmt.Sprintf(`{"id":"d%05d","a":true,"c":%t%s}`, i, i%20 == 0, b)
		}, `{"a":true,"b":{"$exists":true,"$ne":0},"c":true}`, nil, 1, "IndexScan(c)", 1000},
		{"a range of two ends over arrays", rankedBy[:1], func(i int) string {
			return fmt.Sprintf(`{"id":"d%05d","a":%t,"b":[0,100]}`, i, i%10 == 9)
		}, `{"a":true,"b":{"$gte":30,"$lt":70}}`, nil, 3, "IndexScan(ab)", 10},
		{"arrays behind the bound fields", []anystore.IndexInfo{index("abm", false, "a", "b", "m")}, func(i int) string {
			return fmt.Sprintf(`{"id":"d%05d","a":true,"b":true,"m":[%d,%d,%d]}`, i, i, i+1, i+2)
		}, `{"a":true,"b":true}`, nil, 200, "FullScan(filtered)", 0},
		{"presence beside a field every document has",
			[]anystore.IndexInfo{index("abc", true, "a", "b", "c"), index("cd", true, "c", "d")}, func(i int) string {
				a := ""
				if i%20 == 15 {
					a = `,"a":true`
				}
				return fmt.Sprintf(`{"id":"d%05d","b":true,"c":%d%s%s}`, i, i, a, rare(i, 251, "d"))
			}, `{"a":true,"b":true,"c":{"$exists":true},"d":{"$exists":true}}`, []any{"c"}, 1, "IndexScan(cd)", 70},
		{"a pattern on the key", []anystore.IndexInfo{index("abid", false, "a", "b", "id")}, tenth,
			`{"a":true,"b":true,"id":{"$regex":"^d..[02468][0-4].$"}}`, []any{"id"}, 200, "IndexScan(abid)", 1700},
	} {
		coll, err := fx.CreateCollection(ctx, tc.name)
		require.NoError(t, err)
		require.NoError(t, coll.EnsureIndex(ctx, tc.indexes...))
		estimateFill(t, coll, n, tc.doc)
		source, reads, _ := planReads(t, func() anystore.Query {
			q := coll.Find(tc.filter).Limit(tc.limit)
			if len(tc.sort) > 0 {
				q = q.Sort(tc.sort...)
			}
			return q
		})
		assert.Equal(t, tc.source, source, tc.name)
		assert.LessOrEqual(t, reads, tc.reads, tc.name)
	}
}
