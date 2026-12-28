package qplanner

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-store/v2/internal/btree"
	"github.com/anyproto/any-store/v2/query"
	"github.com/anyproto/any-store/v2/syncpool"
)

// vectorTestDB builds a data namespace with n docs {"id":i,"p":i%3} keyed by
// the encoded id, plus a Search stub returning the given candidates.
func vectorTestDB(t *testing.T, n int) (*btree.ReadTx, *btree.Namespace, func(int) []byte) {
	t.Helper()
	db, err := btree.Open(":memory:", btree.Options{InMemory: true})
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	wtx, err := db.BeginWrite()
	require.NoError(t, err)
	ns, err := wtx.CreateNamespace("data")
	require.NoError(t, err)
	idOf := func(i int) []byte { return anyenc.AppendAnyValue(nil, i) }
	a := &anyenc.Arena{}
	for i := 0; i < n; i++ {
		a.Reset()
		obj := a.NewObject()
		obj.Set("id", a.NewNumberInt(i))
		obj.Set("p", a.NewNumberInt(i%3))
		require.NoError(t, wtx.Put(ns, idOf(i), obj.MarshalTo(nil)))
	}
	require.NoError(t, wtx.Commit())
	rtx, err := db.BeginRead()
	require.NoError(t, err)
	t.Cleanup(func() { _ = rtx.Rollback() })
	return rtx, ns, idOf
}

func knnSpec(idOf func(int) []byte, k int, cands ...int) *VectorQuerySpec {
	return &VectorQuerySpec{
		Query:          []float32{1},
		K:              k,
		Ef:             len(cands),
		IndexName:      "emb",
		TotallyOrdered: true,
		Search: func(tx *btree.ReadTx, q []float32, ef int, wide bool) ([]VectorCandidate, bool, error) {
			out := make([]VectorCandidate, 0, len(cands))
			for rank, id := range cands {
				out = append(out, VectorCandidate{DocId: idOf(id), Distance: float32(rank) / 10})
			}
			return out, false, nil
		},
	}
}

// TestBuildVectorPlan_KCutBeforeSort pins the plan shape: the k-cut LimitIter
// sits AFTER the residual filter and BEFORE the user sort, with pagination
// outermost — "k selects, Sort orders, Limit paginates".
func TestBuildVectorPlan_KCutBeforeSort(t *testing.T) {
	rtx, ns, idOf := vectorTestDB(t, 10)
	buf := syncpool.NewSyncPool(0).GetDocBuf()
	sorter, err := query.ParseSort("-p")
	require.NoError(t, err)

	plan := BuildPlan(&PlanParams{
		Tx:     rtx,
		DataNs: ns,
		Filter: query.MustParseCondition(`{"p":{"$gte":0}}`),
		Sorter: sorter,
		Limit:  3,
		Offset: 1,
		Buf:    buf,
		Vector: knnSpec(idOf, 5, 0, 1, 2, 3, 4, 5, 6, 7),
	})
	assert.Equal(t, "KnnSearch", plan.Name)
	assert.Equal(t, "emb", plan.IndexName)
	assert.Equal(t,
		"KnnSearch(k=5,ef=8) -> Filter -> Limit(5) -> TopK(4) -> Limit(offset=1,limit=3)",
		plan.String(), "filter → cut-to-k → sort (bounded to offset+limit) → page")
	plan.Close()

	// Without residual/sort/paging the k-cut is still present.
	plan = BuildPlan(&PlanParams{
		Tx: rtx, DataNs: ns, Buf: buf,
		Vector: knnSpec(idOf, 5, 0, 1, 2),
	})
	assert.Equal(t, "KnnSearch(k=5,ef=3) -> Limit(5)", plan.String())
	plan.Close()
}

// TestVectorIter_KCutAndOrder: the source order (TotallyOrdered at the
// backend) streams through, the k-cut truncates AFTER the residual filter, and
// the pagination window slices the sorted k-set.
func TestVectorIter_KCutAndOrder(t *testing.T) {
	rtx, ns, idOf := vectorTestDB(t, 12)
	buf := syncpool.NewSyncPool(0).GetDocBuf()

	collect := func(plan *Plan) []string {
		defer plan.Close()
		var out []string
		for {
			_, docId, _, err := plan.Root.Next()
			require.NoError(t, err)
			if docId == nil {
				return out
			}
			out = append(out, string(docId))
		}
	}

	// k=3 cut of an 8-candidate stream: first 3 in source (distance) order.
	plan := BuildPlan(&PlanParams{
		Tx: rtx, DataNs: ns, Buf: buf,
		Vector: knnSpec(idOf, 3, 7, 5, 3, 1, 0, 2, 4, 6),
	})
	want := []string{string(idOf(7)), string(idOf(5)), string(idOf(3))}
	assert.Equal(t, want, collect(plan), "k-cut keeps the k nearest in source order")

	// Residual filter (p==1 → ids 1,4,7,10) runs BEFORE the cut: the k=2 set
	// is the 2 nearest SURVIVORS, not survivors of the 2 nearest.
	plan = BuildPlan(&PlanParams{
		Tx: rtx, DataNs: ns, Buf: buf,
		Filter: query.MustParseCondition(`{"p":1}`),
		Vector: knnSpec(idOf, 2, 0, 1, 2, 3, 4, 5, 6, 7),
	})
	want = []string{string(idOf(1)), string(idOf(4))}
	assert.Equal(t, want, collect(plan), "filter, THEN cut — hybrid search would be destroyed otherwise")

	// Offset beyond k → empty.
	plan = BuildPlan(&PlanParams{
		Tx: rtx, DataNs: ns, Buf: buf,
		Offset: 3,
		Vector: knnSpec(idOf, 3, 0, 1, 2, 3, 4),
	})
	assert.Empty(t, collect(plan), "Offset >= k pages past the denoted set")
}

// TestVectorIter_InjectDistanceUnconditional pins the T2.6 gating rule:
// NeedDistances gates ONLY the sidecar; the _distance injection into the
// in-flight document is unconditional, because the residual filter reads it
// from Plan.DocParsed on every verb. If injection were gated, a
// {"_distance":{"$lt":x}} residual would evaluate Comp.Ok(nil) == true
// (number tag > null tag) — match-all — and a bounded Delete would remove all
// k instead of the thresholded subset.
func TestVectorIter_InjectDistanceUnconditional(t *testing.T) {
	rtx, ns, idOf := vectorTestDB(t, 6)
	buf := syncpool.NewSyncPool(0).GetDocBuf()

	// Distances are rank/10 = 0.0, 0.1, 0.2, ... — threshold 0.15 keeps 2.
	mk := func(needDistances bool) *Plan {
		spec := knnSpec(idOf, 5, 0, 1, 2, 3, 4)
		spec.NeedDistances = needDistances
		return BuildPlan(&PlanParams{
			Tx: rtx, DataNs: ns, Buf: buf,
			Filter: query.MustParseCondition(`{"_distance":{"$lt":0.15}}`),
			Vector: spec,
		})
	}

	for _, needDistances := range []bool{false, true} {
		plan := mk(needDistances)
		var n int
		for {
			_, docId, _, err := plan.Root.Next()
			require.NoError(t, err)
			if docId == nil {
				break
			}
			n++
		}
		assert.Equal(t, 2, n,
			"needDistances=%v: the _distance residual must threshold the stream", needDistances)
		if needDistances {
			assert.NotNil(t, plan.Distances, "sidecar kept for the read verb")
		} else {
			assert.Nil(t, plan.Distances, "sidecar skipped when nothing reads Distance()")
		}
		plan.Close()
	}
}

// widenSearch stands in for an ANN index over n documents, each as far from the
// query as its number says. The first search misses the documents in missed, as a
// narrow one can. It records the depth of every search.
type widenSearch struct {
	n      int
	missed []int
	depths []int
	onWide func()
}

func (w *widenSearch) spec(idOf func(int) []byte, k, ef, maxEf int) *VectorQuerySpec {
	return &VectorQuerySpec{
		Query: []float32{1}, K: k, Ef: ef, MaxEf: maxEf, IndexName: "emb", TotallyOrdered: true,
		Search: func(_ *btree.ReadTx, _ []float32, ef int, wide bool) (out []VectorCandidate, more bool, err error) {
			w.depths = append(w.depths, ef)
			if wide && w.onWide != nil {
				w.onWide()
			}
			for i := range w.n {
				if !wide && slices.Contains(w.missed, i) {
					continue
				}
				if len(out) == ef {
					return out, true, nil
				}
				out = append(out, VectorCandidate{DocId: idOf(i), Distance: float32(i)})
			}
			return out, len(w.missed) > 0 && !wide, nil
		},
	}
}

func planIds(t *testing.T, plan *Plan) (ids []int) {
	t.Helper()
	defer plan.Close()
	for {
		_, docId, _, err := plan.Root.Next()
		require.NoError(t, err)
		if docId == nil {
			return ids
		}
		v, err := anyenc.Parse(docId)
		require.NoError(t, err)
		ids = append(ids, v.GetInt())
	}
}

// A search that leaves fewer than k documents is run again deeper, until k pass,
// the index has no more candidates, or MaxEf were considered.
func TestVectorIter_Widens(t *testing.T) {
	const n = 300
	rtx, ns, idOf := vectorTestDB(t, n)
	buf := syncpool.NewSyncPool(0).GetDocBuf()
	for _, tc := range []struct {
		name          string
		filter        string
		k, ef, maxEf  int
		depths, wants []int
	}{
		{"enough in the first search", `{"id":{"$gte":2}}`, 3, 8, 1000, []int{8}, []int{2, 3, 4}},
		{"until k pass", `{"id":{"$gte":60}}`, 3, 4, 1000, []int{4, 16, 64}, []int{60, 61, 62}},
		{"k reached with the last candidate", `{"id":{"$gte":13}}`, 3, 4, 1000, []int{4, 16}, []int{13, 14, 15}},
		{"until the index has no more", `{"id":{"$gte":299}}`, 3, 4, 5000, []int{4, 16, 64, 256, 1024}, []int{299}},
		{"until MaxEf", `{"id":{"$gte":98}}`, 3, 4, 100, []int{4, 16, 64, 100}, []int{98, 99}},
		{"nothing matches", `{"id":{"$gte":300}}`, 3, 4, 100, []int{4, 16, 64, 100}, nil},
		{"MaxEf at the first depth", `{"id":{"$gte":60}}`, 3, 4, 4, []int{4}, nil},
		{"no MaxEf", `{"id":{"$gte":60}}`, 3, 4, 0, []int{4}, nil},
		{"the depth grows from k", `{"id":{"$gte":60}}`, 30, 4, 1000, []int{4, 120}, seq(60, 90)},
		// Every farther candidate fails the filter's own distance bound.
		{"distance threshold", `{"_distance":{"$lt":2}}`, 3, 4, 1000, []int{4}, []int{0, 1}},
		{"distance range past the first search", `{"_distance":{"$gte":10,"$lte":11}}`, 3, 4, 1000, []int{4, 16}, []int{10, 11}},
		{"no distance matches", `{"$and":[{"_distance":{"$lt":2}},{"_distance":{"$gt":5}}]}`, 3, 4, 1000, []int{4}, nil},
		{"distance not equal", `{"id":{"$gte":20},"_distance":{"$ne":21}}`, 3, 4, 1000, []int{4, 16, 64}, []int{20, 22, 23}},
		{"distance lower bound", `{"_distance":{"$gt":60}}`, 3, 4, 1000, []int{4, 16, 64}, []int{61, 62, 63}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, page := range []struct{ offset, limit int }{{0, 0}, {0, 1}, {1, 1}, {0, tc.k}} {
				for _, needDistances := range []bool{false, true} {
					w := &widenSearch{n: n}
					spec := w.spec(idOf, tc.k, tc.ef, tc.maxEf)
					spec.NeedDistances = needDistances
					plan := BuildPlan(&PlanParams{Tx: rtx, DataNs: ns, Buf: buf, Vector: spec,
						Filter: query.MustParseCondition(tc.filter),
						Offset: page.offset, Limit: page.limit})
					want := tc.wants[min(page.offset, len(tc.wants)):]
					if page.limit > 0 {
						want = want[:min(page.limit, len(want))]
					}
					if len(want) == 0 {
						want = nil
					}
					assert.Equal(t, want, planIds(t, plan), "page %v", page)
					assert.Equal(t, tc.depths, w.depths, "page %v", page)
				}
			}
		})
	}
}

func seq(from, to int) (out []int) {
	for i := from; i < to; i++ {
		out = append(out, i)
	}
	return out
}

// A document only a wider search finds takes its place by distance, whatever the
// page read: the rows are selected before the first is yielded.
func TestVectorIter_WideFindsNearer(t *testing.T) {
	rtx, ns, idOf := vectorTestDB(t, 100)
	buf := syncpool.NewSyncPool(0).GetDocBuf()
	for _, limit := range []int{0, 1, 2} {
		w := &widenSearch{n: 100, missed: []int{0, 3}}
		plan := BuildPlan(&PlanParams{Tx: rtx, DataNs: ns, Buf: buf, Limit: limit,
			Filter: query.MustParseCondition(`{"p":0}`),
			Vector: w.spec(idOf, 4, 8, 1000)}) // the first search has 6 and 9 only
		want := []int{0, 3, 6, 9}
		if limit > 0 {
			want = want[:limit]
		}
		assert.Equal(t, want, planIds(t, plan))
		assert.Equal(t, []int{8, 32}, w.depths)
	}
}

// Without a filter nothing is judged: a first search that holds fewer than k
// candidates is widened once, as deep.
func TestVectorIter_WidensWithoutFilter(t *testing.T) {
	rtx, ns, idOf := vectorTestDB(t, 10)
	buf := syncpool.NewSyncPool(0).GetDocBuf()
	w := &widenSearch{n: 10, missed: []int{0, 1, 2, 3, 4, 5, 6, 7}}
	plan := BuildPlan(&PlanParams{Tx: rtx, DataNs: ns, Buf: buf, Vector: w.spec(idOf, 4, 8, 1000)})
	assert.Equal(t, []int{0, 1, 2, 3}, planIds(t, plan))
	assert.Equal(t, []int{8, 8}, w.depths)
}

// The sidecar and the document a row is read with are its own, not those of the
// last candidate the filter ran on.
func TestVectorIter_WidenedRowDocs(t *testing.T) {
	rtx, ns, idOf := vectorTestDB(t, 100)
	buf := syncpool.NewSyncPool(0).GetDocBuf()
	spec := (&widenSearch{n: 100}).spec(idOf, 3, 4, 1000)
	spec.NeedDistances = true
	plan := BuildPlan(&PlanParams{Tx: rtx, DataNs: ns, Buf: buf, Vector: spec,
		Filter: query.MustParseCondition(`{"id":{"$gte":20}}`)})
	defer plan.Close()
	for want := 20; want < 23; want++ {
		_, docId, _, err := plan.Root.Next()
		require.NoError(t, err)
		require.NotNil(t, plan.DocParsed)
		assert.Equal(t, want, plan.DocParsed.GetInt("id"))
		assert.Equal(t, want, plan.DocParsed.GetInt(DistanceField))
		d, ok := plan.Distances.Get(docId)
		assert.True(t, ok)
		assert.Equal(t, float64(want), d)
	}
}

// countOk counts the documents the filter it wraps runs on.
type countOk struct {
	query.Filter
	n int
}

func (f *countOk) Ok(v *anyenc.Value, buf *syncpool.DocBuffer) bool {
	f.n++
	return f.Filter.Ok(v, buf)
}

// listSearch returns the lists in turn, each search the documents of one, as far
// from the query as their number says. It records the depth of every search.
func listSearch(idOf func(int) []byte, depths *[]int, lists ...[]int) VectorSearchFunc {
	return func(_ *btree.ReadTx, _ []float32, ef int, _ bool) (out []VectorCandidate, more bool, err error) {
		for _, i := range lists[len(*depths)] {
			out = append(out, VectorCandidate{DocId: idOf(i), Distance: float32(i)})
		}
		*depths = append(*depths, ef)
		return out[:min(len(out), ef)], true, nil
	}
}

// MaxEf bounds the candidates all searches together judge, the nearest first and
// each once: a wider search need not return those of the one before, and a still
// wider one can return them again.
func TestVectorIter_WidenBudget(t *testing.T) {
	rtx, ns, idOf := vectorTestDB(t, 300)
	buf := syncpool.NewSyncPool(0).GetDocBuf()
	far, near := []int{200, 201, 202}, seq(0, 10)
	for _, tc := range []struct {
		name          string
		lists         [][]int
		filter        string
		k, maxEf      int
		judged        int
		depths, wants []int
	}{
		{"nothing passes", [][]int{far, near}, `{"id":-1}`, 3, 10, 10, []int{10, 10}, nil},
		{"found before and after", [][]int{far, near}, `{"id":{"$in":[5,6,7,200]}}`, 3, 10, 10, []int{10, 10}, []int{5, 6, 200}},
		{"past the budget", [][]int{far, near}, `{"id":{"$in":[8,202]}}`, 3, 10, 10, []int{10, 10}, []int{202}},
		{"found again", [][]int{{0, 201, 202}, near}, `{"id":{"$in":[7,8]}}`, 3, 10, 10, []int{10, 10}, []int{7}},
		{"k in the budget", [][]int{far, near}, `{"id":{"$in":[3,4,5]}}`, 3, 10, 9, []int{10, 10}, []int{3, 4, 5}},
		{"found again by the third search", [][]int{{10}, {2, 3, 4, 5}, {2, 3, 4, 5, 10, 12}},
			`{"id":12}`, 1, 6, 6, []int{6, 4, 6}, []int{12}},
		{"missed by the second search", [][]int{{5}, {2, 3, 6, 7}, {2, 3, 5, 6, 7, 12}},
			`{"id":12}`, 1, 6, 6, []int{6, 4, 6}, []int{12}},
		{"no search past the budget", [][]int{{100, 101}, seq(0, 8), near}, `{"id":9}`, 1, 10, 10, []int{10, 8}, nil},
	} {
		f := &countOk{Filter: query.MustParseCondition(tc.filter)}
		var depths []int
		plan := BuildPlan(&PlanParams{Tx: rtx, DataNs: ns, Buf: buf, Filter: f, Vector: &VectorQuerySpec{
			Query: []float32{1}, K: tc.k, Ef: tc.maxEf, MaxEf: tc.maxEf, IndexName: "emb", TotallyOrdered: true,
			Search: listSearch(idOf, &depths, tc.lists...)}})
		assert.Equal(t, tc.wants, planIds(t, plan), tc.name)
		assert.Equal(t, tc.judged, f.n, tc.name)
		assert.Equal(t, tc.depths, depths, tc.name)
	}
}

// A candidate found again is known by its id, also when its distance is NaN.
func TestVectorIter_WidenedNaN(t *testing.T) {
	rtx, ns, idOf := vectorTestDB(t, 3)
	nan := float32(math.NaN())
	lists := [][]VectorCandidate{
		{{DocId: idOf(2), Distance: nan}},
		{{DocId: idOf(1), Distance: 5}, {DocId: idOf(2), Distance: nan}},
	}
	for _, filter := range []query.Filter{nil, query.MustParseCondition(`{"id":{"$gt":0}}`)} {
		searches := 0
		plan := BuildPlan(&PlanParams{Tx: rtx, DataNs: ns, Buf: syncpool.NewSyncPool(0).GetDocBuf(), Filter: filter,
			Vector: &VectorQuerySpec{Query: []float32{1}, K: 3, Ef: 3, MaxEf: 3, IndexName: "emb", TotallyOrdered: true,
				Search: func(*btree.ReadTx, []float32, int, bool) ([]VectorCandidate, bool, error) {
					searches++
					return slices.Clone(lists[searches-1]), searches == 1, nil
				}}})
		assert.ElementsMatch(t, []int{1, 2}, planIds(t, plan), "filter %v", filter)
		assert.Equal(t, 2, searches)
	}
}

// A NaN is farther than any number, so a document a wider search finds takes its
// place. Two of them come in the order of their ids.
func TestVectorIter_WidenedNaNLast(t *testing.T) {
	rtx, ns, idOf := vectorTestDB(t, 5)
	nan, inf := float32(math.NaN()), float32(math.Inf(1))
	assert.Negative(t, compareCands(VectorCandidate{DocId: idOf(2), Distance: nan}, VectorCandidate{DocId: idOf(3), Distance: nan}))
	for _, filter := range []query.Filter{nil, query.MustParseCondition(`{"id":{"$gte":0}}`)} {
		for k, want := range map[int][]int{2: {0, 1}, 5: {0, 1, 4, 2, 3}} {
			searches := 0
			plan := BuildPlan(&PlanParams{Tx: rtx, DataNs: ns, Buf: syncpool.NewSyncPool(0).GetDocBuf(), Filter: filter,
				Vector: &VectorQuerySpec{Query: []float32{1}, K: k, Ef: 5, MaxEf: 20, IndexName: "emb", TotallyOrdered: true,
					Search: func(*btree.ReadTx, []float32, int, bool) ([]VectorCandidate, bool, error) {
						if searches++; searches == 1 {
							return []VectorCandidate{{DocId: idOf(3), Distance: nan}}, true, nil
						}
						return []VectorCandidate{{DocId: idOf(0), Distance: 0}, {DocId: idOf(1), Distance: 0.1},
							{DocId: idOf(4), Distance: inf}, {DocId: idOf(2), Distance: nan}}, false, nil
					}}})
			assert.Equal(t, want, planIds(t, plan), "k=%d filter %v", k, filter)
		}
	}
}

// A NaN tells nothing about the candidates after it: with a sign or without, it
// does not end the search for a document within the filter's distance.
func TestVectorIter_WidensPastNaN(t *testing.T) {
	rtx, ns, idOf := vectorTestDB(t, 2)
	for _, bits := range []uint32{0x7fc00000, 0xffc00000} {
		nan := VectorCandidate{DocId: idOf(1), Distance: math.Float32frombits(bits)}
		plan := BuildPlan(&PlanParams{Tx: rtx, DataNs: ns, Buf: syncpool.NewSyncPool(0).GetDocBuf(),
			Filter: query.MustParseCondition(`{"_distance":{"$lt":1}}`),
			Vector: &VectorQuerySpec{Query: []float32{1}, K: 1, Ef: 1, MaxEf: 20, IndexName: "emb", TotallyOrdered: true,
				Search: func(_ *btree.ReadTx, _ []float32, _ int, wide bool) ([]VectorCandidate, bool, error) {
					if !wide {
						return []VectorCandidate{nan}, true, nil
					}
					return []VectorCandidate{{DocId: idOf(0)}, nan}, false, nil
				}}})
		assert.Equal(t, []int{0}, planIds(t, plan), "%#x", bits)
	}
}

// The hardware can give a NaN a sign. The filter and the sort take it for the
// farthest distance all the same, as the search does.
func TestInjectDistance_NaN(t *testing.T) {
	rtx, ns, idOf := vectorTestDB(t, 2)
	nan := math.Float32frombits(0xffc00000)
	doc := new(anyenc.Arena).NewObject()
	injectDistance(new(anyenc.Arena), doc, nan)
	assert.Positive(t, bytes.Compare(doc.Get(DistanceField).MarshalTo(nil), anyenc.AppendAnyValue(nil, math.Inf(1))))
	for _, more := range []bool{false, true} {
		plan := BuildPlan(&PlanParams{Tx: rtx, DataNs: ns, Buf: syncpool.NewSyncPool(0).GetDocBuf(),
			Filter: query.MustParseCondition(`{"_distance":{"$lt":1}}`),
			Vector: &VectorQuerySpec{Query: []float32{1}, K: 2, Ef: 2, MaxEf: 20, IndexName: "emb", TotallyOrdered: true,
				Search: func(*btree.ReadTx, []float32, int, bool) ([]VectorCandidate, bool, error) {
					return []VectorCandidate{{DocId: idOf(0)}, {DocId: idOf(1), Distance: nan}}, more, nil
				}}})
		assert.Equal(t, []int{0}, planIds(t, plan), "more=%v", more)
	}
}

// A selected document deleted before its turn is replaced by the next that
// passes, and none is yielded twice: the last one selected was found by both
// searches.
func TestVectorIter_WidenedDeletedSince(t *testing.T) {
	db, err := btree.Open(":memory:", btree.Options{InMemory: true})
	require.NoError(t, err)
	defer db.Close()
	wtx, err := db.BeginWrite()
	require.NoError(t, err)
	defer func() { _ = wtx.Rollback() }()
	ns, err := wtx.CreateNamespace("data")
	require.NoError(t, err)
	idOf := func(i int) []byte { return anyenc.AppendAnyValue(nil, i) }
	for i := range 40 {
		doc := anyenc.MustParseJson(fmt.Sprintf(`{"id":%d,"p":%d}`, i, i%3))
		require.NoError(t, wtx.Put(ns, idOf(i), doc.MarshalTo(nil)))
	}
	w := &widenSearch{n: 40, missed: []int{0, 3}}
	spec := w.spec(idOf, 3, 7, 1000) // the first search has 6 only
	spec.NeedDistances = true
	plan := BuildPlan(&PlanParams{Tx: &wtx.ReadTx, DataNs: ns, Buf: syncpool.NewSyncPool(0).GetDocBuf(),
		Filter: query.MustParseCondition(`{"p":0}`), Vector: spec})
	_, docId, _, err := plan.Root.Next()
	require.NoError(t, err)
	require.Equal(t, idOf(0), docId)
	require.NoError(t, wtx.Delete(ns, idOf(3)))
	assert.Equal(t, []int{6, 9}, planIds(t, plan))
	assert.Equal(t, []int{7, 28}, w.depths)
}

// A row deleted, or changed so that it no longer passes, before its turn is
// replaced by the nearest found that does, by whichever search, within MaxEf.
func TestVectorIter_WidenedChangedSince(t *testing.T) {
	near := []int{0, 3, 6, 9, 12, 15, 30, 33}
	for _, tc := range []struct {
		name     string
		lists    [][]int
		k, maxEf int
		filter   string
		wants    []int // 3 is deleted and 6 changed once 0 is read
	}{
		{"by the last search", [][]int{{30, 33}, near}, 3, 1000, `{"p":0}`, []int{0, 9, 12}},
		{"by both", [][]int{{9, 33}, near}, 3, 1000, `{"p":0}`, []int{0, 9, 12}},
		{"by an earlier one", [][]int{{30, 33}, near[:3]}, 3, 1000, `{"p":0}`, []int{0, 30, 33}},
		{"past the budget", [][]int{{30, 33}, near}, 3, 6, `{"p":0}`, []int{0, 9, 30}},
		{"judged before the budget ran low", [][]int{{9, 12}, near[:6]}, 3, 6, `{"p":0}`, []int{0, 9, 12}},
		{"one rejected before", [][]int{{9, 33}, near}, 3, 7, `{"p":0,"id":{"$ne":9}}`, []int{0, 12, 15}},
		{"without a filter", [][]int{{30, 33}, near[:3]}, 3, 3, ``, []int{0, 6, 30}},
	} {
		db, err := btree.Open(":memory:", btree.Options{InMemory: true})
		require.NoError(t, err)
		defer db.Close()
		wtx, err := db.BeginWrite()
		require.NoError(t, err)
		defer func() { _ = wtx.Rollback() }()
		ns, err := wtx.CreateNamespace("data")
		require.NoError(t, err)
		idOf := func(i int) []byte { return anyenc.AppendAnyValue(nil, i) }
		for i := range 40 {
			doc := anyenc.MustParseJson(fmt.Sprintf(`{"id":%d,"p":%d}`, i, i%3))
			require.NoError(t, wtx.Put(ns, idOf(i), doc.MarshalTo(nil)))
		}
		var depths []int
		params := &PlanParams{Tx: &wtx.ReadTx, DataNs: ns, Buf: syncpool.NewSyncPool(0).GetDocBuf(),
			Vector: &VectorQuerySpec{Query: []float32{1}, K: tc.k, Ef: 3, MaxEf: tc.maxEf, IndexName: "emb",
				TotallyOrdered: true, NeedDistances: true, Search: listSearch(idOf, &depths, tc.lists...)}}
		if tc.filter != "" {
			params.Filter = query.MustParseCondition(tc.filter)
		}
		plan := BuildPlan(params)
		_, docId, _, err := plan.Root.Next()
		require.NoError(t, err)
		require.Equal(t, idOf(0), docId)
		require.NoError(t, wtx.Delete(ns, idOf(3)))
		require.NoError(t, wtx.Put(ns, idOf(6), anyenc.MustParseJson(`{"id":6,"p":1}`).MarshalTo(nil)))
		assert.Equal(t, tc.wants, append([]int{0}, planIds(t, plan)...), tc.name)
	}
}

// The selected documents are read again as they are yielded: the cancel ends
// that too.
func TestVectorIter_WidenedReadCancelled(t *testing.T) {
	const n = 3 * lookupsPerPoll
	rtx, ns, idOf := vectorTestDB(t, n)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	spec := (&widenSearch{n: n}).spec(idOf, n, 4, 2*n)
	spec.NeedDistances = true
	plan := BuildPlan(&PlanParams{Ctx: ctx, Tx: rtx, DataNs: ns, Buf: syncpool.NewSyncPool(0).GetDocBuf(),
		Filter: query.MustParseCondition(`{"id":{"$gte":0}}`), Vector: spec})
	defer plan.Close()
	_, docId, _, err := plan.Root.Next()
	require.NoError(t, err)
	require.NotNil(t, docId)
	cancel()
	rows := 1
	for ; err == nil && docId != nil; rows++ {
		_, docId, _, err = plan.Root.Next()
	}
	require.ErrorIs(t, err, context.Canceled)
	assert.LessOrEqual(t, rows, lookupsPerPoll+1)
}

func TestVectorIter_WidenCancelled(t *testing.T) {
	rtx, ns, idOf := vectorTestDB(t, 300)
	buf := syncpool.NewSyncPool(0).GetDocBuf()
	ctx, cancel := context.WithCancel(context.Background())
	w := &widenSearch{n: 300, onWide: cancel}
	plan := BuildPlan(&PlanParams{Ctx: ctx, Tx: rtx, DataNs: ns, Buf: buf,
		Filter: query.MustParseCondition(`{"id":-1}`), Vector: w.spec(idOf, 3, 4, 1000)})
	defer plan.Close()
	_, _, _, err := plan.Root.Next()
	require.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, []int{4, 16}, w.depths, "no search follows the cancel")
}

// TestVectorIter_String pins the explain fragment (k and ef are the two
// numbers a human needs to reason about an ANN result).
func TestVectorIter_String(t *testing.T) {
	it := &VectorIter{Spec: &VectorQuerySpec{K: 10, Ef: 100}}
	assert.Equal(t, "KnnSearch(k=10,ef=100)", it.String())
	assert.Equal(t, "KnnSearch(k=10,ef=100)", fmt.Sprintf("%s", it))
	it.Spec.MaxEf = 1000
	assert.Equal(t, "KnnSearch(k=10,ef=100)", it.String(), "nothing to widen for")
	it.Filter = query.MustParseCondition(`{"a":1}`)
	assert.Equal(t, "KnnSearch(k=10,ef=100..1000) -> Filter", it.String())
}
