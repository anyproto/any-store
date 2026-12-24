package qplanner

import (
	"context"
	"fmt"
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
		{"until the index has no more", `{"id":{"$gte":299}}`, 3, 4, 1000, []int{4, 16, 64, 256, 1000}, []int{299}},
		{"until MaxEf", `{"id":{"$gte":98}}`, 3, 4, 100, []int{4, 16, 64, 100}, []int{98, 99}},
		{"nothing matches", `{"id":{"$gte":300}}`, 3, 4, 100, []int{4, 16, 64, 100}, nil},
		{"MaxEf at the first depth", `{"id":{"$gte":60}}`, 3, 4, 4, []int{4}, nil},
		{"no MaxEf", `{"id":{"$gte":60}}`, 3, 4, 0, []int{4}, nil},
		{"the depth grows from k", `{"id":{"$gte":60}}`, 30, 4, 1000, []int{4, 120}, seq(60, 90)},
		// Every farther candidate fails the filter's own distance bound.
		{"distance threshold", `{"_distance":{"$lt":2}}`, 3, 4, 1000, []int{4}, []int{0, 1}},
		{"distance range past the first search", `{"_distance":{"$gte":10,"$lte":11}}`, 3, 4, 1000, []int{4, 16}, []int{10, 11}},
		{"no distance matches", `{"$and":[{"_distance":{"$lt":2}},{"_distance":{"$gt":5}}]}`, 3, 4, 1000, []int{4}, nil},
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
	assert.Equal(t, "KnnSearch(k=10,ef=100..1000)", it.String())
}
