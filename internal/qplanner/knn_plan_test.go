package qplanner

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-store/v2/query"
	"github.com/anyproto/any-store/v2/syncpool"
)

// VectorScoreIter keeps its K nearest ids under the same 32-bit offsets.
func TestVectorScoreIter_RankedArenaLimit(t *testing.T) {
	a := &anyenc.Arena{}
	var hits []fakeHit
	for i := 0; i < 6; i++ {
		o := a.NewObject()
		o.Set("d", a.NewNumberInt(10-i)) // later ids are nearer
		id := fmt.Sprintf("id-%d", i)
		hits = append(hits, fakeHit{key: []byte(id), docId: []byte(id), doc: o})
	}
	const idLen = 4
	run := func(t *testing.T, k int) ([]string, error) {
		plan := &Plan{}
		it := &VectorScoreIter{
			Spec: &VectorQuerySpec{K: k, DistFromDoc: func(doc *anyenc.Value) (float32, bool) {
				return float32(doc.GetFloat64("d")), true
			}},
			Source: &fakeIter{plan: plan, hits: hits},
			Plan:   plan,
		}
		defer it.Close()
		if err := it.init(); err != nil {
			return nil, err
		}
		var got []string
		for _, c := range it.kept {
			got = append(got, string(it.arena[c.off:c.off+c.ln]))
		}
		return got, nil
	}

	t.Run("bounded: evictions pack the arena at the limit", func(t *testing.T) {
		setSortArenaLimit(t, 3*idLen)
		got, err := run(t, 3)
		require.NoError(t, err)
		assert.Equal(t, []string{"id-5", "id-4", "id-3"}, got)
	})
	t.Run("bounded: kept ids past the limit", func(t *testing.T) {
		setSortArenaLimit(t, 3*idLen-1)
		_, err := run(t, 3)
		require.ErrorIs(t, err, errRankedTooLarge)
	})
	t.Run("unbounded: kept ids past the limit", func(t *testing.T) {
		setSortArenaLimit(t, 6*idLen-1)
		_, err := run(t, 0)
		require.ErrorIs(t, err, errRankedTooLarge)
	})
}

// The driver is priced for the searches VectorIter runs to K documents that pass
// the filter, and estimated at the rows MaxEf lets through.
func TestKnnDriverPrice(t *testing.T) {
	for _, tc := range []struct {
		name                       string
		pass, total, k, ef, maxEf  int // pass documents of total have an id asked for
		searched, consumed, estRow float64
	}{
		{"the first search suffices", 10, 100, 1, 20, 1000, 20, 10, 1},
		{"one wider", 10, 100, 2, 10, 1000, 10 + 40, 20, 2},
		{"exactly the first depth", 220, 1200, 11, 60, 1000, 60, 60, 11}, // 11/(220/1200) is above 60
		{"the last one ends at the collection", 10, 100, 9, 10, 1000, 10 + 40 + 100, 90, 9},
		{"past MaxEf", 10, 100, 9, 10, 50, 10 + 40 + 100, 90, 5},
		{"fewer match than K", 10, 100, 30, 30, 1000, 30 + 100, 100, 10},
		{"below the least selectivity priced", 1, 1 << 16, 1, 1 << 16, 1 << 16, 1 << 16, 10000, 1},
	} {
		ids := make([]string, tc.pass)
		for i := range ids {
			ids[i] = fmt.Sprint(i)
		}
		filter := query.MustParseCondition(fmt.Sprintf(`{"id":{"$in":[%s]}}`, strings.Join(ids, ",")))
		plan := BuildPlan(&PlanParams{Buf: syncpool.NewSyncPool(0).GetDocBuf(), TotalDocs: tc.total,
			Filter: filter, IDBounds: filter.IndexBounds("id", nil),
			Vector: &VectorQuerySpec{Query: []float32{1}, K: tc.k, Ef: tc.ef, MaxEf: tc.maxEf,
				IndexName: "emb", SearchCostPerCand: 4}})
		require.Len(t, plan.Explain.Candidates, 1, tc.name)
		c := plan.Explain.Candidates[0]
		assert.InDelta(t, tc.searched*4+tc.consumed*(CostDocFetch+CostFilter), c.Cost, 1e-6, tc.name)
		assert.InDelta(t, tc.estRow, c.EstRows, 1e-6, tc.name)
	}
}
