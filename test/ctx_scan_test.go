package test

import (
	"context"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-store/v2/query"
	"github.com/anyproto/any-store/v2/syncpool"
)

// A running find, count, update or delete polls its context: the btree
// cursor once per leaf it leaves, the namespace count once per page. A
// trippingCtx fails on its n-th poll, which makes these tests deterministic:
// n is past the entry checks, so the scan is under way when it trips.

type trippingCtx struct {
	context.Context
	after int32
	polls atomic.Int32
	done  chan struct{}
	once  sync.Once
}

func newTrippingCtx(parent context.Context, after int32) *trippingCtx {
	return &trippingCtx{Context: parent, after: after, done: make(chan struct{})}
}

func (c *trippingCtx) tripped() bool { return c.polls.Load() >= c.after }

func (c *trippingCtx) Err() error {
	if c.polls.Add(1) >= c.after {
		c.once.Do(func() { close(c.done) })
		return context.Canceled
	}
	return c.Context.Err()
}

func (c *trippingCtx) Done() <-chan struct{} { return c.done }

const scanDocs = 30000

// newScanFixture is a one-slot DB with a collection large enough for a scan
// to cross many leaves.
func newScanFixture(t *testing.T) (*fixture, anystore.Collection) {
	t.Helper()
	fx := newFixture(t, &anystore.Config{ReadConcurrency: 1})
	coll, err := fx.CreateCollection(ctx, "scan")
	require.NoError(t, err)
	docs := make([]*anyenc.Value, 0, scanDocs)
	for i := 0; i < scanDocs; i++ {
		docs = append(docs, anyenc.MustParseJson(fmt.Sprintf(`{"id":%d,"a":%d,"b":"x"}`, i, i%100)))
	}
	require.NoError(t, coll.Insert(ctx, docs...))
	return fx, coll
}

// slotFree asserts the only reader slot, the cancelled scan's, is free again.
func slotFree(t *testing.T, fx *fixture) {
	t.Helper()
	tx, err := fx.ReadTx(shortCtx(t))
	require.NoError(t, err, "the reader slot of the cancelled scan must be free")
	require.NoError(t, tx.Commit())
}

// walRestarts asserts a TRUNCATE checkpoint empties the WAL: no read mark of
// the cancelled scan pins it.
func walRestarts(t *testing.T, fx *fixture) {
	t.Helper()
	if fx.tmpDir == "" {
		return
	}
	require.NoError(t, fx.Flush(ctx, 0, anystore.FlushModeCheckpointTruncate))
	st, err := os.Stat(filepath.Join(fx.tmpDir, "any-store-test.db-wal"))
	require.NoError(t, err)
	require.Zero(t, st.Size(), "the WAL must be empty after the truncate checkpoint")
}

func TestCtxScan_FullScanNothingMatches(t *testing.T) {
	fx, coll := newScanFixture(t)
	tc := newTrippingCtx(ctx, 4)
	it, err := coll.Find(`{"b": "nope"}`).Iter(tc)
	require.NoError(t, err)
	require.False(t, it.Next())
	require.ErrorIs(t, it.Err(), context.Canceled)
	require.True(t, tc.tripped())
	require.NoError(t, it.Close())
	slotFree(t, fx)
	walRestarts(t, fx)
}

func TestCtxScan_SortCollects(t *testing.T) {
	fx, coll := newScanFixture(t)
	tc := newTrippingCtx(ctx, 4)
	it, err := coll.Find(nil).Sort("-a").Iter(tc)
	require.NoError(t, err)
	require.False(t, it.Next())
	require.ErrorIs(t, it.Err(), context.Canceled)
	require.NoError(t, it.Close())
	slotFree(t, fx)
}

// A group-wise sort collects one group of its index scan at a time, so the
// scan's polling ends it between groups: the groups collected before the
// poll trips are yielded.
func TestCtxScan_GroupSortPolls(t *testing.T) {
	fx, coll := newScanFixture(t)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Name: "a", Fields: []string{"a"}}))
	mk := func() anystore.Query {
		return coll.Find(nil).Sort("a", "-id").Limit(scanDocs / 2).
			IndexHint(anystore.IndexHint{IndexName: "a", Boost: 1_000_000})
	}
	// The plan's own reads of the index poll the context first.
	planned := newTrippingCtx(ctx, math.MaxInt32)
	_, err := mk().Explain(planned)
	require.NoError(t, err)
	tc := newTrippingCtx(ctx, planned.polls.Load()+8)
	it, err := mk().Iter(tc)
	require.NoError(t, err)
	require.Contains(t, fmt.Sprint(it), "IndexScan(a)")
	require.Contains(t, fmt.Sprint(it), ",group)")
	n := 0
	for it.Next() {
		n++
	}
	require.ErrorIs(t, it.Err(), context.Canceled)
	require.Positive(t, n, "the groups read before the poll trips are yielded")
	require.Zero(t, n%(scanDocs/100), "whole groups only")
	require.Less(t, n, scanDocs/2)
	require.NoError(t, it.Close())
	slotFree(t, fx)
}

// Explain reads the indexes of the plans it prices, a group-wise candidate's
// under a LIMIT among them: a context that ends at any of its polls ends it.
func TestCtxScan_ExplainEnds(t *testing.T) {
	_, coll := newScanFixture(t)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Name: "a", Fields: []string{"a"}}))
	mk := func() anystore.Query { return coll.Find(nil).Sort("a", "-id").Limit(10) }
	whole := newTrippingCtx(ctx, math.MaxInt32)
	ex, err := mk().Explain(whole)
	require.NoError(t, err)
	require.Contains(t, ex.Plan, ",group)")
	polls := whole.polls.Load()
	require.Greater(t, polls, int32(2))
	for after := int32(1); after <= polls; after++ {
		_, err := mk().Explain(newTrippingCtx(ctx, after))
		require.ErrorIs(t, err, context.Canceled, "tripped at poll %d of %d", after, polls)
	}
}

func TestCtxScan_Count(t *testing.T) {
	fx, coll := newScanFixture(t)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Name: "a", Fields: []string{"a"}}))
	for name, q := range map[string]anystore.Query{
		"filterless": coll.Find(nil),
		"filtered":   coll.Find(`{"b": "nope"}`),
		"index":      coll.Find(`{"a": {"$gte": 0}}`).IndexHint(anystore.IndexHint{IndexName: "a", Boost: 1_000_000}),
	} {
		t.Run(name, func(t *testing.T) {
			tc := newTrippingCtx(ctx, 4)
			_, err := q.Count(tc)
			require.ErrorIs(t, err, context.Canceled)
			require.True(t, tc.tripped())
			slotFree(t, fx)
		})
	}
}

func TestCtxScan_OffsetSkip(t *testing.T) {
	fx, coll := newScanFixture(t)
	tc := newTrippingCtx(ctx, 4)
	it, err := coll.Find(nil).Offset(scanDocs - 10).Limit(1).Iter(tc)
	require.NoError(t, err)
	require.False(t, it.Next())
	require.ErrorIs(t, it.Err(), context.Canceled)
	require.NoError(t, it.Close())
	slotFree(t, fx)
}

func TestCtxScan_UpdateScanRollsBack(t *testing.T) {
	fx, coll := newScanFixture(t)
	tc := newTrippingCtx(ctx, 4)
	_, err := coll.Find(`{"b": "x"}`).Update(tc, `{"$set": {"c": 1}}`)
	require.ErrorIs(t, err, context.Canceled)
	n, err := coll.Find(`{"c": 1}`).Count(ctx)
	require.NoError(t, err)
	require.Zero(t, n)
	// The writer lock is free.
	require.NoError(t, coll.Insert(shortCtx(t), anyenc.MustParseJson(`{"id": -1}`)))
	_ = fx
}

func TestCtxScan_UpdateMutationLoopPolls(t *testing.T) {
	_, coll := newScanFixture(t)
	cctx, cancel := context.WithCancel(ctx)
	defer cancel()
	calls := 0
	mod := query.ModifyFunc(func(a *anyenc.Arena, v *anyenc.Value) (*anyenc.Value, bool, error) {
		calls++
		if calls == 5 {
			cancel() // the scan is over; the mutation loop polls every 1024 ids
		}
		v.Set("c", a.NewNumberInt(1))
		return v, true, nil
	})
	_, err := coll.Find(nil).Update(cctx, mod)
	require.ErrorIs(t, err, context.Canceled)
	require.Less(t, calls, scanDocs)
	n, err := coll.Find(`{"c": 1}`).Count(ctx)
	require.NoError(t, err)
	require.Zero(t, n, "the mutations before the ctx ended are rolled back")
}

func TestCtxScan_DeleteInUserTxRollsBackSavepoint(t *testing.T) {
	fx, coll := newScanFixture(t)
	tx, err := fx.WriteTx(ctx)
	require.NoError(t, err)
	tc := newTrippingCtx(tx.Context(), 4)
	_, err = coll.Find(nil).Delete(tc)
	require.ErrorIs(t, err, context.Canceled)
	// The transaction stays open and usable.
	n, err := coll.Find(nil).Count(tx.Context())
	require.NoError(t, err)
	require.Equal(t, scanDocs, n)
	require.NoError(t, coll.Insert(tx.Context(), anyenc.MustParseJson(`{"id": -1}`)))
	require.NoError(t, tx.Commit())
	n, err = coll.Find(nil).Count(ctx)
	require.NoError(t, err)
	require.Equal(t, scanDocs+1, n)
}

func TestCtxScan_PreCancelledInTx(t *testing.T) {
	fx, coll := newScanFixture(t)
	tx, err := fx.ReadTx(ctx)
	require.NoError(t, err)
	cancelled, cancel := context.WithCancel(tx.Context())
	cancel()
	_, err = coll.Find(nil).Iter(cancelled)
	require.ErrorIs(t, err, context.Canceled)
	_, err = coll.Find(nil).Count(cancelled)
	require.ErrorIs(t, err, context.Canceled)
	n, err := coll.Find(nil).Count(tx.Context())
	require.NoError(t, err)
	require.Equal(t, scanDocs, n)
	require.NoError(t, tx.Commit())
}

func TestCtxScan_AggregatePushedDownMatch(t *testing.T) {
	fx, coll := newScanFixture(t)
	tc := newTrippingCtx(ctx, 4)
	// The $match is pushed into the find: no row reaches the stages, whose
	// own polling counts consumed rows, so the scan's polling has to end it.
	it, err := coll.Aggregate(`[{"$match": {"b": "nope"}}, {"$count": "n"}]`).Iter(tc)
	require.NoError(t, err)
	require.False(t, it.Next())
	require.ErrorIs(t, it.Err(), context.Canceled)
	require.NoError(t, it.Close())
	slotFree(t, fx)
}

func TestCtxScan_ReverseScan(t *testing.T) {
	fx, coll := newScanFixture(t)
	tc := newTrippingCtx(ctx, 4)
	it, err := coll.Find(nil).Sort("-id").Iter(tc) // primary-key order reversed: a reverse scan
	require.NoError(t, err)
	n := 0
	for it.Next() {
		n++
	}
	require.ErrorIs(t, it.Err(), context.Canceled)
	require.Positive(t, n, "the first leaves are yielded before the poll trips")
	require.Less(t, n, scanDocs)
	require.NoError(t, it.Close())
	slotFree(t, fx)
}

func TestCtxScan_IndexCountBoundedEnd(t *testing.T) {
	fx, coll := newScanFixture(t)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Name: "a", Fields: []string{"a"}}))
	tc := newTrippingCtx(ctx, 4)
	_, err := coll.Find(`{"a": {"$gte": 0, "$lte": 90}}`).
		IndexHint(anystore.IndexHint{IndexName: "a", Boost: 1_000_000}).Count(tc)
	require.ErrorIs(t, err, context.Canceled)
	slotFree(t, fx)
}

func TestCtxScan_ExplainCountWalk(t *testing.T) {
	_, coll := newScanFixture(t)
	// No index, so Explain's document count walks the namespace, polling
	// once per page.
	tc := newTrippingCtx(ctx, 3)
	_, err := coll.Find(`{"b": "nope"}`).Explain(tc)
	require.ErrorIs(t, err, context.Canceled)
	require.True(t, tc.tripped())
}

func TestCtxScan_TxContextEndedBeginsNothing(t *testing.T) {
	fx, coll := newScanFixture(t)
	bctx, cancel := context.WithCancel(ctx)
	tx, err := fx.WriteTx(bctx)
	require.NoError(t, err)
	require.NoError(t, coll.Insert(tx.Context(), anyenc.MustParseJson(`{"id": -1}`)))
	cancel()
	// Every operation run with the transaction's context begins nothing.
	require.ErrorIs(t, coll.Insert(tx.Context(), anyenc.MustParseJson(`{"id": -2}`)), context.Canceled)
	_, err = coll.FindId(tx.Context(), -1)
	require.ErrorIs(t, err, context.Canceled)
	_, err = coll.Find(nil).Count(tx.Context())
	require.ErrorIs(t, err, context.Canceled)
	_, err = fx.WriteTx(tx.Context())
	require.ErrorIs(t, err, context.Canceled, "a savepoint begins nothing either")
	// The transaction stays open: Commit does not consult the context.
	require.NoError(t, tx.Commit())
	n, err := coll.Find(`{"id": -1}`).Count(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, n)
}

// A context that ends a read the plan makes of an index ends the verb with
// its error. The plan priced without that read is not run: a bounded write
// writes nothing.
func TestCtxScan_PlanReadEnds(t *testing.T) {
	// Small groups: the plan's one row is read without another poll, so
	// only the plan's own polls end the call.
	const docs = 400
	fx := newFixture(t, &anystore.Config{ReadConcurrency: 1})
	coll, err := fx.CreateCollection(ctx, "planread")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Name: "a", Fields: []string{"a"}}))
	vals := make([]*anyenc.Value, 0, docs)
	for i := range docs {
		vals = append(vals, anyenc.MustParseJson(fmt.Sprintf(`{"id":%d,"a":%d}`, i, i/2)))
	}
	require.NoError(t, coll.Insert(ctx, vals...))
	mk := func() anystore.Query { return coll.Find(nil).Sort("a", "-id").Limit(1) }
	ex, err := mk().Explain(ctx)
	require.NoError(t, err)
	require.Contains(t, ex.Plan, ",group)")
	count := func(filter any) int {
		n, err := coll.Find(filter).Count(ctx)
		require.NoError(t, err)
		return n
	}

	for _, verb := range []struct {
		name string
		run  func(c context.Context) error
		// did checks what the one run that was not cancelled did, after
		// every cancelled one.
		did func()
	}{
		{"iter", func(c context.Context) error {
			it, err := mk().Iter(c)
			if err != nil {
				return err
			}
			for it.Next() {
			}
			err = it.Err()
			_ = it.Close()
			return err
		}, func() {}},
		{"update", func(c context.Context) error {
			_, err := mk().Update(c, `{"$inc":{"c":1}}`)
			return err
		}, func() {
			require.Equal(t, 1, count(`{"c":1}`))
			require.Equal(t, 0, count(`{"c":{"$gt":1}}`))
		}},
		{"delete", func(c context.Context) error {
			_, err := mk().Delete(c)
			return err
		}, func() {
			require.Equal(t, docs-1, count(nil))
		}},
	} {
		whole := newTrippingCtx(ctx, math.MaxInt32)
		require.NoError(t, verb.run(whole), verb.name)
		polls := whole.polls.Load()
		require.Greater(t, polls, int32(2), verb.name)
		for after := int32(1); after <= polls; after++ {
			require.ErrorIs(t, verb.run(newTrippingCtx(ctx, after)), context.Canceled, "%s tripped at poll %d of %d", verb.name, after, polls)
		}
		verb.did()
	}
}

// endsOnMatch is a filter that ends a context at its n-th match.
type endsOnMatch struct {
	query.Filter
	cancel context.CancelFunc
	left   *int
}

func (f endsOnMatch) Ok(v *anyenc.Value, buf *syncpool.DocBuffer) bool {
	ok := f.Filter.Ok(v, buf)
	if ok {
		if *f.left--; *f.left == 0 {
			f.cancel()
		}
	}
	return ok
}

// A write reads its rows, then changes them. A context that ended while it
// read changes nothing, also when it ended at the last row: a plan that reads
// a few rows polls its context nowhere after its start. Each case ends its
// read before the scan leaves a page, where it would poll.
func TestCtxScan_WriteEndsAfterItsRead(t *testing.T) {
	fx, coll := newScanFixture(t)
	const limit = 3
	verbs := []struct {
		name  string
		write func(context.Context, anystore.Query) (anystore.ModifyResult, error)
	}{
		{"update", func(ctx context.Context, q anystore.Query) (anystore.ModifyResult, error) {
			return q.Update(ctx, `{"$set":{"changed":true}}`)
		}},
		{"delete", func(ctx context.Context, q anystore.Query) (anystore.ModifyResult, error) {
			return q.Delete(ctx)
		}},
	}
	// check runs the write with a context that ends at the limit's last row.
	check := func(t *testing.T, parent context.Context, filter string, sort []any, write func(context.Context, anystore.Query) (anystore.ModifyResult, error)) {
		count := func(filter any) int {
			n, err := coll.Find(filter).Count(parent)
			require.NoError(t, err)
			return n
		}
		docs, changed := count(nil), count(`{"changed":true}`)
		cctx, cancel := context.WithCancel(parent)
		defer cancel()
		left := limit
		q := coll.Find(endsOnMatch{query.MustParseCondition(filter), cancel, &left}).Limit(limit)
		if sort != nil {
			q = q.Sort(sort...)
		}
		res, err := write(cctx, q)
		require.ErrorIs(t, err, context.Canceled)
		require.Zero(t, res)
		require.Zero(t, left, "the context ended at the last row")
		require.Equal(t, docs, count(nil))
		require.Equal(t, changed, count(`{"changed":true}`))
	}
	for _, tc := range []struct {
		name, filter string
		sort         []any
	}{
		{"rows side by side", `{"a":{"$gte":0}}`, nil},
		{"rows far apart", `{"a":7}`, nil},
		{"the last rows of the collection", `{"id":{"$gte":29997}}`, nil},
		{"sorted", `{"a":7}`, []any{"-id"}},
		{"sorted in memory", `{"id":{"$lt":3}}`, []any{"b"}},
	} {
		for _, verb := range verbs {
			t.Run(tc.name+"/"+verb.name, func(t *testing.T) {
				check(t, ctx, tc.filter, tc.sort, verb.write)
			})
		}
	}
	for _, verb := range verbs {
		t.Run("in a transaction/"+verb.name, func(t *testing.T) {
			tx, err := fx.WriteTx(ctx)
			require.NoError(t, err)
			defer func() { _ = tx.Rollback() }() // also when a check fails: Close waits for it
			_, err = coll.Find(`{"id":5}`).Update(tx.Context(), `{"$set":{"changed":true}}`)
			require.NoError(t, err)
			check(t, tx.Context(), `{"a":{"$gte":0}}`, nil, verb.write)
			// The transaction stays open and keeps what it wrote before.
			n, err := coll.Find(`{"changed":true}`).Count(tx.Context())
			require.NoError(t, err)
			require.Equal(t, 1, n)
		})
	}
	slotFree(t, fx)
}
