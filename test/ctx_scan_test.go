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
	tc := newTrippingCtx(ctx, 8)
	it, err := coll.Find(nil).Sort("a", "-id").
		IndexHint(anystore.IndexHint{IndexName: "a", Boost: 1_000_000}).Iter(tc)
	require.NoError(t, err)
	require.Contains(t, fmt.Sprint(it), "IndexScan(a)")
	require.Contains(t, fmt.Sprint(it), "Sort(group)")
	n := 0
	for it.Next() {
		n++
	}
	require.ErrorIs(t, it.Err(), context.Canceled)
	require.Positive(t, n, "the groups read before the poll trips are yielded")
	require.Zero(t, n%(scanDocs/100), "whole groups only")
	require.Less(t, n, scanDocs)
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

// Inside a transaction a $text call begins by flushing the transaction's
// pending postings. A context that has ended there ends the call, as at any
// other poll: the plan that follows may read one row and poll nothing.
func TestCtxScan_TextFlushInTxEnds(t *testing.T) {
	const docs = 400
	fx := newFixture(t, &anystore.Config{ReadConcurrency: 1})
	coll, err := fx.CreateCollection(ctx, "textflush")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx,
		anystore.IndexInfo{Kind: anystore.IndexKindFulltext, Fields: []string{"body"}},
		anystore.IndexInfo{Name: "g", Fields: []string{"g"}, Unique: true}))
	vals := make([]*anyenc.Value, 0, docs)
	for i := range docs {
		vals = append(vals, anyenc.MustParseJson(fmt.Sprintf(`{"id":%d,"g":%d,"k":%d,"body":"alpha"}`, i, i, docs-i)))
	}
	require.NoError(t, coll.Insert(ctx, vals...))
	mk := func() anystore.Query { return coll.Find(`{"$text":{"$search":"alpha"}}`).Sort("g", "k").Limit(1) }

	for _, write := range []bool{true, false} {
		var txCtx context.Context
		var commit func() error
		if write {
			tx, err := fx.WriteTx(ctx)
			require.NoError(t, err)
			txCtx, commit = tx.Context(), tx.Commit
		} else {
			tx, err := fx.ReadTx(ctx)
			require.NoError(t, err)
			txCtx, commit = tx.Context(), tx.Commit
		}
		verbs := []struct {
			name string
			run  func(c context.Context) error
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
			}},
			{"count", func(c context.Context) error {
				_, err := mk().Count(c)
				return err
			}},
		}
		if write {
			verbs = append(verbs, struct {
				name string
				run  func(c context.Context) error
			}{"update", func(c context.Context) error {
				_, err := mk().Update(c, `{"$inc":{"c":1}}`)
				return err
			}})
		}
		for _, verb := range verbs {
			whole := newTrippingCtx(txCtx, math.MaxInt32)
			require.NoError(t, verb.run(whole), "write=%v %s", write, verb.name)
			polls := whole.polls.Load()
			for after := int32(1); after <= polls; after++ {
				require.ErrorIs(t, verb.run(newTrippingCtx(txCtx, after)), context.Canceled,
					"write=%v %s tripped at poll %d of %d", write, verb.name, after, polls)
			}
		}
		require.NoError(t, commit())
	}
	// The one update that was not cancelled.
	n, err := coll.Find(`{"c":1}`).Count(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	n, err = coll.Find(`{"c":{"$gt":1}}`).Count(ctx)
	require.NoError(t, err)
	require.Zero(t, n)
}

// endsOnOk is a filter of the caller's own: it ends a context the first time
// it is asked, and matches every row.
type endsOnOk struct{ cancel context.CancelFunc }

func (f endsOnOk) Ok(*anyenc.Value, *syncpool.DocBuffer) bool         { f.cancel(); return true }
func (f endsOnOk) IndexBounds(_ string, bs query.Bounds) query.Bounds { return bs }
func (f endsOnOk) String() string                                     { return "endsOnOk" }

// endsOnFields is a sorter of the caller's own: it ends a context the n-th
// time its fields are read.
type endsOnFields struct {
	cancel context.CancelFunc
	left   *int
}

func (s endsOnFields) Fields() []query.SortField {
	if *s.left--; *s.left == 0 {
		s.cancel()
	}
	return []query.SortField{{Field: "k", Path: []string{"k"}}}
}
func (s endsOnFields) AppendKey(k anyenc.Tuple, v *anyenc.Value) anyenc.Tuple {
	return k.Append(v.Get("k"))
}

// A write reads its rows, then changes them. A context that ended while it
// read begins no change, however few rows the plan read: a plan that reads
// the limit's rows polls its context nowhere after its start.
func TestCtxScan_WriteEndsAfterItsRead(t *testing.T) {
	const n = 1200
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "writeends")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx,
		anystore.IndexInfo{Fields: []string{"g"}},
		anystore.IndexInfo{Kind: anystore.IndexKindFulltext, Fields: []string{"body"}}))
	for start := 0; start < n; start += 400 {
		var vals []*anyenc.Value
		for i := start; i < start+400; i++ {
			vals = append(vals, anyenc.MustParseJson(fmt.Sprintf(`{"id":"d%04d","g":%d,"k":%d,"c":0,"body":"alpha"}`, i, i/2, n-i)))
		}
		require.NoError(t, coll.Insert(ctx, vals...))
	}
	unchanged := func(name string) {
		t.Helper()
		count, err := coll.Find(nil).Count(ctx)
		require.NoError(t, err, name)
		require.Equal(t, n, count, name)
		count, err = coll.Find(`{"c":{"$gt":0}}`).Count(ctx)
		require.NoError(t, err, name)
		require.Zero(t, count, name)
	}
	for _, sort := range [][]any{{"g"}, {"g", "k"}} {
		for _, update := range []bool{true, false} {
			name := fmt.Sprintf("sort=%v update=%v", sort, update)
			cctx, cancel := context.WithCancel(ctx)
			q := coll.Find(endsOnOk{cancel}).Sort(sort...).Limit(1)
			if update {
				_, err = q.Update(cctx, `{"$inc":{"c":1}}`)
			} else {
				_, err = q.Delete(cctx)
			}
			cancel()
			require.ErrorIs(t, err, context.Canceled, name)
			unchanged(name)
		}
	}
	// And one that ended while the write changed its rows keeps none of the
	// changes: a modifier ends it at the last row.
	for _, sort := range [][]any{{"g"}, {"g", "k"}} {
		cctx, cancel := context.WithCancel(ctx)
		_, err = coll.Find(nil).Sort(sort...).Limit(1).Update(cctx, query.ModifyFunc(
			func(a *anyenc.Arena, v *anyenc.Value) (*anyenc.Value, bool, error) {
				cancel()
				v.Set("c", a.NewNumberInt(1))
				return v, true, nil
			}))
		cancel()
		require.ErrorIs(t, err, context.Canceled, "%v", sort)
		unchanged(fmt.Sprintf("modifier, sort=%v", sort))
	}
	// A $text write, its context ended at any read of its sort's fields.
	for at := 1; at <= 8; at++ {
		name := fmt.Sprintf("fields read %d", at)
		cctx, cancel := context.WithCancel(ctx)
		left := at
		_, err = coll.Find(`{"$text":{"$search":"alpha"}}`).Sort(endsOnFields{cancel, &left}).Limit(1).Delete(cctx)
		ended := cctx.Err() != nil
		cancel()
		if !ended {
			// The write read its fields fewer times, and deleted its row.
			require.NoError(t, err, name)
			require.Greater(t, at, 1, name)
			break
		}
		require.ErrorIs(t, err, context.Canceled, name)
		unchanged(name)
	}
}
