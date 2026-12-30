package anystore

import (
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-store/v2/internal/pipeperf"
)

func TestIterator_Doc(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(t, err)
	docs := []*anyenc.Value{anyenc.MustParseJson(`{"id":1,"a":"a"}`), anyenc.MustParseJson(`{"id":2,"a":"b"}`), anyenc.MustParseJson(`{"id":3,"a":"c"}`)}
	require.NoError(t, coll.Insert(ctx, docs...))
	t.Run("error", func(t *testing.T) {
		iter, err := coll.Find("not valid").Iter(ctx)
		assert.Error(t, err)
		assert.Nil(t, iter)
	})
	t.Run("ok", func(t *testing.T) {
		iter, err := coll.Find(nil).Sort("id").Iter(ctx)
		require.NoError(t, err)
		var d Doc
		var i int
		for iter.Next() {
			d, err = iter.Doc()
			require.NoError(t, err)
			assert.Equal(t, docs[i].String(), d.Value().String())
			i++
		}
		require.NoError(t, iter.Err())
		require.NoError(t, iter.Close())
	})
}

// --- Coverage tests from iterator_lifecycle_coverage_test.go ---

// TestIterator_Coverage_DoubleCloseNoPanic verifies that calling Close() twice
// on a live query iterator does not panic or double-release the underlying
// resources. The concrete plan iterator (e.g. FullScanIter) is expected to be
// idempotent by construction — it nil-checks its cursor before releasing.
// The public Iterator wrapper additionally surfaces ErrIterClosed on the
// second call.
//
// Gap item 69: double Close() on an iterator.
func TestIterator_Coverage_DoubleCloseNoPanic(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(t, err)
	require.NoError(t, coll.Insert(ctx,
		anyenc.MustParseJson(`{"id":1,"a":"x"}`),
		anyenc.MustParseJson(`{"id":2,"a":"y"}`),
	))

	// coll.Find(nil) routes through FullScanIter.
	iter, err := coll.Find(nil).Iter(ctx)
	require.NoError(t, err)

	// Drive the iterator to open the underlying cursor before Close.
	require.True(t, iter.Next(), "expected at least one doc")

	var firstErr, secondErr error
	assert.NotPanics(t, func() {
		firstErr = iter.Close()
	}, "first Close must not panic")
	assert.NotPanics(t, func() {
		secondErr = iter.Close()
	}, "second Close must not panic")

	assert.NoError(t, firstErr, "first Close should succeed")
	assert.ErrorIs(t, secondErr, ErrIterClosed,
		"second Close must be a no-op returning ErrIterClosed (idempotent semantics at the public layer)")
}

// TestIterator_String covers planIterator.String at iterator.go:144-146.
// It must return the underlying plan's String() output so Explain-style
// introspection works.
func TestIterator_String(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "iter_string")
	require.NoError(t, err)
	require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":1}`)))

	it, err := coll.Find(nil).Iter(ctx)
	require.NoError(t, err)
	defer it.Close()

	pi, ok := it.(*planIterator)
	require.True(t, ok, "public Iterator should be a *planIterator")

	s := pi.String()
	assert.Equal(t, pi.plan.String(), s,
		"planIterator.String must return plan.String() verbatim (no wrapping/composition)")
}

// TestIterator_Err_ReturnsEOF: the end of an iteration is the plan returning
// no document and no error, so an io.EOF the plan returned is an error (a
// short page read wraps it) and Err returns it as it is.
func TestIterator_Err_ReturnsEOF(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "iter_eof")
	require.NoError(t, err)

	it, err := coll.Find(nil).Iter(ctx)
	require.NoError(t, err)
	defer it.Close()

	// An iteration that reaches its end has no error.
	assert.False(t, it.Next())
	assert.NoError(t, it.Err())

	pi, ok := it.(*planIterator)
	require.True(t, ok)

	pi.err = io.EOF
	assert.ErrorIs(t, it.Err(), io.EOF)

	pi.err = fmt.Errorf("short page read: %w", io.EOF)
	assert.ErrorIs(t, it.Err(), io.EOF)

	pi.err = errors.New("other-error")
	assert.EqualError(t, it.Err(), "other-error")
}

// TestIterator_NextAfterClose pins iterator.go:43-45 — once Close() has set
// pi.closed, subsequent Next() calls return false without advancing the plan.
func TestIterator_NextAfterClose(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "iter_next_close")
	require.NoError(t, err)
	// Insert ≥2 docs so post-Close Next()==false can't be explained by
	// accidental cursor exhaustion (only 1 doc would be ambiguous).
	require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":1}`)))
	require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":2}`)))

	it, err := coll.Find(nil).Iter(ctx)
	require.NoError(t, err)
	// First Next should see a doc.
	assert.True(t, it.Next())
	require.NoError(t, it.Close())
	// After Close, Next must report done.
	assert.False(t, it.Next(), "Next after Close must return false")
	// And no use-after-close error should leak through pi.err.
	pi, ok := it.(*planIterator)
	require.True(t, ok)
	assert.Nil(t, pi.err, "post-Close Next must not set pi.err")
}

// TestIterator_NextAfterError pins iterator.go:43-45 — a sticky pi.err
// short-circuits subsequent Next calls.
func TestIterator_NextAfterError(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "iter_next_err")
	require.NoError(t, err)
	require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":1}`)))

	it, err := coll.Find(nil).Iter(ctx)
	require.NoError(t, err)
	defer it.Close()

	pi, ok := it.(*planIterator)
	require.True(t, ok)
	// Simulate a transient error mid-iteration.
	pi.err = errors.New("injected")
	assert.False(t, it.Next(), "Next with sticky err must return false")
	assert.Equal(t, "injected", it.Err().Error())
}

// TestIterator_Doc_PerfCountersPath enables the pipeline perf counters and
// exercises Doc()'s perf-guarded branches (iterator.go:63-65, 71-73, 77-78,
// 84-86, 90-91, 99-100, 104-105). Uses the same fallback trick as
// TestIterator_Doc_FallbackPath to also cover the fallback perf sections.
func TestIterator_Doc_PerfCountersPath(t *testing.T) {
	pipeperf.Enable(true)
	defer pipeperf.Enable(false)
	pipeperf.Reset()

	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "iter_perf")
	require.NoError(t, err)
	require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":1,"a":"x"}`)))

	it, err := coll.Find(nil).Iter(ctx)
	require.NoError(t, err)
	defer it.Close()
	require.True(t, it.Next())
	// First call hits the DocParsed branch (perf: docCalls++, docParsedHits++).
	_, err = it.Doc()
	require.NoError(t, err)

	// Second call with fallback path (perf: docCalls++, docFallbacks++,
	// docFallbackSeekNs++, docFallbackParseNs++).
	pi := it.(*planIterator)
	parsed := pi.plan.DocParsed
	require.NotNil(t, parsed)
	reconstructed, err := newItem(parsed)
	require.NoError(t, err)
	pi.docId = reconstructed.appendId(pi.docId[:0])
	pi.plan.DocParsed = nil
	_, err = it.Doc()
	require.NoError(t, err)

	// Verify the perf counters actually recorded our calls — exactly two
	// Doc() invocations, one hit, one fallback. Tight equality so a
	// reimplementation that double-counted would fail.
	snap := pipeperf.Snapshot()
	assert.Equal(t, uint64(2), snap.DocCalls)
	assert.Equal(t, uint64(1), snap.DocParsedHits)
	assert.Equal(t, uint64(1), snap.DocFallbacks)
	// The fallback path must fire both timing branches (iterator.go:84-86
	// seek timing and 99-101 parse timing). One call can take less than a tick
	// of the clock: more of them until both have counted.
	for start := time.Now(); snap.DocFallbackSeekNs == 0 || snap.DocFallbackParseNs == 0; snap = pipeperf.Snapshot() {
		require.Less(t, time.Since(start), 10*time.Second, "a timing branch did not fire: %+v", snap)
		pi.plan.DocParsed = nil
		_, err = it.Doc()
		require.NoError(t, err)
	}
}

// TestIterator_Doc_ErrorPropagates pins iterator.go:67-69 — when pi.err is
// a non-EOF error, Doc() returns it immediately without attempting fetch.
func TestIterator_Doc_ErrorPropagates(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "iter_doc_err")
	require.NoError(t, err)
	require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":1}`)))

	it, err := coll.Find(nil).Iter(ctx)
	require.NoError(t, err)
	defer it.Close()

	pi := it.(*planIterator)
	pi.err = errors.New("boom")

	_, err = it.Doc()
	require.Error(t, err)
	assert.Equal(t, "boom", err.Error())
}

// TestIterator_Doc_Fallback_SeekErr pins the Doc fallback: a docId the data
// namespace does not hold — a document deleted since the plan collected it —
// makes Doc fail with ErrDocNotFound.
func TestIterator_Doc_Fallback_SeekErr(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "iter_doc_seek_err")
	require.NoError(t, err)
	require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":1}`)))

	it, err := coll.Find(nil).Iter(ctx)
	require.NoError(t, err)
	defer it.Close()

	pi := it.(*planIterator)
	require.True(t, it.Next())
	// Force fallback with a docId that does NOT exist in the data namespace.
	pi.docId = append(pi.docId[:0], "nonexistent-doc-id"...)
	pi.plan.DocParsed = nil

	_, err = it.Doc()
	require.ErrorIs(t, err, ErrDocNotFound,
		"fallback with a missing docId reports ErrDocNotFound")
}

// TestIterator_Doc_FallbackPath forces the Doc() fallback branch
// (iterator.go:76-109) by clearing plan.DocParsed after Next() and ensuring
// pi.docId is populated. This simulates a plan whose upstream iterator does
// not set DocParsed — the fallback re-reads the document from data via
// pi.docId.
func TestIterator_Doc_FallbackPath(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "iter_doc_fallback")
	require.NoError(t, err)
	require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":1,"a":"hello"}`)))

	it, err := coll.Find(nil).Iter(ctx)
	require.NoError(t, err)
	defer it.Close()

	_, ok := it.(*planIterator)
	require.True(t, ok)
	require.True(t, it.Next())

	// The normal plan path populates DocParsed, so Next skips the docId copy
	// at iterator.go:55-58. To exercise the fallback at 76-109 we must:
	//  (a) populate pi.docId to what we want to re-read,
	//  (b) clear plan.DocParsed.
	// This simulates a plan variant whose upstream does not set DocParsed.
	doc, err := it.Doc()
	require.NoError(t, err)
	parsedID := doc.Value().Get("id")
	require.NotNil(t, parsedID, "expected id from first Doc")

	// Manually populate docId and clear DocParsed to take the fallback.
	// Take the doc's id bytes via the item's internal idBuf — we reconstruct
	// by calling newItem on the parsed value and using its appendId.
	it2, err := coll.Find(nil).Iter(ctx)
	require.NoError(t, err)
	defer it2.Close()
	pi2 := it2.(*planIterator)
	require.True(t, it2.Next())
	// After Next, DocParsed is populated. Save it, clear it, and stash docId.
	parsed := pi2.plan.DocParsed
	require.NotNil(t, parsed)
	// newItem(parsed).appendId(nil) gives us the docId bytes used by the
	// data namespace.
	reconstructedItem, err := newItem(parsed)
	require.NoError(t, err)
	pi2.docId = reconstructedItem.appendId(pi2.docId[:0])
	pi2.plan.DocParsed = nil

	doc2, err := it2.Doc()
	require.NoError(t, err)
	assert.Equal(t, `{"id":1,"a":"hello"}`, doc2.Value().String(),
		"fallback must re-read the same document via docId")
}

// Doc of the document the iterator holds in memory is not a call on its
// transaction, so another goroutine can end the transaction while it runs,
// and the next write transaction then takes the ended one's storage handle
// from the pool and rewrites it. Doc must read nothing of that handle: run
// under -race.
func TestIterator_DocOfHeldDocumentWhileTxEnds(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(t, err)
	for i := 0; i < 10; i++ {
		require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(fmt.Sprintf(`{"id":%d,"a":1}`, i))))
	}
	for round := 0; round < 20; round++ {
		wtx, err := fx.WriteTx(ctx)
		require.NoError(t, err)
		it, err := coll.Find(`{"a":1}`).Iter(wtx.Context())
		require.NoError(t, err)
		require.True(t, it.Next())
		require.NotNil(t, it.(*planIterator).plan.DocParsed, "Doc does not take the held-document path")

		started, done := make(chan struct{}), make(chan struct{})
		go func() {
			defer close(done)
			for i := 0; ; i++ {
				if i == 10 {
					close(started)
				}
				if _, err := it.Doc(); err != nil {
					if i < 10 {
						close(started)
					}
					return
				}
			}
		}()
		<-started
		require.NoError(t, wtx.Commit())
		next, err := fx.WriteTx(ctx)
		require.NoError(t, err)
		<-done
		require.NoError(t, next.Rollback())
		_ = it.Close()
	}
}

func TestIterator_DocAfterClose(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(t, err)
	require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":1}`)))
	iter, err := coll.Find(nil).Iter(ctx)
	require.NoError(t, err)
	require.True(t, iter.Next())
	require.NoError(t, iter.Close())
	_, err = iter.Doc()
	assert.ErrorIs(t, err, ErrIterClosed)
}

func TestAggIterator_DocAfterClose(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(t, err)
	require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":1,"g":1}`)))
	iter, err := coll.Aggregate(`[{"$group":{"_id":"$g","n":{"$sum":1}}}]`).Iter(ctx)
	require.NoError(t, err)
	require.True(t, iter.Next())
	require.NoError(t, iter.Close())
	_, err = iter.Doc()
	assert.ErrorIs(t, err, ErrIterClosed)
}

// Doc() after an in-memory sort re-seeks the data tree by id. A document that
// overflows keeps only part of a long id on the leaf page, and the exact seek
// has to compare the id reassembled from the overflow chain.
func TestIterator_DocAfterSortWithLongIds(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "docs")
	require.NoError(t, err)

	const n = 40
	rnd := rand.NewChaCha8([32]byte{1})
	ids := make([]string, n)
	for i := range n {
		ids[i] = fmt.Sprintf("%0600d", i)
		body := make([]byte, 900+i*150) // 1.2 to 9 KB once encoded, so every document overflows
		_, err := rnd.Read(body)
		require.NoError(t, err)
		doc := fmt.Sprintf(`{"id":%q,"v":%d,"body":%q}`, ids[i], i, base64.StdEncoding.EncodeToString(body))
		require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(doc)))
	}

	// The counters show that every Doc() took the re-seek path.
	pipeperf.Enable(true)
	t.Cleanup(func() { pipeperf.Enable(false) })
	pipeperf.Reset()

	iter, err := coll.Find(nil).Sort("-v").Iter(ctx)
	require.NoError(t, err)
	defer func() { _ = iter.Close() }()
	rows := 0
	for iter.Next() {
		doc, err := iter.Doc()
		require.NoError(t, err, "row %d", rows)
		assert.Equal(t, ids[n-1-rows], doc.Value().GetString("id"), "row %d", rows)
		rows++
	}
	require.NoError(t, iter.Err())
	assert.Equal(t, n, rows)
	assert.EqualValues(t, n, pipeperf.DocFallbacks.Load(), "Doc() re-seeks by id after an in-memory sort")
}

// After the last row there is no current document: neither the last one returned
// nor one the plan read and did not return.
func TestIterator_DocAfterEnd(t *testing.T) {
	coll, err := newFixture(t).CreateCollection(ctx, "docs")
	require.NoError(t, err)
	insertJSON(t, coll,
		`{"id":1,"v":[1,0],"n":1,"body":"red"}`,
		`{"id":2,"v":[2,0],"n":2,"body":"red"}`,
		`{"id":3,"v":[3,0],"n":3,"body":"blue"}`,
	)
	require.NoError(t, coll.CreateIndex(ctx, IndexInfo{Name: "vec", Kind: IndexKindVector,
		Vector: &VectorParams{Field: "v", Dim: 2, Metric: VectorL2, Mode: VectorModeBTree}}))
	require.NoError(t, coll.CreateIndex(ctx, IndexInfo{Kind: IndexKindFulltext, Fields: []string{"body"}}))
	pipeperf.Enable(true) // counts the lookups by id
	t.Cleanup(func() { pipeperf.Enable(false) })
	const knn = `"v":{"$knn":{"$query":[0,0],"$k":2}}`
	for _, tc := range []struct {
		name string
		q    Query
		rows int
	}{
		{"$knn, no match", coll.Find(`{` + knn + `,"n":9}`), 0},
		{"$knn, the last candidate rejected", coll.Find(`{` + knn + `,"n":1}`), 1},
		{"$knn, offset past the end", coll.Find(`{` + knn + `}`).Offset(2), 0},
		{"$knn, limit", coll.Find(`{` + knn + `}`).Limit(1), 1},
		{"$knn by exact distance, no match", coll.Find(`{` + knn + `,"id":1,"n":9}`), 0},
		{"full scan", coll.Find(`{"n":1}`), 1},
		{"limit", coll.Find(nil).Limit(1), 1},
		{"offset past the end", coll.Find(`{"n":1}`).Offset(5), 0},
		{"sort", coll.Find(nil).Sort("-n"), 3},
		{"$text", coll.Find(`{"$text":{"$search":"red"}}`).Limit(1), 1},
	} {
		iter, err := tc.q.Iter(ctx)
		require.NoError(t, err)
		rows := 0
		for iter.Next() {
			rows++
		}
		require.NoError(t, iter.Err())
		require.Equal(t, tc.rows, rows, tc.name)
		lookups := pipeperf.DocFallbacks.Load()
		_, err = iter.Doc()
		assert.ErrorIs(t, err, ErrDocNotFound, tc.name)
		assert.Equal(t, lookups, pipeperf.DocFallbacks.Load(), tc.name)
		assert.Zero(t, iter.Distance(), tc.name)
		assert.Zero(t, iter.Score(), tc.name)
		require.NoError(t, iter.Close())
	}
}
