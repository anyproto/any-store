package qplanner

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"unsafe"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-store/v2/internal/btree"
	"github.com/anyproto/any-store/v2/query"
	"github.com/anyproto/any-store/v2/syncpool"
)

// TestSortIter_TopK_Heap exercises the heap path (TopK > 0) in SortIter
// including the replace-root branch at sort_iter.go:126-130 when a new entry
// is smaller than the current max-heap root. Input order 05,04,03,02,01
// ensures the heap fills with the three largest first (05,04,03), then both
// 02 and 01 trigger the replace-root branch.
func TestSortIter_TopK_Heap(t *testing.T) {
	db, ns := coverageBtree(t, "sort_topk",
		[]string{"05", "04", "03", "02", "01"})
	rtx, err := db.BeginRead()
	require.NoError(t, err)
	defer func() { _ = rtx.Rollback() }()

	sp := syncpool.NewSyncPool(1024)
	buf := sp.GetDocBuf()
	defer sp.ReleaseDocBuf(buf)

	plan := &Plan{}
	// Upstream yields docIds in insertion order. Wrap in a fakeIter that
	// sets plan.DocParsed for each hit so SortIter reuses it.
	arena := &anyenc.Arena{}
	makeHit := func(id string) fakeHit {
		o := arena.NewObject()
		o.Set("id", arena.NewString(id))
		return fakeHit{docId: anyenc.AppendAnyValue(nil, id), doc: o}
	}
	source := &fakeIter{
		plan: plan,
		hits: []fakeHit{makeHit("05"), makeHit("04"), makeHit("03"), makeHit("02"), makeHit("01")},
	}

	sort, err := query.ParseSort("id")
	require.NoError(t, err)

	it := &SortIter{
		Source: source,
		Data:   &CursorSource{Tx: rtx, Ns: ns},
		Sorter: sort,
		Buf:    buf,
		Plan:   plan,
		TopK:   3, // keep smallest 3
	}
	defer it.Close()

	var got []string
	for {
		_, docId, _, err := it.Next()
		require.NoError(t, err)
		if docId == nil {
			break
		}
		// DocParsed is cleared by SortIter; fetch via data cursor manually
		// by looking at the docId bytes.
		got = append(got, string(anyenc.MustParse(docId).GetStringBytes()))
	}
	// TopK=3 ascending → smallest 3 ids.
	assert.Equal(t, []string{"01", "02", "03"}, got)
}

// TestSortIter_FallbackFetch covers collectAndSort's branch where Plan.DocParsed
// is nil on some iterations, forcing a data-cursor fetch (sort_iter.go:100-112).
func TestSortIter_FallbackFetch(t *testing.T) {
	db, ns := coverageBtree(t, "sort_fallback",
		[]string{"a", "b", "c"})
	rtx, err := db.BeginRead()
	require.NoError(t, err)
	defer func() { _ = rtx.Rollback() }()

	sp := syncpool.NewSyncPool(1024)
	buf := sp.GetDocBuf()
	defer sp.ReleaseDocBuf(buf)

	plan := &Plan{}
	// fakeIter WITHOUT per-hit doc → Plan.DocParsed stays nil, forcing the
	// fallback fetch inside collectAndSort.
	source := &fakeIter{
		plan: plan,
		hits: []fakeHit{
			{docId: anyenc.AppendAnyValue(nil, "a")},
			{docId: anyenc.AppendAnyValue(nil, "b")},
			{docId: anyenc.AppendAnyValue(nil, "c")},
		},
	}

	sort, err := query.ParseSort("id")
	require.NoError(t, err)

	it := &SortIter{
		Source: source,
		Data:   &CursorSource{Tx: rtx, Ns: ns},
		Sorter: sort,
		Buf:    buf,
		Plan:   plan,
	}
	defer it.Close()

	var got []string
	for {
		_, docId, _, err := it.Next()
		require.NoError(t, err)
		if docId == nil {
			break
		}
		got = append(got, string(anyenc.MustParse(docId).GetStringBytes()))
	}
	assert.Equal(t, []string{"a", "b", "c"}, got,
		"sort-by-id must return ascending a,b,c after fallback-fetch")
}

// The fallback fetch skips a document that is gone and returns every other
// error: a row it could not read is not a row to leave out of the result.
func TestSortIter_FallbackFetch_Error(t *testing.T) {
	db, ns := coverageBtree(t, "sort_fallback_error", []string{"a", "b", "c"})
	sp := syncpool.NewSyncPool(1024)
	buf := sp.GetDocBuf()
	defer sp.ReleaseDocBuf(buf)
	srt, err := query.ParseSort("id")
	require.NoError(t, err)
	newIter := func(rtx *btree.ReadTx, ids ...string) *SortIter {
		plan := &Plan{}
		source := &fakeIter{plan: plan}
		for _, id := range ids {
			source.hits = append(source.hits, fakeHit{docId: anyenc.AppendAnyValue(nil, id)})
		}
		return &SortIter{Source: source, Data: &CursorSource{Tx: rtx, Ns: ns}, Sorter: srt, Buf: buf, Plan: plan}
	}

	t.Run("document gone", func(t *testing.T) {
		rtx, err := db.BeginRead()
		require.NoError(t, err)
		defer func() { _ = rtx.Rollback() }()
		it := newIter(rtx, "a", "gone", "c")
		defer it.Close()
		var got []string
		for {
			_, docId, _, err := it.Next()
			require.NoError(t, err)
			if docId == nil {
				break
			}
			got = append(got, string(anyenc.MustParse(docId).GetStringBytes()))
		}
		assert.Equal(t, []string{"a", "c"}, got)
	})
	t.Run("read error", func(t *testing.T) {
		rtx, err := db.BeginRead()
		require.NoError(t, err)
		require.NoError(t, rtx.Rollback())
		it := newIter(rtx, "a", "b", "c")
		defer it.Close()
		_, docId, _, err := it.Next()
		require.ErrorIs(t, err, btree.ErrTxClosed)
		assert.Nil(t, docId)
	})
}

// TestSortIter_SourceError propagates an error from Source.Next through
// collectAndSort via Next's first call.
func TestSortIter_SourceError(t *testing.T) {
	sp := syncpool.NewSyncPool(1024)
	buf := sp.GetDocBuf()
	defer sp.ReleaseDocBuf(buf)
	sort, err := query.ParseSort("id")
	require.NoError(t, err)

	it := &SortIter{
		Source: &errIter{err: errors.New("upstream")},
		Buf:    buf,
		Sorter: sort,
		Plan:   &Plan{},
	}
	_, _, _, err = it.Next()
	require.ErrorContains(t, err, "upstream")
}

// TestSortIter_GrowArena_LargeNeed covers sort_iter.go:76-78 (the
// `grow < need` path) where the needed bytes exceed the tiered growth step.
func TestSortIter_GrowArena_LargeNeed(t *testing.T) {
	// Directly exercise growArena with a need larger than any tier step.
	// This keeps the test independent of the iteration machinery.
	it := &SortIter{}
	need := 2 << 20 // 2MB — exceeds the 100KB "grow" step
	it.growArena(need)
	assert.GreaterOrEqual(t, cap(it.arena), need,
		"growArena must accommodate a very large need")
}

// sortKeyOf builds the exact composite key SortIter materializes for a doc:
// the packed sort key (honoring asc/desc bit-inversion) followed by the docId
// bytes as a tiebreaker. The reference oracle below sorts by this same key, so
// the test validates the arena/heap/slot-reuse/compaction machinery rather than
// the (shared) key encoding.
func sortKeyOf(t *testing.T, srt query.Sort, doc *anyenc.Value, docId []byte) []byte {
	t.Helper()
	k := srt.AppendKey(nil, doc)
	k = append(k, docId...)
	return k
}

// runVarLenSort feeds specs (in the given upstream order) through SortIter with
// the given TopK and sort, and returns the emitted docIds in order.
func runVarLenSort(t *testing.T, srt query.Sort, topK int, ids []string, docs []*anyenc.Value, docIds [][]byte) [][]byte {
	t.Helper()
	plan := &Plan{}
	hits := make([]fakeHit, len(ids))
	for i := range ids {
		hits[i] = fakeHit{key: docIds[i], docId: docIds[i], doc: docs[i]}
	}
	src := &fakeIter{plan: plan, hits: hits}
	it := &SortIter{
		Source: src,
		Sorter: srt,
		Plan:   plan,
		TopK:   topK,
	}
	defer it.Close()
	var got [][]byte
	for {
		_, docId, _, err := it.Next()
		require.NoError(t, err)
		if docId == nil {
			break
		}
		cp := make([]byte, len(docId))
		copy(cp, docId)
		got = append(got, cp)
	}
	return got
}

// referenceWindow computes the expected docId window: sort all specs by the
// composite (packed-key, docId) ordering, then take [offset, offset+limit).
// When limit<=0 it returns the full sorted order.
func referenceWindow(t *testing.T, srt query.Sort, docs []*anyenc.Value, docIds [][]byte, offset, limit int) [][]byte {
	t.Helper()
	type kd struct {
		key   []byte
		docId []byte
	}
	all := make([]kd, len(docs))
	for i := range docs {
		all[i] = kd{key: sortKeyOf(t, srt, docs[i], docIds[i]), docId: docIds[i]}
	}
	slices.SortFunc(all, func(a, b kd) int { return bytes.Compare(a.key, b.key) })
	var out [][]byte
	end := len(all)
	if limit > 0 && offset+limit < end {
		end = offset + limit
	}
	for i := offset; i < end; i++ {
		out = append(out, all[i].docId)
	}
	return out
}

// TestSortIter_TopK_ArenaBounding_VarLen is the core correctness test for the
// arena-bounding fix. It drives SortIter with VARIABLE-LENGTH packed keys and
// docIds across several adversarial upstream orders, and asserts the emitted
// window matches an independent full-sort oracle. The variable lengths exercise
// every new code path: exact-size free-slot reuse, append-on-miss, and (in the
// strictly-descending all-distinct-length case at scale) the compaction guard.
func TestSortIter_TopK_ArenaBounding_VarLen(t *testing.T) {
	arena := &anyenc.Arena{}
	// mkRow builds {"v": value-string} and an id-encoded docId. The sort field
	// is "v"; docIds are derived from the row index so they are unique and of
	// varying byte length.
	mkRow := func(vlen, idx int) (*anyenc.Value, []byte) {
		o := arena.NewObject()
		// value string of length vlen, content derived from idx so distinct
		// rows get distinct (and order-meaningful) keys.
		vb := make([]byte, vlen)
		for i := range vb {
			vb[i] = byte('a' + (idx+i)%26)
		}
		o.Set("v", arena.NewStringBytes(vb))
		docId := anyenc.AppendAnyValue(nil, fmt.Sprintf("doc-%d", idx))
		return o, docId
	}

	ascSort := query.MustParseSort("v")
	descSort := query.MustParseSort("-v")

	type genMode int
	const (
		shuffled genMode = iota
		descending
		ascending
		fixedLen
	)

	build := func(n int, mode genMode) (docs []*anyenc.Value, docIds [][]byte) {
		docs = make([]*anyenc.Value, n)
		docIds = make([][]byte, n)
		for i := 0; i < n; i++ {
			var vlen, idx int
			switch mode {
			case descending:
				// strictly descending key with all-distinct lengths: forces
				// free-list misses + appends + compaction at scale.
				vlen = 4 + (n - i) // distinct lengths, decreasing content
				idx = n - i
			case ascending:
				vlen = 4 + i
				idx = i
			case fixedLen:
				// all-equal lengths: maximizes exact-size free-slot reuse.
				vlen = 12
				idx = (i * 7919) % n // pseudo-shuffle of content
			default: // shuffled
				vlen = 4 + (i*131)%40
				idx = (i * 2654435761) % n
			}
			docs[i], docIds[i] = mkRow(vlen, idx)
		}
		return docs, docIds
	}

	cases := []struct {
		name   string
		n      int
		offset int
		limit  int
		mode   genMode
		sort   query.Sort
	}{
		{"asc_shuffled_lim100", 5000, 0, 100, shuffled, ascSort},
		{"desc_shuffled_lim100", 5000, 0, 100, shuffled, descSort},
		{"asc_limoff", 5000, 1000, 10, shuffled, ascSort},
		{"desc_limoff", 5000, 1000, 10, shuffled, descSort},
		{"fixedlen_reuse_lim50", 8000, 0, 50, fixedLen, ascSort},
		// strictly descending, all-distinct lengths, large N + small K → the
		// arena would balloon under append-only placement; this is the case
		// the compaction guard is built for. Larger N to clear the 64KiB gate.
		{"descending_compaction", 40000, 0, 20, descending, ascSort},
		{"ascending_compaction", 40000, 0, 20, ascending, descSort},
		// TopK larger than N → all rows retained, must equal full sort.
		{"topk_gt_n", 50, 0, 200, shuffled, ascSort},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			docs, docIds := build(tc.n, tc.mode)
			ids := make([]string, tc.n)
			// The planner passes TopK = Limit+Offset; SortIter retains and emits
			// exactly that many smallest entries (the downstream LimitIter applies
			// the offset-skip + limit-cap). So the oracle is the first TopK of the
			// full sort. This pins the "retain LIMIT+OFFSET, not just LIMIT" rule.
			topK := tc.limit + tc.offset
			got := runVarLenSort(t, tc.sort, topK, ids, docs, docIds)
			want := referenceWindow(t, tc.sort, docs, docIds, 0, topK)
			require.Equal(t, len(want), len(got), "result count")
			for i := range want {
				assert.Truef(t, bytes.Equal(want[i], got[i]),
					"row %d mismatch: want %x got %x", i, want[i], got[i])
			}
		})
	}
}

// TestSortIter_FullSort_NoLimit_Unchanged pins that the TopK<=0 path still
// materializes and sorts ALL rows (behavior unchanged by the arena-bounding
// fix), including with variable-length keys.
func TestSortIter_FullSort_NoLimit_Unchanged(t *testing.T) {
	arena := &anyenc.Arena{}
	n := 2000
	docs := make([]*anyenc.Value, n)
	docIds := make([][]byte, n)
	for i := 0; i < n; i++ {
		o := arena.NewObject()
		vlen := 3 + (i*97)%50
		vb := make([]byte, vlen)
		for j := range vb {
			vb[j] = byte('a' + (i+j)%26)
		}
		o.Set("v", arena.NewStringBytes(vb))
		docs[i] = o
		docIds[i] = anyenc.AppendAnyValue(nil, fmt.Sprintf("d%d", i))
	}
	srt := query.MustParseSort("v")
	ids := make([]string, n)
	got := runVarLenSort(t, srt, 0 /* full sort */, ids, docs, docIds)
	want := referenceWindow(t, srt, docs, docIds, 0, 0)
	require.Equal(t, len(want), len(got))
	for i := range want {
		assert.Truef(t, bytes.Equal(want[i], got[i]), "row %d mismatch", i)
	}
}

// multikeyHit is a fakeHit-like struct for the multi-key sort test that
// carries an explicit multiKey bool through to SortIter.
type multikeyHit struct {
	key      []byte
	docId    []byte
	doc      *anyenc.Value
	multiKey bool
}

type multikeyFakeIter struct {
	hits []multikeyHit
	i    int
	plan *Plan
}

func (f *multikeyFakeIter) Next() ([]byte, []byte, bool, error) {
	if f.i >= len(f.hits) {
		return nil, nil, false, nil
	}
	h := f.hits[f.i]
	f.i++
	if f.plan != nil {
		f.plan.DocParsed = h.doc
	}
	return h.key, h.docId, h.multiKey, nil
}

func (f *multikeyFakeIter) Close()         {}
func (f *multikeyFakeIter) String() string { return "multikey-fake" }

// TestSortIter_PreservesMultiKeyAcrossSort pins the propagation invariant:
// when an upstream multi-key index emits the same docId multiple times
// (e.g. an $in over array values), SortIter must preserve the multiKey
// flag through the sort so the consumer's DocDedup can collapse duplicates
// AFTER the sort, in the correct sort order.
//
// Setup: doc p1 has tags=["a","b"] → upstream emits 2 multi-key entries
// for p1; doc p2 has tags=["a"] → 1 multi-key entry. Sort by id ascending
// → p1, p1, p2 emitted in that order. Consumer dedup → p1 once, p2 once,
// in ascending order [p1, p2].
func TestSortIter_PreservesMultiKeyAcrossSort(t *testing.T) {
	db, ns := coverageBtree(t, "sort_multikey",
		[]string{"p1", "p2"})
	rtx, err := db.BeginRead()
	require.NoError(t, err)
	defer func() { _ = rtx.Rollback() }()

	sp := syncpool.NewSyncPool(1024)
	buf := sp.GetDocBuf()
	defer sp.ReleaseDocBuf(buf)

	arena := &anyenc.Arena{}
	mkDoc := func(id string) *anyenc.Value {
		o := arena.NewObject()
		o.Set("id", arena.NewString(id))
		return o
	}
	plan := &Plan{}

	// Two entries for p1 (multi-key), one for p2 (multi-key). All flagged
	// multiKey=true. Upstream emission order is intentionally NOT sort
	// order: p2 (single), then p1 twice. SortIter must place p1 first.
	source := &multikeyFakeIter{
		plan: plan,
		hits: []multikeyHit{
			{docId: anyenc.AppendAnyValue(nil, "p2"), doc: mkDoc("p2"), multiKey: true},
			{docId: anyenc.AppendAnyValue(nil, "p1"), doc: mkDoc("p1"), multiKey: true},
			{docId: anyenc.AppendAnyValue(nil, "p1"), doc: mkDoc("p1"), multiKey: true},
		},
	}

	sort, err := query.ParseSort("id")
	require.NoError(t, err)

	it := &SortIter{
		Source: source,
		Data:   &CursorSource{Tx: rtx, Ns: ns},
		Sorter: sort,
		Buf:    buf,
		Plan:   plan,
	}
	defer it.Close()

	// Pull every entry from SortIter, asserting that the multiKey flag
	// reaches the consumer alongside each emitted entry.
	type emitted struct {
		id string
		mk bool
	}
	var raw []emitted
	for {
		_, docId, mk, err := it.Next()
		require.NoError(t, err)
		if docId == nil {
			break
		}
		raw = append(raw, emitted{
			id: string(anyenc.MustParse(docId).GetStringBytes()),
			mk: mk,
		})
	}

	// Sorted output: p1, p1, p2 (the duplicate p1 is preserved at this
	// stage; dedup is the consumer's job).
	assert.Equal(t, []emitted{
		{"p1", true},
		{"p1", true},
		{"p2", true},
	}, raw, "SortIter must preserve every entry's multiKey flag and order by sort key")

	// Now apply consumer-side dedup and confirm the final stream is
	// (p1, p2) in ascending order — the canonical "sort then dedup" path
	// the multi-key fetch chain relies on.
	source.i = 0 // rewind for a second pass
	it2 := &SortIter{
		Source: source,
		Data:   &CursorSource{Tx: rtx, Ns: ns},
		Sorter: sort,
		Buf:    buf,
		Plan:   plan,
	}
	defer it2.Close()
	var dedup DocDedup
	var deduped []string
	for {
		_, docId, mk, err := it2.Next()
		require.NoError(t, err)
		if docId == nil {
			break
		}
		if !dedup.Accept(docId, mk) {
			continue
		}
		deduped = append(deduped, string(anyenc.MustParse(docId).GetStringBytes()))
	}
	assert.Equal(t, []string{"p1", "p2"}, deduped,
		"after sort+dedup, each doc appears once in ascending sort order")
}

// The entries are what the sort swaps and what a TopK heap holds: widening
// the lengths to 32 bits must not grow the entry.
func TestSortEntry_Is12Bytes(t *testing.T) {
	assert.Equal(t, uintptr(12), unsafe.Sizeof(sortEntry{}))
	e := sortEntry{docMK: 70000 | sortEntryMultiKey}
	assert.Equal(t, uint32(70000), e.docLen())
	assert.True(t, e.multiKey())
	e = sortEntry{docMK: 70000}
	assert.Equal(t, uint32(70000), e.docLen())
	assert.False(t, e.multiKey())
}

// setSortArenaLimit lowers the arena limit for one test, so its boundary is
// reached with a few short keys.
func setSortArenaLimit(t *testing.T, n int) {
	old := sortArenaLimit
	sortArenaLimit = uint64(n)
	t.Cleanup(func() { sortArenaLimit = old })
}

// limitRow is one input row of the arena-limit tests: sort field "v" and an
// encoded docId.
type limitRow struct {
	doc   *anyenc.Value
	docId []byte
}

func mkLimitRow(a *anyenc.Arena, v, id string) limitRow {
	o := a.NewObject()
	o.Set("v", a.NewString(v))
	return limitRow{doc: o, docId: anyenc.AppendAnyValue(nil, id)}
}

// packedLen is the arena bytes a row takes when kept.
func packedLen(t *testing.T, srt query.Sort, r limitRow) int {
	return len(sortKeyOf(t, srt, r.doc, r.docId))
}

// sortRows runs rows through a SortIter and returns the emitted ids, the
// error of the first Next, and the iterator, still open.
func sortRows(t *testing.T, srt query.Sort, topK int, rows []limitRow) ([]string, error, *SortIter) {
	t.Helper()
	plan := &Plan{}
	hits := make([]fakeHit, len(rows))
	for i, r := range rows {
		hits[i] = fakeHit{key: r.docId, docId: r.docId, doc: r.doc}
	}
	it := &SortIter{Source: &fakeIter{plan: plan, hits: hits}, Sorter: srt, Plan: plan, TopK: topK}
	// The caller sees what an error left in place; the test closes the
	// iterator at its end.
	t.Cleanup(it.Close)
	var ids []string
	for {
		_, docId, _, err := it.Next()
		if err != nil {
			return ids, err, it
		}
		if docId == nil {
			return ids, nil, it
		}
		ids = append(ids, string(anyenc.MustParse(docId).GetStringBytes()))
	}
}

// The arena limit applies to the rows a sort keeps, when it keeps them: a
// TopK candidate that loses is no error however far past the limit it was
// built, a winner whose tail does not fit is kept after packing the live
// entries, and only rows that do not fit even packed are an error
// (pushOntoSorter decides before it inserts, select.c:833-846).
func TestSortIter_ArenaLimitAppliesOnAdmission(t *testing.T) {
	srt := query.MustParseSort("v")
	a := &anyenc.Arena{}
	// Four kept rows of one length, "b…".
	kept := []limitRow{
		mkLimitRow(a, "b1", "id-1"), mkLimitRow(a, "b2", "id-2"),
		mkLimitRow(a, "b3", "id-3"), mkLimitRow(a, "b4", "id-4"),
	}
	e := packedLen(t, srt, kept[0])
	for _, r := range kept {
		require.Equal(t, e, packedLen(t, srt, r))
	}
	loser := mkLimitRow(a, "c-loses-to-every-kept-row", "id-9")
	winner := mkLimitRow(a, "a0", "id-0x") // one byte longer than a kept row
	require.Equal(t, e+1, packedLen(t, srt, winner))

	t.Run("a loser past the limit", func(t *testing.T) {
		setSortArenaLimit(t, 4*e)
		ids, err, _ := sortRows(t, srt, 4, append(slices.Clone(kept), loser))
		require.NoError(t, err)
		assert.Equal(t, []string{"id-1", "id-2", "id-3", "id-4"}, ids)
	})
	t.Run("a winner whose tail is past the limit", func(t *testing.T) {
		// Live after the eviction: 3e + (e+1). The tail would end at 5e+1.
		setSortArenaLimit(t, 4*e+1)
		ids, err, _ := sortRows(t, srt, 4, append(slices.Clone(kept), winner, loser))
		require.NoError(t, err)
		assert.Equal(t, []string{"id-0x", "id-1", "id-2", "id-3"}, ids)
	})
	t.Run("a winner that does not fit even packed", func(t *testing.T) {
		setSortArenaLimit(t, 4*e)
		_, err, it := sortRows(t, srt, 4, append(slices.Clone(kept), winner))
		require.ErrorIs(t, err, errSortTooLarge)
		assert.Nil(t, it.arena, "a failed sort releases its arena before Close")
	})
	t.Run("kept rows past the limit", func(t *testing.T) {
		setSortArenaLimit(t, 4*e-1)
		_, err, _ := sortRows(t, srt, 4, kept)
		require.ErrorIs(t, err, errSortTooLarge)
	})
	t.Run("full sort at and past the limit", func(t *testing.T) {
		setSortArenaLimit(t, 4*e)
		ids, err, _ := sortRows(t, srt, 0, kept)
		require.NoError(t, err)
		assert.Len(t, ids, 4)
		setSortArenaLimit(t, 4*e-1)
		_, err, it := sortRows(t, srt, 0, kept)
		require.ErrorIs(t, err, errSortTooLarge)
		assert.Nil(t, it.arena, "a failed sort releases its arena before Close")
		assert.Nil(t, it.entries)
	})
}

// Close releases the sort's memory: a caller that keeps a closed iterator
// does not keep its arena.
func TestSortIter_CloseReleasesArena(t *testing.T) {
	srt := query.MustParseSort("v")
	a := &anyenc.Arena{}
	for _, topK := range []int{0, 2} {
		_, err, it := sortRows(t, srt, topK, []limitRow{
			mkLimitRow(a, "x", "1"), mkLimitRow(a, "y", "2"), mkLimitRow(a, "z", "3"),
		})
		require.NoError(t, err)
		require.NotNil(t, it.arena, "TopK %d: the drained sort keeps its rows until Close", topK)
		it.Close()
		assert.Nil(t, it.arena, "TopK %d", topK)
		assert.Nil(t, it.entries, "TopK %d", topK)
	}
}

// The compaction guard compares dead bytes with live ones without doubling
// either: liveBytes*2 overflows an int from half its range on, which on a
// 32-bit platform is 1 GiB of live keys, and the overflowed guard compacts on
// every eviction.
func TestSortNeedsCompact(t *testing.T) {
	const minWaste = 64 << 10
	for _, tc := range []struct {
		arena, live int
		want        bool
	}{
		{0, 0, false},
		{3 * minWaste, minWaste, true},
		{2 * minWaste, minWaste, false}, // waste == live
		{minWaste + 10, 10, true},
		{minWaste - 1 + 5, 5, false}, // waste below minWaste
		{math.MaxInt/2 + 1 + 1<<20, math.MaxInt/2 + 1, false},
		{math.MaxInt, math.MaxInt / 4, true},
	} {
		assert.Equal(t, tc.want, sortNeedsCompact(tc.arena, tc.live), "arena %d, live %d", tc.arena, tc.live)
	}
}

// groupRow is one input row of the group-mode tests: three string fields and
// the row's id.
type groupRow struct {
	a, b, c, id string
	mk          bool // its entry is flagged multikey
}

// groupSource yields rows the way a fetch stage does: every row's document
// is built in one buffer, which the next row overwrites, and the docId slice
// is reused. pulls counts the Next calls.
type groupSource struct {
	plan   *Plan
	rows   []groupRow
	i      int
	pulls  int
	arena  anyenc.Arena
	idBuf  []byte
	noDoc  bool  // yield docIds only: the sort fetches the documents itself
	failAt int   // the pull that fails, 0 for none
	err    error // what it fails with
}

func (s *groupSource) build(r groupRow) *anyenc.Value {
	s.arena.Reset()
	o := s.arena.NewObject()
	o.Set("a", s.arena.NewString(r.a))
	o.Set("b", s.arena.NewString(r.b))
	o.Set("c", s.arena.NewString(r.c))
	return o
}

func (s *groupSource) Next() ([]byte, []byte, bool, error) {
	s.pulls++
	if s.failAt > 0 && s.pulls == s.failAt {
		return nil, nil, false, s.err
	}
	if s.i >= len(s.rows) {
		return nil, nil, false, nil
	}
	r := s.rows[s.i]
	s.i++
	if !s.noDoc {
		s.plan.DocParsed = s.build(r)
	}
	s.idBuf = anyenc.AppendAnyValue(s.idBuf[:0], r.id)
	return s.idBuf, s.idBuf, r.mk, nil
}

// clobber overwrites the buffer the last document was built in, as the
// caller's Doc does when it fetches a row the sort yielded.
func (s *groupSource) clobber() { s.build(groupRow{a: "~", b: "~", c: "~"}) }

func (s *groupSource) Close()         {}
func (s *groupSource) String() string { return "group-fake" }

// groupDoc is r as a document that outlives the source's buffer.
func groupDoc(r groupRow) *anyenc.Value {
	a := &anyenc.Arena{}
	o := a.NewObject()
	o.Set("a", a.NewString(r.a))
	o.Set("b", a.NewString(r.b))
	o.Set("c", a.NewString(r.c))
	return o
}

// groupRows builds groups of the given sizes on a, in ascending a (descending
// when desc), the rows of a group in a shuffled order with b and c drawn
// from a few values, so ties on b fall to c and then to the id.
func groupRows(sizes []int, desc bool, seed int64) []groupRow {
	rng := rand.New(rand.NewSource(seed))
	var rows []groupRow
	n := 0
	for g, size := range sizes {
		gi := g
		if desc {
			gi = len(sizes) - 1 - g
		}
		for range size {
			rows = append(rows, groupRow{
				a:  fmt.Sprintf("a%03d", gi),
				b:  fmt.Sprintf("b%0*d", 1+rng.Intn(3), rng.Intn(4)),
				c:  fmt.Sprintf("c%d", rng.Intn(3)),
				id: fmt.Sprintf("id-%04d", rng.Intn(10000)*100+n),
			})
			n++
		}
	}
	return rows
}

// groupWant is the order a sort of all rows gives, cut to topK.
func groupWant(srt query.Sort, rows []groupRow, topK int) []string {
	type keyed struct {
		key []byte
		id  string
	}
	all := make([]keyed, len(rows))
	for i, r := range rows {
		k := srt.AppendKey(nil, groupDoc(r))
		all[i] = keyed{key: anyenc.AppendAnyValue(k, r.id), id: r.id}
	}
	slices.SortFunc(all, func(x, y keyed) int { return bytes.Compare(x.key, y.key) })
	if topK > 0 && topK < len(all) {
		all = all[:topK]
	}
	ids := make([]string, len(all))
	for i, k := range all {
		ids[i] = k.id
	}
	return ids
}

// drainGroup runs it to its end, overwriting the source's buffer after every
// row as a caller reading the row's document would.
func drainGroup(t *testing.T, it *SortIter, src *groupSource) []string {
	t.Helper()
	var ids []string
	for {
		_, docId, _, err := it.Next()
		require.NoError(t, err)
		if docId == nil {
			return ids
		}
		require.Nil(t, it.Plan.DocParsed, "a yielded row leaves no upstream document behind")
		ids = append(ids, string(anyenc.MustParse(docId).GetStringBytes()))
		src.clobber()
	}
}

// A group-wise sort yields the rows a sort of the whole stream yields, for
// every TopK, and under TopK reads the source no further than the row after
// the group that holds the TopK-th row.
func TestSortIter_Group_MatchesFullSort(t *testing.T) {
	sizes := []int{1, 5, 2, 13, 1, 1, 7, 3}
	total := 0
	for _, s := range sizes {
		total += s
	}
	for _, tc := range []struct {
		sort   []any
		fields int
		desc   bool
	}{
		{sort: []any{"a", "b"}, fields: 1},
		{sort: []any{"a", "-b"}, fields: 1},
		{sort: []any{"-a", "b"}, fields: 1, desc: true},
		{sort: []any{"-a", "-b", "c"}, fields: 1, desc: true},
		{sort: []any{"a", "b", "c"}, fields: 1},
	} {
		srt := query.MustParseSort(tc.sort...)
		rows := groupRows(sizes, tc.desc, 11)
		for _, topK := range []int{0, 1, 2, 5, 6, 7, 8, 21, 22, total, total + 5} {
			name := fmt.Sprintf("sort=%v topK=%d", tc.sort, topK)
			plan := &Plan{}
			src := &groupSource{plan: plan, rows: rows}
			it := &SortIter{Source: src, Sorter: srt, Plan: plan, TopK: topK, GroupFields: tc.fields}
			got := drainGroup(t, it, src)
			require.Equal(t, groupWant(srt, rows, topK), got, name)

			wantPulls := total + 1
			if topK > 0 {
				read := 0
				for _, s := range sizes {
					if read += s; read >= topK {
						break
					}
				}
				wantPulls = read + 1
			}
			assert.Equal(t, wantPulls, src.pulls, name)
			// The pull a LimitIter makes past its last row reads nothing.
			_, docId, _, err := it.Next()
			require.NoError(t, err)
			assert.Nil(t, docId, name)
			assert.Equal(t, wantPulls, src.pulls, name)
			assert.Nil(t, it.arena, "%s: a drained group-wise sort keeps no rows", name)
			it.Close()
		}
	}
}

// armWatch is a source that notes the pull at which it first finds its stop
// armed.
type armWatch struct {
	*groupSource
	stop    *GroupStop
	armedAt int
}

func (w *armWatch) Next() ([]byte, []byte, bool, error) {
	if w.armedAt == 0 && w.stop.armed {
		w.armedAt = w.pulls + 1
	}
	return w.groupSource.Next()
}

// A group-wise sort arms its source scan's stop with the row that fills
// TopK: the group that row is in is the last one read. Without a limit it
// never does.
func TestSortIter_Group_ArmsTheStop(t *testing.T) {
	sizes := []int{1, 5, 2, 13, 1}
	srt := query.MustParseSort("a", "b")
	rows := groupRows(sizes, false, 11)
	for topK, wantAt := range map[int]int{
		0:  0,
		1:  2,  // the first row fills it
		2:  3,  // the first group yields one row: the first of the second fills it
		5:  6,  // one row and four of the second group
		6:  7,  // the second group's last row
		7:  8,  // the third group's first
		22: 23, // the last row of all
		23: 0,  // more than there are
	} {
		name := fmt.Sprintf("topK=%d", topK)
		plan := &Plan{}
		stop := &GroupStop{Fields: 1}
		src := &armWatch{groupSource: &groupSource{plan: plan, rows: rows}, stop: stop}
		it := &SortIter{Source: src, Sorter: srt, Plan: plan, TopK: topK, GroupFields: 1, Stop: stop}
		got := drainGroup(t, it, src.groupSource)
		require.Equal(t, groupWant(srt, rows, topK), got, name)
		assert.Equal(t, wantAt, src.armedAt, name)
		it.Close()
	}
}

// Two leading fields from the source's order: the groups are the runs of
// equal (a, b).
func TestSortIter_Group_TwoFields(t *testing.T) {
	srt := query.MustParseSort("a", "b", "c")
	rows := groupRows([]int{4, 9, 1, 6}, false, 5)
	// The source orders by (a, b); c and the id stay shuffled.
	slices.SortStableFunc(rows, func(x, y groupRow) int {
		return cmp.Or(cmp.Compare(x.a, y.a), cmp.Compare(x.b, y.b))
	})
	for _, topK := range []int{0, 1, 3, 10, 50} {
		plan := &Plan{}
		src := &groupSource{plan: plan, rows: rows}
		it := &SortIter{Source: src, Sorter: srt, Plan: plan, TopK: topK, GroupFields: 2}
		assert.Equal(t, groupWant(srt, rows, topK), drainGroup(t, it, src), "topK=%d", topK)
		it.Close()
	}
}

// A standard sort is cut after the fields the source orders, through nested
// lists and past a relevance sort. A sort that holds a custom sorter is not
// cut anywhere: its key is its own, and the whole stream is sorted.
func TestSortIter_Group_SplitSort(t *testing.T) {
	a, b, c := query.MustParseSort("a"), query.MustParseSort("-b"), query.MustParseSort("c")
	custom := &sortFieldStub{fields: []query.SortField{{Field: "b"}}}
	doc := groupDoc(groupRow{a: "x", b: "y", c: "z"})
	for _, tc := range []struct {
		name     string
		sort     query.Sort
		n        int
		ok       bool
		standard bool
	}{
		{name: "flat", sort: query.Sorts{a, b, c}, n: 1, ok: true, standard: true},
		{name: "flat two", sort: query.Sorts{a, b, c}, n: 2, ok: true, standard: true},
		{name: "nested", sort: query.Sorts{query.Sorts{a, b}, c}, n: 1, ok: true, standard: true},
		{name: "nested deep", sort: query.Sorts{query.Sorts{a, query.Sorts{b}}, c}, n: 2, ok: true, standard: true},
		{name: "relevance inside", sort: query.Sorts{a, query.TextScoreSort{}, b}, n: 1, ok: true, standard: true},
		{name: "relevance first", sort: query.Sorts{&query.TextScoreSort{}, a, b}, n: 1, ok: true, standard: true},
		{name: "every field", sort: query.Sorts{a, b}, n: 2, standard: true},
		{name: "past the end", sort: query.Sorts{a, b}, n: 3, standard: true},
		{name: "none", sort: query.Sorts{a, b}, n: 0, standard: true},
		{name: "single field", sort: a, n: 1, standard: true},
		{name: "custom first", sort: query.Sorts{custom, c}, n: 1},
		{name: "custom after the cut", sort: query.Sorts{a, custom}, n: 1},
		{name: "custom inside the cut", sort: query.Sorts{a, custom, c}, n: 2},
		{name: "custom nested", sort: query.Sorts{a, query.Sorts{b, custom}}, n: 1},
		{name: "custom alone", sort: custom, n: 1},
	} {
		prefix, suffix, ok := splitSort(tc.sort, tc.n)
		require.Equal(t, tc.ok, ok, tc.name)
		assert.Equal(t, tc.standard, StandardSort(tc.sort), tc.name)
		if !ok {
			continue
		}
		assert.Len(t, prefix.Fields(), tc.n, tc.name)
		key := suffix.AppendKey(prefix.AppendKey(nil, doc), doc)
		assert.Equal(t, []byte(tc.sort.AppendKey(nil, doc)), []byte(key), tc.name)
	}

	// An unordered source under a sorter that cannot be cut: the whole stream
	// is sorted, whatever GroupFields says.
	srt := query.Sorts{a, custom}
	rows := groupRows([]int{3, 4, 2}, true, 3)
	slices.Reverse(rows)
	rows[0], rows[5] = rows[5], rows[0]
	plan := &Plan{}
	src := &groupSource{plan: plan, rows: rows}
	it := &SortIter{Source: src, Sorter: srt, Plan: plan, GroupFields: 1}
	defer it.Close()
	assert.Equal(t, groupWant(srt, rows, 0), drainGroup(t, it, src))
}

// Without a parsed document from upstream a group-wise sort fetches each row
// itself, and skips a row whose document is gone.
func TestSortIter_Group_FetchesRows(t *testing.T) {
	rows := groupRows([]int{2, 3, 1}, false, 9)
	path := filepath.Join(t.TempDir(), "group.db")
	db, err := btree.Open(path, btree.Options{PageSize: 4096, CacheSize: 128, InMemory: true})
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	wtx, err := db.BeginWrite()
	require.NoError(t, err)
	ns, err := wtx.CreateNamespace("group")
	require.NoError(t, err)
	gone := rows[3]
	for _, r := range rows {
		if r == gone {
			continue
		}
		require.NoError(t, wtx.Put(ns, anyenc.AppendAnyValue(nil, r.id), groupDoc(r).MarshalTo(nil)))
	}
	require.NoError(t, wtx.Commit())
	rtx, err := db.BeginRead()
	require.NoError(t, err)
	defer func() { _ = rtx.Rollback() }()

	sp := syncpool.NewSyncPool(1024)
	buf := sp.GetDocBuf()
	defer sp.ReleaseDocBuf(buf)
	srt := query.MustParseSort("a", "-b")
	kept := slices.DeleteFunc(slices.Clone(rows), func(r groupRow) bool { return r == gone })
	for _, topK := range []int{0, 4} {
		plan := &Plan{}
		src := &groupSource{plan: plan, rows: rows, noDoc: true}
		it := &SortIter{
			Source: src, Data: &CursorSource{Tx: rtx, Ns: ns}, Sorter: srt, Buf: buf, Plan: plan,
			TopK: topK, GroupFields: 1,
		}
		var ids []string
		for {
			_, docId, _, err := it.Next()
			require.NoError(t, err)
			if docId == nil {
				break
			}
			ids = append(ids, string(anyenc.MustParse(docId).GetStringBytes()))
		}
		it.Close()
		assert.Equal(t, groupWant(srt, kept, topK), ids, "topK=%d", topK)
	}
}

// A source error ends a group-wise sort with that error, whichever row of a
// group it comes at, after the groups read in full before it, and releases
// what the sort held.
func TestSortIter_Group_SourceError(t *testing.T) {
	boom := errors.New("boom")
	srt := query.MustParseSort("a", "b")
	const size = 3
	rows := groupRows([]int{size, size, size}, false, 1)
	for failAt := 1; failAt <= len(rows)+1; failAt++ {
		plan := &Plan{}
		src := &groupSource{plan: plan, rows: rows, failAt: failAt, err: boom}
		it := &SortIter{Source: src, Sorter: srt, Plan: plan, GroupFields: 1}
		var err error
		yielded := 0
		for {
			var docId []byte
			if _, docId, _, err = it.Next(); err != nil || docId == nil {
				break
			}
			yielded++
		}
		require.ErrorIs(t, err, boom, "failAt=%d", failAt)
		// A group is yielded once the pull after its last row came back.
		wantYielded := 0
		if failAt > size+1 {
			wantYielded = (failAt - 2) / size * size
		}
		assert.Equal(t, wantYielded, yielded, "failAt=%d", failAt)
		assert.Nil(t, it.arena, "failAt=%d", failAt)
		// The sort is over: it reads no more of its source.
		_, docId, _, err := it.Next()
		require.NoError(t, err, "failAt=%d", failAt)
		assert.Nil(t, docId, "failAt=%d", failAt)
		assert.Equal(t, failAt, src.pulls, "failAt=%d", failAt)
		it.Close()
	}
}

// A row of an entry flagged multikey is of a document written since the plan
// was made, and its sort key need not be its index group's. It ends no group
// and opens none: it is sorted with the group the scan met it in, and the
// rows around it keep their order.
func TestSortIter_Group_ForeignRow(t *testing.T) {
	srt := query.MustParseSort("a", "b")
	row := func(a, b, id string, mk bool) groupRow { return groupRow{a: a, b: b, c: "c", id: id, mk: mk} }
	for _, tc := range []struct {
		name string
		rows []groupRow
		want map[int][]string // by TopK
	}{
		{name: "inside a group", rows: []groupRow{
			row("a1", "b3", "r1", false),
			row("a0", "b9", "f1", true),
			row("a1", "b1", "r2", false),
			row("a1", "b2", "r3", false),
			row("a2", "b1", "r4", false),
		}, want: map[int][]string{
			0: {"r2", "r3", "r1", "f1", "r4"},
			1: {"r2"},
			2: {"r2", "r3"},
			4: {"r2", "r3", "r1", "f1"},
		}},
		{name: "first in the stream", rows: []groupRow{
			row("a9", "b0", "f1", true),
			row("a1", "b2", "r1", false),
			row("a1", "b1", "r2", false),
			row("a2", "b1", "r3", false),
		}, want: map[int][]string{
			0: {"f1", "r2", "r1", "r3"},
			1: {"f1"},
			3: {"f1", "r2", "r1"},
		}},
		{name: "between two groups", rows: []groupRow{
			row("a1", "b2", "r1", false),
			row("a7", "b0", "f1", true),
			row("a2", "b1", "r2", false),
		}, want: map[int][]string{
			0: {"f1", "r1", "r2"},
			1: {"f1"},
		}},
		{name: "alone", rows: []groupRow{
			row("a3", "b2", "f1", true),
			row("a1", "b1", "f2", true),
		}, want: map[int][]string{
			0: {"f2", "f1"},
		}},
	} {
		for topK, want := range tc.want {
			plan := &Plan{}
			src := &groupSource{plan: plan, rows: tc.rows}
			it := &SortIter{Source: src, Sorter: srt, Plan: plan, TopK: topK, GroupFields: 1}
			assert.Equal(t, want, drainGroup(t, it, src), "%s, TopK=%d", tc.name, topK)
			it.Close()
		}
	}
}

// uniqueRows yields its source's rows without their multikey flag, as a
// dedup stage does.
type uniqueRows struct{ Iterator }

func (u uniqueRows) Next() ([]byte, []byte, bool, error) {
	key, docId, _, err := u.Iterator.Next()
	return key, docId, false, err
}

// The stop tells the sort the flag of the entry it yielded last, where a
// stage between them drops it.
func TestSortIter_Group_ForeignRowBehindADedup(t *testing.T) {
	srt := query.MustParseSort("a", "b")
	rows := []groupRow{
		{a: "a1", b: "b3", id: "r1"},
		{a: "a0", b: "b9", id: "f1", mk: true},
		{a: "a1", b: "b1", id: "r2"},
		{a: "a2", b: "b1", id: "r3"},
	}
	plan := &Plan{}
	src := &groupSource{plan: plan, rows: rows}
	stop := &GroupStop{Source: src, Fields: 1}
	it := &SortIter{Source: uniqueRows{stop}, Sorter: srt, Plan: plan, GroupFields: 1, Stop: stop}
	assert.Equal(t, []string{"r2", "r1", "f1", "r3"}, drainGroup(t, it, src))
	assert.False(t, (*GroupStop)(nil).Multi())

	// Without the stop's word the row is taken for another group's first.
	plan = &Plan{}
	src = &groupSource{plan: plan, rows: rows}
	it = &SortIter{Source: uniqueRows{src}, Sorter: srt, Plan: plan, GroupFields: 1}
	assert.Equal(t, []string{"r1", "f1", "r2", "r3"}, drainGroup(t, it, src))
}

// pollCtx is a context that ends at its endAt-th poll.
type pollCtx struct {
	context.Context
	polls, endAt int
}

func (c *pollCtx) Err() error {
	if c.polls++; c.polls >= c.endAt {
		return context.Canceled
	}
	return nil
}

// A group-wise sort polls its context once per group it collects: a context
// that ended while a group was read ends the sort before that group is
// yielded. A sort without a context polls nothing.
func TestSortIter_Group_PollsItsContext(t *testing.T) {
	srt := query.MustParseSort("a", "b")
	const size, groups = 3, 3
	rows := groupRows([]int{size, size, size}, false, 1)
	for endAt := 1; endAt <= groups+1; endAt++ {
		plan := &Plan{}
		src := &groupSource{plan: plan, rows: rows}
		ctx := &pollCtx{Context: context.Background(), endAt: endAt}
		it := &SortIter{Source: src, Sorter: srt, Plan: plan, GroupFields: 1, Data: &CursorSource{Ctx: ctx}}
		var err error
		yielded := 0
		for {
			var docId []byte
			if _, docId, _, err = it.Next(); err != nil || docId == nil {
				break
			}
			yielded++
		}
		if endAt <= groups {
			require.ErrorIs(t, err, context.Canceled, "endAt=%d", endAt)
			assert.Equal(t, (endAt-1)*size, yielded, "endAt=%d", endAt)
			assert.Nil(t, it.arena, "endAt=%d", endAt)
		} else {
			require.NoError(t, err)
			assert.Equal(t, groups*size, yielded)
			assert.Equal(t, groups, ctx.polls, "one poll per group")
		}
		it.Close()
	}

	plan := &Plan{}
	src := &groupSource{plan: plan, rows: rows}
	it := &SortIter{Source: src, Sorter: srt, Plan: plan, GroupFields: 1, Data: &CursorSource{}}
	assert.Len(t, drainGroup(t, it, src), groups*size)
}

// A closed group-wise sort reads nothing more: Next reports the end.
func TestSortIter_Group_NextAfterClose(t *testing.T) {
	plan := &Plan{}
	src := &groupSource{plan: plan, rows: groupRows([]int{3, 3, 3}, false, 1)}
	it := &SortIter{Source: src, Sorter: query.MustParseSort("a", "b"), Plan: plan, GroupFields: 1}
	_, docId, _, err := it.Next()
	require.NoError(t, err)
	require.NotNil(t, docId)
	pulls := src.pulls
	it.Close()
	_, docId, _, err = it.Next()
	require.NoError(t, err)
	assert.Nil(t, docId)
	assert.Equal(t, pulls, src.pulls)
}

// The arena limit bounds one group, not the stream.
func TestSortIter_Group_ArenaLimit(t *testing.T) {
	srt := query.MustParseSort("a", "b")
	rows := groupRows([]int{2, 2, 2}, false, 4)
	// Every row packs to the same length.
	for i := range rows {
		rows[i].b, rows[i].id = "b", fmt.Sprintf("id-%02d", i)
	}
	suffix := query.MustParseSort("b")
	e := len(anyenc.AppendAnyValue(suffix.AppendKey(nil, groupDoc(rows[0])), rows[0].id))
	run := func() error {
		plan := &Plan{}
		src := &groupSource{plan: plan, rows: rows}
		it := &SortIter{Source: src, Sorter: srt, Plan: plan, GroupFields: 1}
		defer it.Close()
		for {
			_, docId, _, err := it.Next()
			if err != nil || docId == nil {
				return err
			}
		}
	}
	setSortArenaLimit(t, 2*e)
	require.NoError(t, run(), "three groups of two rows fit a limit of two rows")
	setSortArenaLimit(t, 2*e-1)
	require.ErrorIs(t, run(), errSortTooLarge)

	// A row past the limit fails the sort when its own group is collected:
	// the group before it, read to its end by then, is yielded first.
	setSortArenaLimit(t, 2*e)
	rows[2].b = strings.Repeat("x", 3*e)
	plan := &Plan{}
	src := &groupSource{plan: plan, rows: rows}
	it := &SortIter{Source: src, Sorter: srt, Plan: plan, GroupFields: 1}
	defer it.Close()
	for i := range 2 {
		_, docId, _, err := it.Next()
		require.NoError(t, err, "row %d", i)
		require.NotNil(t, docId, "row %d", i)
	}
	_, _, _, err := it.Next()
	require.ErrorIs(t, err, errSortTooLarge)
}

func TestSortIter_String(t *testing.T) {
	src := &groupSource{}
	for _, tc := range []struct {
		it   SortIter
		want string
	}{
		{SortIter{Source: src}, "group-fake -> Sort"},
		{SortIter{Source: src, TopK: 5}, "group-fake -> TopK(5)"},
		{SortIter{Source: src, GroupFields: 1}, "group-fake -> Sort(group)"},
		{SortIter{Source: src, TopK: 5, GroupFields: 2}, "group-fake -> TopK(5,group)"},
	} {
		assert.Equal(t, tc.want, tc.it.String())
	}
}
