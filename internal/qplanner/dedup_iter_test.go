package qplanner

import (
	"bytes"
	"fmt"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-store/v2/query"
)

// fakeIter is a minimal Iterator used to feed canned (key, docId) hits.
// It also emulates FetchIter's contract of populating Plan.DocParsed.
type fakeIter struct {
	hits []fakeHit
	i    int
	plan *Plan
}

type fakeHit struct {
	key   []byte
	docId []byte
	doc   *anyenc.Value
}

func (f *fakeIter) Next() ([]byte, []byte, bool, error) {
	if f.i >= len(f.hits) {
		return nil, nil, false, nil
	}
	h := f.hits[f.i]
	f.i++
	if f.plan != nil {
		f.plan.DocParsed = h.doc
	}
	// Simulate IndexIter behaviour: most CanonicalKeyDedupIter test inputs
	// represent multi-key index entries, so return multiKey=true. Tests
	// that need multiKey=false can swap in a fakeIter variant.
	return h.key, h.docId, true, nil
}

func (f *fakeIter) Close()         {}
func (f *fakeIter) String() string { return "fake" }

// encodeKey encodes a single scalar anyenc value as an index-key prefix +
// a raw docId suffix, matching the layout produced by IndexIter for a
// single-field index.
func encodeKey(val *anyenc.Value, docId string) []byte {
	out := val.MarshalTo(nil)
	return append(out, []byte(docId)...)
}

func TestCanonicalKeyDedupIter_SingleDocMultipleMatches(t *testing.T) {
	a := &anyenc.Arena{}
	arr := a.NewArray()
	arr.SetArrayItem(0, a.NewString("ai"))
	arr.SetArrayItem(1, a.NewString("theory"))
	arr.SetArrayItem(2, a.NewString("philosophy"))
	doc := a.NewObject()
	doc.Set("id", a.NewString("p1"))
	doc.Set("tags", arr)

	k1 := encodeKey(a.NewString("ai"), "p1")
	k2 := encodeKey(a.NewString("theory"), "p1")

	bs := query.Bounds{
		{Start: a.NewString("ai").MarshalTo(nil), End: a.NewString("ai").MarshalTo(nil), StartInclude: true, EndInclude: true},
		{Start: a.NewString("theory").MarshalTo(nil), End: a.NewString("theory").MarshalTo(nil), StartInclude: true, EndInclude: true},
	}

	plan := &Plan{}
	upstream := &fakeIter{
		plan: plan,
		hits: []fakeHit{
			{key: k1, docId: []byte("p1"), doc: doc},
			{key: k2, docId: []byte("p1"), doc: doc},
		},
	}

	it := &CanonicalKeyDedupIter{
		Source:    upstream,
		Plan:      plan,
		Bounds:    scanPad(bs),
		FieldPath: []string{"tags"},
	}

	var got [][]byte
	for {
		_, docId, _, err := it.Next()
		require.NoError(t, err)
		if docId == nil {
			break
		}
		got = append(got, append([]byte(nil), docId...))
	}
	assert.Equal(t, [][]byte{[]byte("p1")}, got,
		"doc p1 must be emitted exactly once (at the canonical 'ai' hit)")
}

func TestCanonicalKeyDedupIter_ReverseScan(t *testing.T) {
	a := &anyenc.Arena{}
	arr := a.NewArray()
	arr.SetArrayItem(0, a.NewString("ai"))
	arr.SetArrayItem(1, a.NewString("theory"))
	doc := a.NewObject()
	doc.Set("id", a.NewString("p1"))
	doc.Set("tags", arr)

	k2 := encodeKey(a.NewString("theory"), "p1")
	k1 := encodeKey(a.NewString("ai"), "p1")

	bs := query.Bounds{
		{Start: a.NewString("ai").MarshalTo(nil), End: a.NewString("ai").MarshalTo(nil), StartInclude: true, EndInclude: true},
		{Start: a.NewString("theory").MarshalTo(nil), End: a.NewString("theory").MarshalTo(nil), StartInclude: true, EndInclude: true},
	}

	plan := &Plan{}
	// Reverse scan order: theory first, ai second.
	upstream := &fakeIter{
		plan: plan,
		hits: []fakeHit{
			{key: k2, docId: []byte("p1"), doc: doc},
			{key: k1, docId: []byte("p1"), doc: doc},
		},
	}

	it := &CanonicalKeyDedupIter{
		Source: upstream, Plan: plan, Bounds: scanPad(bs),
		FieldPath: []string{"tags"}, Reverse: true,
	}

	var got [][]byte
	for {
		_, docId, _, err := it.Next()
		require.NoError(t, err)
		if docId == nil {
			break
		}
		got = append(got, append([]byte(nil), docId...))
	}
	assert.Equal(t, [][]byte{[]byte("p1")}, got,
		"reverse scan: emit at 'theory' (max), skip 'ai'")
}

func TestCanonicalKeyDedupIter_ScalarPassthrough(t *testing.T) {
	a := &anyenc.Arena{}
	doc := a.NewObject()
	doc.Set("id", a.NewString("p1"))
	doc.Set("status", a.NewString("draft")) // scalar, not array
	k := encodeKey(a.NewString("draft"), "p1")

	plan := &Plan{}
	upstream := &fakeIter{plan: plan, hits: []fakeHit{
		{key: k, docId: []byte("p1"), doc: doc},
	}}
	it := &CanonicalKeyDedupIter{
		Source: upstream, Plan: plan,
		FieldPath: []string{"status"},
	}

	_, docId, _, err := it.Next()
	require.NoError(t, err)
	assert.Equal(t, []byte("p1"), docId, "scalar field: always emit")

	_, docId2, _, err := it.Next()
	require.NoError(t, err)
	assert.Nil(t, docId2)
}

func TestCanonicalKeyDedupIter_RangeBounds(t *testing.T) {
	a := &anyenc.Arena{}
	arr := a.NewArray()
	arr.SetArrayItem(0, a.NewString("a"))
	arr.SetArrayItem(1, a.NewString("b"))
	arr.SetArrayItem(2, a.NewString("c"))
	doc := a.NewObject()
	doc.Set("id", a.NewString("p1"))
	doc.Set("tags", arr)

	// $gte "a", $lte "c" — single inclusive range hitting all three tags.
	bs := query.Bounds{{
		Start:        a.NewString("a").MarshalTo(nil),
		End:          a.NewString("c").MarshalTo(nil),
		StartInclude: true, EndInclude: true,
	}}

	plan := &Plan{}
	upstream := &fakeIter{plan: plan, hits: []fakeHit{
		{key: encodeKey(a.NewString("a"), "p1"), docId: []byte("p1"), doc: doc},
		{key: encodeKey(a.NewString("b"), "p1"), docId: []byte("p1"), doc: doc},
		{key: encodeKey(a.NewString("c"), "p1"), docId: []byte("p1"), doc: doc},
	}}
	it := &CanonicalKeyDedupIter{Source: upstream, Plan: plan, Bounds: scanPad(bs), FieldPath: []string{"tags"}}

	var got []string
	for {
		_, docId, _, err := it.Next()
		require.NoError(t, err)
		if docId == nil {
			break
		}
		got = append(got, string(docId))
	}
	assert.Equal(t, []string{"p1"}, got, "range bounds: emit only at canonical 'a'")
}

// The elected element can lie in any of the bounds, not in the first alone.
func TestCanonicalKeyDedupIter_LaterBounds(t *testing.T) {
	a := &anyenc.Arena{}
	var bs query.Bounds
	for _, v := range []string{"a", "b", "c", "d"} {
		key := a.NewString(v).MarshalTo(nil)
		bs = append(bs, query.Bound{Start: key, End: key, StartInclude: true, EndInclude: true})
	}
	arr := a.NewArray()
	for i, v := range []string{"x", "d", "c"} {
		arr.SetArrayItem(i, a.NewString(v))
	}
	doc := a.NewObject()
	doc.Set("id", a.NewString("p1"))
	doc.Set("tags", arr)
	for _, reverse := range []bool{false, true} {
		plan := &Plan{}
		hits := []fakeHit{
			{key: encodeKey(a.NewString("c"), "p1"), docId: []byte("p1"), doc: doc},
			{key: encodeKey(a.NewString("d"), "p1"), docId: []byte("p1"), doc: doc},
		}
		if reverse {
			slices.Reverse(hits)
		}
		it := &CanonicalKeyDedupIter{Source: &fakeIter{plan: plan, hits: hits}, Plan: plan, Bounds: scanPad(bs), FieldPath: []string{"tags"}, Reverse: reverse}
		key, docId, _, err := it.Next()
		require.NoError(t, err)
		assert.Equal(t, hits[0].key, key, "reverse %t", reverse)
		assert.Equal(t, "p1", string(docId), "reverse %t", reverse)
		_, docId, _, err = it.Next()
		require.NoError(t, err)
		assert.Nil(t, docId, "reverse %t", reverse)
	}
}

func TestCanonicalKeyDedupIter_NoBounds(t *testing.T) {
	// A pure Sort("tags") with no filter produces an IndexScan with empty
	// bounds. Every array element qualifies; canonical = min of the whole array.
	a := &anyenc.Arena{}
	arr := a.NewArray()
	arr.SetArrayItem(0, a.NewString("c"))
	arr.SetArrayItem(1, a.NewString("a"))
	arr.SetArrayItem(2, a.NewString("b"))
	doc := a.NewObject()
	doc.Set("id", a.NewString("p1"))
	doc.Set("tags", arr)

	plan := &Plan{}
	// Scan order: a, b, c (index entries are sorted).
	upstream := &fakeIter{plan: plan, hits: []fakeHit{
		{key: encodeKey(a.NewString("a"), "p1"), docId: []byte("p1"), doc: doc},
		{key: encodeKey(a.NewString("b"), "p1"), docId: []byte("p1"), doc: doc},
		{key: encodeKey(a.NewString("c"), "p1"), docId: []byte("p1"), doc: doc},
	}}
	it := &CanonicalKeyDedupIter{Source: upstream, Plan: plan, FieldPath: []string{"tags"}}

	var got []string
	for {
		_, docId, _, err := it.Next()
		require.NoError(t, err)
		if docId == nil {
			break
		}
		got = append(got, string(docId))
	}
	assert.Equal(t, []string{"p1"}, got,
		"no bounds: emit only at canonical 'a' (min of whole array)")
}

func TestCanonicalKeyDedupIter_MultipleDocs(t *testing.T) {
	a := &anyenc.Arena{}

	mkDoc := func(id string, tags ...string) *anyenc.Value {
		arr := a.NewArray()
		for i, tg := range tags {
			arr.SetArrayItem(i, a.NewString(tg))
		}
		d := a.NewObject()
		d.Set("id", a.NewString(id))
		d.Set("tags", arr)
		return d
	}
	p1 := mkDoc("p1", "a", "b", "c")
	p2 := mkDoc("p2", "a")

	// Bounds {a,b,c}. p1 produces 3 hits, p2 produces 1.
	bs := query.Bounds{
		{Start: a.NewString("a").MarshalTo(nil), End: a.NewString("a").MarshalTo(nil), StartInclude: true, EndInclude: true},
		{Start: a.NewString("b").MarshalTo(nil), End: a.NewString("b").MarshalTo(nil), StartInclude: true, EndInclude: true},
		{Start: a.NewString("c").MarshalTo(nil), End: a.NewString("c").MarshalTo(nil), StartInclude: true, EndInclude: true},
	}

	// Scan order (sorted by key): a/p1, a/p2, b/p1, c/p1.
	plan := &Plan{}
	upstream := &fakeIter{plan: plan, hits: []fakeHit{
		{key: encodeKey(a.NewString("a"), "p1"), docId: []byte("p1"), doc: p1},
		{key: encodeKey(a.NewString("a"), "p2"), docId: []byte("p2"), doc: p2},
		{key: encodeKey(a.NewString("b"), "p1"), docId: []byte("p1"), doc: p1},
		{key: encodeKey(a.NewString("c"), "p1"), docId: []byte("p1"), doc: p1},
	}}
	it := &CanonicalKeyDedupIter{
		Source: upstream, Plan: plan, Bounds: scanPad(bs),
		FieldPath: []string{"tags"},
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
	assert.Equal(t, []string{"p1", "p2"}, got)
}

// TestDocDedup_ConsumerSideForCompoundMultiKey replaces the dropped
// SeenSetDedupIter test. Compound multi-key dedup now happens at the
// consumer side via DocDedup applied to the multiKey flag emitted by
// upstream iterators. This pins the same end-to-end behaviour: a stream
// containing duplicate docIds (multiKey=true) collapses to one emission
// per docId; multiKey=false entries pass through unconditionally.
func TestDocDedup_ConsumerSideForCompoundMultiKey(t *testing.T) {
	upstream := &fakeIter{hits: []fakeHit{
		{key: []byte("k1"), docId: []byte("p1")},
		{key: []byte("k2"), docId: []byte("p2")},
		{key: []byte("k3"), docId: []byte("p1")}, // dup
		{key: []byte("k4"), docId: []byte("p2")}, // dup
	}}
	// fakeIter returns multiKey=true (simulating IndexIter on a multi-key
	// compound index), so DocDedup must collapse the duplicates.
	var dedup DocDedup
	var got []string
	for {
		_, docId, mk, err := upstream.Next()
		require.NoError(t, err)
		if docId == nil {
			break
		}
		if !dedup.Accept(docId, mk) {
			continue
		}
		got = append(got, string(docId))
	}
	assert.Equal(t, []string{"p1", "p2"}, got)
}

// --- Coverage tests from dedup_iter_coverage_test.go ---

// TestCanonicalKeyDedupIter_Coverage_NilPlanPassthrough verifies that when
// Plan is nil (no access to DocParsed) the iterator passes upstream hits
// through unchanged. Covers the defensive nil-Plan branch at
// internal/qplanner/dedup_iter.go:59-61.
func TestCanonicalKeyDedupIter_Coverage_NilPlanPassthrough(t *testing.T) {
	a := &anyenc.Arena{}

	// Three arbitrary hits on two docs, no Plan/DocParsed available.
	upstream := &fakeIter{
		hits: []fakeHit{
			{key: encodeKey(a.NewString("a"), "p1"), docId: []byte("p1"), doc: nil},
			{key: encodeKey(a.NewString("b"), "p2"), docId: []byte("p2"), doc: nil},
			{key: encodeKey(a.NewString("c"), "p1"), docId: []byte("p1"), doc: nil},
		},
	}

	it := &CanonicalKeyDedupIter{
		Source:    upstream,
		Plan:      nil, // the scenario under test
		FieldPath: []string{"tags"},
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
	assert.Equal(t, []string{"p1", "p2", "p1"}, got,
		"nil Plan: every upstream hit must pass through unchanged")
}

// TestCanonicalKeyDedupIter_Coverage_NilDocParsedPassthrough verifies the
// defensive branch when Plan is non-nil but Plan.DocParsed is nil — the
// iterator cannot see the array, so it passes through.
func TestCanonicalKeyDedupIter_Coverage_NilDocParsedPassthrough(t *testing.T) {
	a := &anyenc.Arena{}

	// fakeIter populates Plan.DocParsed from hit.doc — here we set doc=nil
	// so that DocParsed remains nil after the upstream call.
	plan := &Plan{}
	upstream := &fakeIter{
		plan: plan,
		hits: []fakeHit{
			{key: encodeKey(a.NewString("a"), "p1"), docId: []byte("p1"), doc: nil},
			{key: encodeKey(a.NewString("b"), "p2"), docId: []byte("p2"), doc: nil},
		},
	}

	it := &CanonicalKeyDedupIter{
		Source:    upstream,
		Plan:      plan,
		FieldPath: []string{"tags"},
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
	assert.Equal(t, []string{"p1", "p2"}, got,
		"nil DocParsed: every upstream hit must pass through unchanged")
}

// TestCanonicalKeyDedupIter_Coverage_EmptyArrayWithBounds verifies the
// length-0 array combined with non-empty bounds branch at
// internal/qplanner/dedup_iter.go:68-88.
// When the array is [] and bounds are non-empty, no element can match;
// the iterator must pass through conservatively (it.best stays empty).
func TestCanonicalKeyDedupIter_Coverage_EmptyArrayWithBounds(t *testing.T) {
	a := &anyenc.Arena{}

	// Build doc: {"id":"p1","tags":[]}
	arr := a.NewArray()
	doc := a.NewObject()
	doc.Set("id", a.NewString("p1"))
	doc.Set("tags", arr)

	// bounds: tags $in ["a"]
	bs := query.Bounds{
		{
			Start:        a.NewString("a").MarshalTo(nil),
			End:          a.NewString("a").MarshalTo(nil),
			StartInclude: true, EndInclude: true,
		},
	}

	plan := &Plan{}
	// Upstream emits one hit (as a real btree would not — but tests the
	// defensive path). Key prefix = "a", docId = "p1".
	upstream := &fakeIter{
		plan: plan,
		hits: []fakeHit{
			{key: encodeKey(a.NewString("a"), "p1"), docId: []byte("p1"), doc: doc},
		},
	}

	it := &CanonicalKeyDedupIter{
		Source:    upstream,
		Plan:      plan,
		Bounds:    scanPad(bs),
		FieldPath: []string{"tags"},
	}

	// Per dedup_iter.go:85-88, when no array element hits the bounds the
	// iterator passes through conservatively (best stays empty).
	_, docId, _, err := it.Next()
	require.NoError(t, err)
	assert.Equal(t, []byte("p1"), docId,
		"empty array vs non-empty bounds: conservative passthrough")

	// Ensure drained.
	_, docId2, _, err := it.Next()
	require.NoError(t, err)
	assert.Nil(t, docId2)
}

// TestCanonicalKeyDedupIter_Coverage_ArrayAllOutsideBounds verifies graceful
// handling when the upstream emits a doc whose array values all fall outside
// the query bounds. Covers the "no element in bounds" path at
// internal/qplanner/dedup_iter.go:69-88.
func TestCanonicalKeyDedupIter_Coverage_ArrayAllOutsideBounds(t *testing.T) {
	a := &anyenc.Arena{}

	// Doc tags = ["a","b","c"], bounds $in ["x","y"] — no overlap.
	arr := a.NewArray()
	arr.SetArrayItem(0, a.NewString("a"))
	arr.SetArrayItem(1, a.NewString("b"))
	arr.SetArrayItem(2, a.NewString("c"))
	doc := a.NewObject()
	doc.Set("id", a.NewString("p1"))
	doc.Set("tags", arr)

	bs := query.Bounds{
		{Start: a.NewString("x").MarshalTo(nil), End: a.NewString("x").MarshalTo(nil), StartInclude: true, EndInclude: true},
		{Start: a.NewString("y").MarshalTo(nil), End: a.NewString("y").MarshalTo(nil), StartInclude: true, EndInclude: true},
	}

	plan := &Plan{}
	// Stage a hit whose fieldVal differs from any bound entry.
	upstream := &fakeIter{
		plan: plan,
		hits: []fakeHit{
			{key: encodeKey(a.NewString("a"), "p1"), docId: []byte("p1"), doc: doc},
		},
	}

	it := &CanonicalKeyDedupIter{
		Source:    upstream,
		Plan:      plan,
		Bounds:    scanPad(bs),
		FieldPath: []string{"tags"},
	}

	// Conservative passthrough: emit the hit even though the doc's array
	// has no in-bounds element.
	_, docId, _, err := it.Next()
	require.NoError(t, err)
	assert.Equal(t, []byte("p1"), docId,
		"all array values outside bounds: conservative passthrough")

	_, docId2, _, err := it.Next()
	require.NoError(t, err)
	assert.Nil(t, docId2)
}

// TestCanonicalKeyDedupIter_Coverage_ReverseExclusiveBounds verifies that
// reverse-scan with exclusive bounds (tags $gt "a" $lt "z") emits exactly
// the maximum in-bounds element and suppresses duplicates.
// Covers internal/qplanner/dedup_iter.go:80-83.
func TestCanonicalKeyDedupIter_Coverage_ReverseExclusiveBounds(t *testing.T) {
	a := &anyenc.Arena{}

	// Doc tags include an element strictly below "a", two in-range, and
	// one strictly at the excluded end "z".
	arr := a.NewArray()
	arr.SetArrayItem(0, a.NewString("a")) // excluded by $gt
	arr.SetArrayItem(1, a.NewString("b")) // included
	arr.SetArrayItem(2, a.NewString("y")) // included (canonical max in reverse)
	arr.SetArrayItem(3, a.NewString("z")) // excluded by $lt
	doc := a.NewObject()
	doc.Set("id", a.NewString("p1"))
	doc.Set("tags", arr)

	// tags $gt "a" $lt "z": exclusive on both ends.
	bs := query.Bounds{
		{
			Start:        a.NewString("a").MarshalTo(nil),
			End:          a.NewString("z").MarshalTo(nil),
			StartInclude: false,
			EndInclude:   false,
		},
	}

	plan := &Plan{}
	// Reverse scan order: btree yields keys in descending order, so for a
	// single doc with tags b,y the cursor sees y first, then b.
	upstream := &fakeIter{
		plan: plan,
		hits: []fakeHit{
			{key: encodeKey(a.NewString("y"), "p1"), docId: []byte("p1"), doc: doc},
			{key: encodeKey(a.NewString("b"), "p1"), docId: []byte("p1"), doc: doc},
		},
	}

	it := &CanonicalKeyDedupIter{
		Source:    upstream,
		Plan:      plan,
		Bounds:    scanPad(bs),
		FieldPath: []string{"tags"},
		Reverse:   true,
	}

	// Emit at the canonical (max-in-bounds) hit, skip the rest.
	k1, docId, _, err := it.Next()
	require.NoError(t, err)
	require.Equal(t, []byte("p1"), docId)
	// The emitted key must be the "y" hit (canonical maximum under reverse).
	expectedKey := encodeKey(a.NewString("y"), "p1")
	assert.Equal(t, expectedKey, k1,
		"reverse + exclusive bounds: emit at canonical max ('y'), skip 'b'")

	_, docId2, _, err := it.Next()
	require.NoError(t, err)
	assert.Nil(t, docId2, "'b' must be skipped as non-canonical in reverse")
}

// The canonical element is the one whose entry the scan meets first, in the
// order the index stores the entries. On a descending field the encoding of
// "ab" is a prefix of that of "ab\x00" and sorts below it bare, while the
// entries of "ab" sort above those of "ab\x00".
func TestCanonicalKeyDedupIter_NulContinuation(t *testing.T) {
	a := &anyenc.Arena{}
	short, long := a.NewString("ab"), a.NewString("ab\x00")
	arr := a.NewArray()
	arr.SetArrayItem(0, short)
	arr.SetArrayItem(1, long)
	doc := a.NewObject()
	doc.Set("id", a.NewString("p1"))
	doc.Set("tags", arr)

	for _, fieldReverse := range []bool{false, true} {
		key := func(v *anyenc.Value) []byte {
			var k []byte
			if fieldReverse {
				k = anyenc.Tuple(nil).AppendInverted(v)
			} else {
				k = v.MarshalTo(nil)
			}
			return append(k, "p1"...)
		}
		// The document's two entries in stored order.
		entries := [][]byte{key(short), key(long)}
		slices.SortFunc(entries, bytes.Compare)
		for _, reverse := range []bool{false, true} {
			name := fmt.Sprintf("fieldReverse=%v reverse=%v", fieldReverse, reverse)
			scan := slices.Clone(entries)
			if reverse {
				slices.Reverse(scan)
			}
			plan := &Plan{}
			it := &CanonicalKeyDedupIter{
				Source: &fakeIter{plan: plan, hits: []fakeHit{
					{key: scan[0], docId: []byte("p1"), doc: doc},
					{key: scan[1], docId: []byte("p1"), doc: doc},
				}},
				Plan:         plan,
				FieldPath:    []string{"tags"},
				Reverse:      reverse,
				FieldReverse: fieldReverse,
			}
			got, docId, _, err := it.Next()
			require.NoError(t, err, name)
			require.NotNil(t, docId, name)
			assert.Equal(t, scan[0], got, "%s: the first entry the scan meets is the canonical one", name)
			_, docId, _, err = it.Next()
			require.NoError(t, err, name)
			assert.Nil(t, docId, "%s: the document is emitted once", name)
		}
	}
}

// TestDocDedup_HashSetStress exercises the consumer-side DocDedup helper
// with enough hits and distinct keys to trigger map growth. Replaces the
// previous SeenSetDedupIter stress test now that compound multi-key
// dedup runs at the consumer.
func TestDocDedup_HashSetStress(t *testing.T) {
	a := &anyenc.Arena{}

	const distinctDocs = 100
	const hitsPerDoc = 15 // 1500 total hits, 100 distinct docIds

	hits := make([]fakeHit, 0, distinctDocs*hitsPerDoc)
	for r := 0; r < hitsPerDoc; r++ {
		for d := 0; d < distinctDocs; d++ {
			docId := fmt.Sprintf("doc%03d", d)
			keyStr := fmt.Sprintf("r%02d_%s", r, docId)
			obj := a.NewObject()
			obj.Set("id", a.NewString(docId))
			hits = append(hits, fakeHit{
				key:   encodeKey(a.NewString(keyStr), docId),
				docId: []byte(docId),
				doc:   obj,
			})
		}
	}

	// fakeIter returns multiKey=true so DocDedup is forced to engage.
	upstream := &fakeIter{hits: hits}

	var dedup DocDedup
	seen := make(map[string]int)
	for {
		_, docId, mk, err := upstream.Next()
		require.NoError(t, err)
		if docId == nil {
			break
		}
		if !dedup.Accept(docId, mk) {
			continue
		}
		seen[string(docId)]++
	}

	require.Len(t, seen, distinctDocs, "must yield exactly 100 distinct docIds")
	for docId, count := range seen {
		require.Equal(t, 1, count, "docId %q must be emitted exactly once (got %d)", docId, count)
	}
}

// mkIter is a stub source with per-hit multiKey flags, mirroring what
// IndexIter emits from the per-entry value byte on a compound multikey index.
type mkIter struct {
	hits []mkHit
	i    int
}

type mkHit struct {
	docId    string
	multiKey bool
}

func (f *mkIter) Next() ([]byte, []byte, bool, error) {
	if f.i >= len(f.hits) {
		return nil, nil, false, nil
	}
	h := f.hits[f.i]
	f.i++
	return []byte("k" + h.docId), []byte(h.docId), h.multiKey, nil
}
func (f *mkIter) Close()         {}
func (f *mkIter) String() string { return "mk" }

func TestDocDedupIter(t *testing.T) {
	drain := func(it *DocDedupIter) (ids []string) {
		for {
			_, docId, mk, err := it.Next()
			require.NoError(t, err)
			if docId == nil {
				return
			}
			assert.False(t, mk, "DocDedupIter must emit multiKey=false")
			ids = append(ids, string(docId))
		}
	}

	t.Run("multikey duplicates collapse to first occurrence", func(t *testing.T) {
		src := &mkIter{hits: []mkHit{
			{"d1", true}, {"d2", true}, {"d1", true}, {"d3", false}, {"d1", true}, {"d2", true},
		}}
		it := &DocDedupIter{Source: src}
		assert.Equal(t, []string{"d1", "d2", "d3"}, drain(it))
	})

	t.Run("scalar stream passes through with no map", func(t *testing.T) {
		src := &mkIter{hits: []mkHit{{"a", false}, {"b", false}, {"a", false}}}
		it := &DocDedupIter{Source: src}
		// multiKey=false is a hard uniqueness guarantee from the source; the
		// duplicate "a" here deliberately violates it to prove the fast path
		// does not dedup (and allocates no seen-set).
		assert.Equal(t, []string{"a", "b", "a"}, drain(it))
		assert.Nil(t, it.dedup.seen, "scalar entries must not allocate the seen-set")
	})

	t.Run("skipOffset delegates to an offsetSkipper source", func(t *testing.T) {
		src := &fakeSkipIter{remainder: 1}
		it := &DocDedupIter{Source: src}
		rem, err := it.skipOffset(3)
		require.NoError(t, err)
		assert.Equal(t, 1, rem)
		assert.Equal(t, 1, src.skipCalls)
		assert.Equal(t, 3, src.lastSkipN)
	})

	t.Run("skipOffset without a skipper source skips nothing", func(t *testing.T) {
		it := &DocDedupIter{Source: &mkIter{}}
		rem, err := it.skipOffset(4)
		require.NoError(t, err)
		assert.Equal(t, 4, rem)
	})

	t.Run("close propagates", func(t *testing.T) {
		tr := &closeTrackingIter{}
		(&DocDedupIter{Source: tr}).Close()
		assert.Equal(t, 1, tr.closed)
	})

	t.Run("string", func(t *testing.T) {
		it := &DocDedupIter{Source: &mkIter{}}
		assert.Equal(t, "mk -> Dedup(docid)", it.String())
	})
}

// scanPad applies the planner's full-key pads (AdjustBoundsForNonUnique,
// padForwardBounds): the iterator tests elements as least keys against the
// SCAN bounds, exactly as it is wired in the plan.
func scanPad(bs query.Bounds) query.Bounds {
	out := make(query.Bounds, len(bs))
	copy(out, bs)
	return padForwardBounds(AdjustBoundsForNonUnique(out))
}
