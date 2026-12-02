package query

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-store/v2/anyenc"
)

func newBoundKey(v any) (k anyenc.Tuple) {
	return anyenc.AppendAnyValue(nil, v)
}

// TestBounds_PadInclusiveEnds pins that the bulk pad equals the per-bound
// PadInclusiveEnd — keys, inclusivity, the pad mark Explain renders — and
// allocates once for the whole set.
func TestBounds_PadInclusiveEnds(t *testing.T) {
	// Keys with cap == len, as the filter's bounds arrive.
	exact := func(v any) anyenc.Tuple {
		k := newBoundKey(v)
		return k[:len(k):len(k)]
	}
	mk := func() Bounds {
		var bs Bounds
		for i := range 100 {
			k := exact(i)
			bs = append(bs, Bound{Start: k, End: k, StartInclude: true, EndInclude: true})
		}
		// An exclusive End and an open End stay as they are.
		bs = append(bs, Bound{Start: exact(200), End: exact(201), StartInclude: true})
		bs = append(bs, Bound{Start: exact(300), StartInclude: true})
		// An End with spare capacity is padded where it is.
		spare := append(make(anyenc.Tuple, 0, 16), newBoundKey(400)...)
		bs = append(bs, Bound{Start: spare, End: spare, StartInclude: true, EndInclude: true})
		return bs
	}
	want := mk()
	for i := range want {
		if len(want[i].End) > 0 && want[i].EndInclude {
			want[i] = want[i].PadInclusiveEnd()
		}
	}
	got := mk().PadInclusiveEnds()
	require.Equal(t, len(want), len(got))
	for i := range want {
		assert.Equal(t, want[i].End, got[i].End, "bound %d", i)
		assert.Equal(t, want[i].EndInclude, got[i].EndInclude, "bound %d", i)
		assert.Equal(t, want[i].endPad, got[i].endPad, "bound %d", i)
		assert.Equal(t, want[i].String(), got[i].String(), "bound %d", i)
	}
	last := got[len(got)-1]
	assert.Same(t, &last.Start[0], &last.End[0], "spare capacity is used in place")

	// Each End padded into the shared buffer is capped at its own length, so
	// an append to one never writes into the next.
	next := append(anyenc.Tuple(nil), got[1].End...)
	_ = append(got[0].End, 0xaa, 0xbb)
	assert.Equal(t, next, got[1].End)

	sets := make([]Bounds, 11)
	for i := range sets {
		sets[i] = mk()
	}
	n := 0
	allocs := testing.AllocsPerRun(10, func() {
		sets[n].PadInclusiveEnds()
		n++
	})
	assert.Equal(t, 1.0, allocs, "one buffer for every padded End")
}

type boundTestCase struct {
	unmerged Bounds
	expected string
}

var boundTestData = []boundTestCase{
	{
		unmerged: Bounds{
			{Start: nil, End: newBoundKey(10)},
			{Start: newBoundKey(5), End: newBoundKey(15)},
		},
		expected: `Bounds{[-inf,'15')}`,
	},
	{
		unmerged: Bounds{
			{Start: newBoundKey(1), End: newBoundKey(2)},
			{Start: newBoundKey(2), End: newBoundKey(3)},
		},
		expected: `Bounds{('1','2'),('2','3')}`,
	},
	{
		unmerged: Bounds{
			{Start: newBoundKey(2), End: newBoundKey(3)},
			{Start: newBoundKey(1), End: newBoundKey(2)},
		},
		expected: `Bounds{('1','2'),('2','3')}`,
	},
	{
		unmerged: Bounds{
			{Start: newBoundKey(1), End: newBoundKey(2), EndInclude: true},
			{Start: newBoundKey(2), End: newBoundKey(3)},
		},
		expected: `Bounds{('1','3')}`,
	},
	{
		unmerged: Bounds{
			{Start: newBoundKey(2), End: newBoundKey(3), StartInclude: true},
			{Start: newBoundKey(1), End: newBoundKey(2)},
		},
		expected: `Bounds{('1','3')}`,
	},
	{
		unmerged: Bounds{
			{Start: newBoundKey(1), End: newBoundKey(10)},
			{Start: newBoundKey(1), End: newBoundKey(2)},
		},
		expected: `Bounds{('1','10')}`,
	},
	{
		unmerged: Bounds{
			{Start: newBoundKey(1), End: newBoundKey(10)},
			{Start: newBoundKey(8), End: nil},
		},
		expected: `Bounds{('1',inf]}`,
	},
	{
		unmerged: Bounds{
			{Start: newBoundKey(1), End: newBoundKey(10), StartInclude: true},
			{Start: newBoundKey(8), End: nil},
		},
		expected: `Bounds{['1',inf]}`,
	},
	{
		unmerged: Bounds{
			{Start: newBoundKey(1), End: newBoundKey(10), StartInclude: true},
			{Start: newBoundKey(8), End: newBoundKey(11), EndInclude: true},
		},
		expected: `Bounds{['1','11']}`,
	},
	{
		unmerged: Bounds{
			{Start: newBoundKey(1), End: newBoundKey(2), StartInclude: true},
			{Start: newBoundKey(4), End: newBoundKey(5), EndInclude: true},
		},
		expected: `Bounds{['1','2'),('4','5']}`,
	},
	{
		unmerged: Bounds{
			{Start: newBoundKey(1), End: nil},
			{Start: nil, End: newBoundKey(2)},
		},
		expected: `Bounds{[-inf,inf]}`,
	},
	{
		unmerged: Bounds{
			{Start: newBoundKey(1), End: newBoundKey(3)},
			{Start: newBoundKey(5), End: newBoundKey(7)},
			{Start: newBoundKey(2), End: newBoundKey(6)},
		},
		expected: `Bounds{('1','7')}`,
	},
}

func TestBounds_Append(t *testing.T) {
	for _, tc := range boundTestData {
		t.Run(tc.expected, func(t *testing.T) {
			var bs Bounds
			for _, b := range tc.unmerged {
				bs = bs.Append(b)
			}
			assert.Equal(t, tc.expected, bs.String())
		})
	}
}

func TestBounds_SortAndMerge(t *testing.T) {
	for _, tc := range boundTestData {
		t.Run(tc.expected, func(t *testing.T) {
			bs := make(Bounds, len(tc.unmerged))
			copy(bs, tc.unmerged)
			bs = bs.SortAndMerge()
			assert.Equal(t, tc.expected, bs.String())
		})
	}
}

func TestBounds_Append_NoAliasing(t *testing.T) {
	// Verify Append doesn't corrupt prior data through shared backing array
	original := Bounds{
		{Start: newBoundKey(1), End: newBoundKey(2), StartInclude: true, EndInclude: true},
		{Start: newBoundKey(5), End: newBoundKey(6), StartInclude: true, EndInclude: true},
	}
	// Save a copy of original[0] for later comparison
	origStart := make([]byte, len(original[0].Start))
	copy(origStart, original[0].Start)

	// Append a non-overlapping bound
	result := original.Append(Bound{
		Start: newBoundKey(10), End: newBoundKey(11),
		StartInclude: true, EndInclude: true,
	})

	assert.Len(t, result, 3)
	// Original should be untouched
	assert.Equal(t, origStart, []byte(original[0].Start))
	assert.Len(t, original, 2)
}

func BenchmarkBounds_Append(b *testing.B) {
	benchAppend := func(b *testing.B, n int) {
		points := make(Bounds, n)
		for i := range points {
			k := newBoundKey(i * 2) // non-overlapping
			points[i] = Bound{Start: k, End: k, StartInclude: true, EndInclude: true}
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			var bs Bounds
			for _, p := range points {
				bs = bs.Append(p)
			}
		}
	}
	b.Run("10_points", func(b *testing.B) { benchAppend(b, 10) })
	b.Run("100_points", func(b *testing.B) { benchAppend(b, 100) })
	b.Run("500_points", func(b *testing.B) { benchAppend(b, 500) })
}

func BenchmarkBounds_SortAndMerge(b *testing.B) {
	benchSAM := func(b *testing.B, n int) {
		points := make(Bounds, n)
		for i := range points {
			k := newBoundKey(i * 2) // non-overlapping
			points[i] = Bound{Start: k, End: k, StartInclude: true, EndInclude: true}
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			bs := make(Bounds, n)
			copy(bs, points)
			bs.SortAndMerge()
		}
	}
	b.Run("10_points", func(b *testing.B) { benchSAM(b, 10) })
	b.Run("100_points", func(b *testing.B) { benchSAM(b, 100) })
	b.Run("500_points", func(b *testing.B) { benchSAM(b, 500) })
}

func TestBounds_Contains(t *testing.T) {
	mk := func(start, end string, si, ei bool) Bound {
		return Bound{Start: []byte(start), End: []byte(end), StartInclude: si, EndInclude: ei}
	}

	t.Run("point bound", func(t *testing.T) {
		bs := Bounds{mk("a", "a", true, true)}
		assert.True(t, bs.Contains([]byte("a")))
		assert.False(t, bs.Contains([]byte("b")))
	})

	t.Run("disjoint ranges", func(t *testing.T) {
		bs := Bounds{mk("a", "a", true, true), mk("c", "c", true, true)}
		assert.True(t, bs.Contains([]byte("a")))
		assert.True(t, bs.Contains([]byte("c")))
		assert.False(t, bs.Contains([]byte("b")))
	})

	t.Run("exclusive open range", func(t *testing.T) {
		bs := Bounds{mk("a", "c", false, false)}
		assert.False(t, bs.Contains([]byte("a")))
		assert.True(t, bs.Contains([]byte("b")))
		assert.False(t, bs.Contains([]byte("c")))
	})

	t.Run("unbounded end", func(t *testing.T) {
		bs := Bounds{{Start: []byte("a"), StartInclude: true}}
		assert.True(t, bs.Contains([]byte("z")))
		assert.False(t, bs.Contains([]byte{}))
	})

	t.Run("unbounded start", func(t *testing.T) {
		bs := Bounds{{End: []byte("m"), EndInclude: true}}
		assert.True(t, bs.Contains([]byte("a")))
		assert.True(t, bs.Contains([]byte("m")))
		assert.False(t, bs.Contains([]byte("z")))
	})
}

// --- Coverage tests from bound_coverage_test.go ---

// TestBounds_Contains_Coverage_EmptyBounds asserts that an empty Bounds{}
// reports Contains=false for any value. Covers query/bound.go:192-198.
// The loop body never executes, so the method returns false.
func TestBounds_Contains_Coverage_EmptyBounds(t *testing.T) {
	var empty Bounds
	assert.False(t, empty.Contains([]byte("a")),
		"empty Bounds{} must not contain any value")
	assert.False(t, empty.Contains(nil),
		"empty Bounds{} must not contain nil")
	assert.False(t, empty.Contains([]byte{}),
		"empty Bounds{} must not contain empty byte slice")

	// Explicit zero-length literal behaves identically.
	assert.False(t, Bounds{}.Contains([]byte("a")),
		"Bounds{} literal must not contain any value")
}

func TestBounds_Intersect(t *testing.T) {
	// pt builds an inclusive point bound [v,v].
	pt := func(v any) Bound {
		k := newBoundKey(v)
		return Bound{Start: k, End: k, StartInclude: true, EndInclude: true}
	}
	// rng builds a range bound; nil lo/hi means -inf/+inf.
	rng := func(lo, hi any, si, ei bool) Bound {
		var s, e anyenc.Tuple
		if lo != nil {
			s = newBoundKey(lo)
		}
		if hi != nil {
			e = newBoundKey(hi)
		}
		return Bound{Start: s, End: e, StartInclude: si, EndInclude: ei}
	}

	assertBounds := func(t *testing.T, want, got Bounds) {
		t.Helper()
		if !assert.Equal(t, len(want), len(got),
			"bound count mismatch: got %s, want %s", got.String(), want.String()) {
			return
		}
		for i := range want {
			assert.Equalf(t, []byte(want[i].Start), []byte(got[i].Start),
				"bound %d Start (got %s want %s)", i, got.String(), want.String())
			assert.Equalf(t, []byte(want[i].End), []byte(got[i].End),
				"bound %d End (got %s want %s)", i, got.String(), want.String())
			assert.Equalf(t, want[i].StartInclude, got[i].StartInclude,
				"bound %d StartInclude (got %s want %s)", i, got.String(), want.String())
			assert.Equalf(t, want[i].EndInclude, got[i].EndInclude,
				"bound %d EndInclude (got %s want %s)", i, got.String(), want.String())
		}
	}

	cases := []struct {
		name string
		a, b Bounds
		want Bounds
	}{
		{"point∩point equal → point", Bounds{pt(5)}, Bounds{pt(5)}, Bounds{pt(5)}},
		{"point∩point disjoint → empty", Bounds{pt(5)}, Bounds{pt(7)}, Bounds{}},
		{"point∩range inside → point", Bounds{pt(5)}, Bounds{rng(1, 10, true, true)}, Bounds{pt(5)}},
		{"point∩range outside → empty", Bounds{pt(5)}, Bounds{rng(10, 20, true, true)}, Bounds{}},
		{"range∩range overlap → intersection", Bounds{rng(1, 10, true, true)}, Bounds{rng(5, 15, true, true)}, Bounds{rng(5, 10, true, true)}},
		{"range∩range disjoint → empty", Bounds{rng(1, 5, true, true)}, Bounds{rng(10, 15, true, true)}, Bounds{}},
		{"multi-bound cross-product", Bounds{pt(1), pt(5), pt(10)}, Bounds{rng(5, nil, true, false)}, Bounds{pt(5), pt(10)}},
		{"open-ended -inf/+inf", Bounds{rng(nil, 10, false, true)}, Bounds{rng(5, nil, true, false)}, Bounds{rng(5, 10, true, true)}},
		{"exclusivity equal endpoints, both include → point", Bounds{rng(1, 5, true, true)}, Bounds{rng(5, 10, true, true)}, Bounds{pt(5)}},
		{"exclusivity equal endpoints, one excludes → empty", Bounds{rng(1, 5, true, false)}, Bounds{rng(5, 10, true, true)}, Bounds{}},
		{"empty left → empty", Bounds{}, Bounds{pt(5)}, Bounds{}},
		{"empty right → empty", Bounds{pt(5)}, Bounds{}, Bounds{}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assertBounds(t, tc.want, tc.a.Intersect(tc.b))
			// Intersection is commutative.
			assertBounds(t, tc.want, tc.b.Intersect(tc.a))
		})
	}
}

func TestBounds_SortedDisjoint(t *testing.T) {
	mk := func(start, end string, si, ei bool) Bound {
		return Bound{Start: []byte(start), End: []byte(end), StartInclude: si, EndInclude: ei}
	}
	assert.True(t, Bounds(nil).SortedDisjoint())
	assert.True(t, Bounds{mk("a", "a", true, true)}.SortedDisjoint())
	assert.True(t, Bounds{mk("a", "a", true, true), mk("c", "c", true, true)}.SortedDisjoint())
	// Touching at a shared endpoint is treated as non-canonical either way —
	// SortAndMerge coalesces adjacent bounds, so a canonical set never
	// contains them, and rejecting them here only routes the caller to the
	// assumption-free linear Contains.
	assert.False(t, Bounds{mk("a", "b", true, true), mk("b", "c", true, true)}.SortedDisjoint())
	assert.False(t, Bounds{mk("a", "b", true, false), mk("b", "c", true, true)}.SortedDisjoint())
	// Out of order.
	assert.False(t, Bounds{mk("c", "c", true, true), mk("a", "a", true, true)}.SortedDisjoint())
	// Genuine overlap.
	assert.False(t, Bounds{mk("a", "m", true, true), mk("d", "z", true, true)}.SortedDisjoint())
	// Unbounded end overlaps everything after it.
	assert.False(t, Bounds{{Start: []byte("a"), StartInclude: true}, mk("c", "d", true, true)}.SortedDisjoint())
}

// ContainsSorted must agree with the linear Contains on every canonical set —
// its precondition (SortedDisjoint) is what the fuzz below relies on.
func TestBounds_ContainsSorted(t *testing.T) {
	mk := func(start, end string, si, ei bool) Bound {
		return Bound{Start: []byte(start), End: []byte(end), StartInclude: si, EndInclude: ei}
	}
	sets := []Bounds{
		nil,
		{mk("a", "a", true, true)},
		{mk("a", "a", true, true), mk("c", "c", true, true), mk("e", "e", true, true)},
		{mk("a", "c", false, false), mk("e", "g", true, true)},
		{{End: []byte("c"), EndInclude: false}, mk("e", "g", true, true), {Start: []byte("m"), StartInclude: false}},
	}
	vals := []string{"", "a", "a0", "b", "c", "d", "e", "f", "g", "h", "m", "n", "z"}
	for si, bs := range sets {
		if !bs.SortedDisjoint() {
			t.Fatalf("set %d not canonical", si)
		}
		for _, v := range vals {
			assert.Equal(t, bs.Contains([]byte(v)), bs.ContainsSorted([]byte(v)),
				"set %d, val %q", si, v)
		}
	}
}

// Randomized agreement between Contains and ContainsSorted over canonical sets
// built by SortAndMerge from arbitrary point/range bounds.
func TestBounds_ContainsSorted_Randomized(t *testing.T) {
	rnd := uint64(12345)
	next := func(n int) int {
		rnd = rnd*6364136223846793005 + 1442695040888963407
		return int((rnd >> 33) % uint64(n))
	}
	letters := "abcdefghij"
	for iter := 0; iter < 500; iter++ {
		var bs Bounds
		for i := 0; i < 1+next(5); i++ {
			a := letters[next(len(letters))]
			b := letters[next(len(letters))]
			if a > b {
				a, b = b, a
			}
			bs = append(bs, Bound{
				Start: []byte{a}, End: []byte{b},
				StartInclude: next(2) == 0 || a == b, EndInclude: next(2) == 0 || a == b,
			})
		}
		bs = bs.SortAndMerge()
		if !bs.SortedDisjoint() {
			// SortAndMerge can leave touching-but-not-overlapping neighbors
			// that SortedDisjoint accepts; a set it rejects must use the
			// linear path — which is exactly what the runtime gate does.
			continue
		}
		for c := byte('a'); c <= 'k'; c++ {
			v := []byte{c}
			if bs.Contains(v) != bs.ContainsSorted(v) {
				t.Fatalf("iter %d: divergence on %q for %v", iter, v, bs)
			}
		}
	}
}

// A union of bounds that meet at one key is closed there when either side
// is: (0, …) ∪ [0, 0] = [0, …). Sorting orders by Start only, so both
// input orders must agree.
func TestSortAndMerge_TiedKeysKeepInclusion(t *testing.T) {
	zero := anyenc.Tuple(anyenc.MustParseJson(`0`).MarshalTo(nil))
	ten := anyenc.Tuple(anyenc.MustParseJson(`10`).MarshalTo(nil))
	openRange := Bound{Start: zero, End: ten, StartInclude: false, EndInclude: false}
	point := Bound{Start: zero, End: zero, StartInclude: true, EndInclude: true}
	endPoint := Bound{Start: ten, End: ten, StartInclude: true, EndInclude: true}
	for _, in := range []Bounds{
		{openRange, point, endPoint},
		{point, openRange, endPoint},
		{endPoint, openRange, point},
	} {
		got := slices.Clone(in).SortAndMerge()
		require.Len(t, got, 1)
		assert.True(t, got[0].StartInclude, "start must be closed")
		assert.True(t, got[0].EndInclude, "end must be closed")
		assert.Equal(t, zero, got[0].Start)
		assert.Equal(t, ten, got[0].End)
	}

	// The filter-level shape the differential fuzz found: {a > 0} ∪ {a = 0}.
	bs := MustParseCondition(`{"$or":[{"$and":[{"a":{"$gt":0}},{"c":false}]},{"a":0}]}`).IndexBounds("a", nil)
	require.Len(t, bs, 1)
	assert.True(t, bs[0].StartInclude)
	assert.True(t, bs.Contains(zero))
}

// CustomBounds puts the bounds a filter of the caller's own gave in the form
// a plan can walk: clipped, no endpoint that is no whole value padded as one,
// nothing empty, sorted and merged. The list given is left as it was.
func TestCustomBounds(t *testing.T) {
	point := func(v int) Bound {
		return Bound{Start: newBoundKey(v), End: newBoundKey(v), StartInclude: true, EndInclude: true}
	}
	span := func(lo, hi int) Bound {
		return Bound{Start: newBoundKey(lo), End: newBoundKey(hi), StartInclude: true}
	}
	tag := anyenc.Tuple{byte(anyenc.TypeNumber)}
	next := anyenc.Tuple{byte(anyenc.TypeNumber) + 1}
	null := newBoundKey(nil)
	sorted := Bounds{point(1), point(5), point(9)}
	for name, tc := range map[string]struct{ in, want Bounds }{
		"in order":          {sorted, sorted},
		"out of order":      {Bounds{point(9), point(1), point(5)}, sorted},
		"a point twice":     {Bounds{point(9), point(1), point(9), point(5), point(1)}, sorted},
		"overlapping spans": {Bounds{span(5, 9), span(1, 6)}, Bounds{span(1, 9)}},
		"a point in a span": {Bounds{point(7), span(5, 9)}, Bounds{span(5, 9)}},
		"an interval that holds nothing": {
			Bounds{point(8), {Start: newBoundKey(1), End: newBoundKey(5), EndInclude: true}, {Start: newBoundKey(1), End: newBoundKey(1)}},
			Bounds{{Start: newBoundKey(1), End: newBoundKey(5), EndInclude: true}, point(8)},
		},
		"a Start behind its End": {Bounds{{Start: newBoundKey(5), End: newBoundKey(1), StartInclude: true, EndInclude: true}, point(3)}, Bounds{point(3)}},
		// A bare type tag is no value: an open Start at it is read as
		// the closed one, a closed End as the End behind every key of the
		// type, and a point of it as that whole range.
		"an open Start that is a bare tag": {
			Bounds{{Start: tag, End: newBoundKey(4), EndInclude: true}},
			Bounds{{Start: tag, End: newBoundKey(4), StartInclude: true, EndInclude: true}},
		},
		"a closed End that is a bare tag": {
			Bounds{{Start: null, End: tag, StartInclude: true, EndInclude: true}, point(4)},
			Bounds{{Start: null, End: next, StartInclude: true}},
		},
		"a point at a bare tag": {
			Bounds{{Start: tag, End: tag, StartInclude: true, EndInclude: true}, point(1)},
			Bounds{{Start: tag, End: next, StartInclude: true}},
		},
	} {
		given := slices.Clone(tc.in)
		got := CustomBounds(tc.in)
		assert.Equal(t, tc.want, got, name)
		assert.True(t, got.SortedDisjoint(), name)
		assert.Equal(t, got, CustomBounds(got), "%s: a second pass changes nothing", name)
		assert.Equal(t, given, tc.in, "%s: the list given is not reordered", name)
	}
	// The pieces around a point and the point are the whole range, after
	// one pass.
	whole := CustomBounds(Bounds{{End: newBoundKey(1)}, {Start: newBoundKey(1)}, point(1)})
	require.Len(t, whole, 1)
	assert.Empty(t, whole[0].Start)
	assert.Empty(t, whole[0].End)
	assert.True(t, whole.SortedDisjoint())
	assert.Empty(t, CustomBounds(nil))

	// Two points that are neighbours in one buffer: the pad of the first
	// End writes into no byte of the second.
	buf := append(newBoundKey(1), newBoundKey(2)...)
	one, two := buf[:len(buf)/2], buf[len(buf)/2:]
	shared := Bounds{
		{Start: one, End: one, StartInclude: true, EndInclude: true},
		{Start: two, End: two, StartInclude: true, EndInclude: true},
	}
	got := CustomBounds(shared)
	for _, b := range got {
		assert.Equal(t, len(b.Start), cap(b.Start))
		assert.Equal(t, len(b.End), cap(b.End))
	}
	got.PadInclusiveEnds()
	assert.Equal(t, append(newBoundKey(1), newBoundKey(2)...), buf)
	assert.Equal(t, newBoundKey(2), got[1].Start)
}
