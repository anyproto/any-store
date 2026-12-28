package qplanner

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"slices"
	"sync"
	"testing"

	"github.com/klauspost/compress/s2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-store/v2/query"
)

// TestIndexSketch_Increment_DecrementEstimate covers Increment, Decrement,
// Estimate, EntryCount, and the Decrement underflow-clamp (returning early when
// old==0) at a single level.
func TestIndexSketch_Increment_DecrementEstimate(t *testing.T) {
	s := NewIndexSketch(DefaultSketchSize, 1)
	k := []byte("key-a")

	assert.Equal(t, uint64(0), s.Estimate(0, k))
	assert.Equal(t, uint64(0), s.EntryCount(0))
	s.Increment(0, k)
	s.Increment(0, k)
	assert.Equal(t, uint64(2), s.Estimate(0, k))
	assert.Equal(t, uint64(2), s.EntryCount(0))

	s.Decrement(0, k)
	assert.Equal(t, uint64(1), s.Estimate(0, k))
	assert.Equal(t, uint64(1), s.EntryCount(0))
	// Two more decrements drain the bucket; a third is a no-op (clamped at 0).
	s.Decrement(0, k)
	s.Decrement(0, k) // hits the `if old == 0 { return }` early exit
	assert.Equal(t, uint64(0), s.Estimate(0, k))
	assert.Equal(t, uint64(0), s.EntryCount(0))
}

// TestIndexSketch_LevelIsolation verifies that levels are collision-isolated: a
// flood of distinct values at the deep level never changes a shallow level's
// estimate for a value that was only inserted at the shallow level.
func TestIndexSketch_LevelIsolation(t *testing.T) {
	s := NewIndexSketch(64, 3)
	shallow := []byte("status=active")
	s.Increment(0, shallow)

	// Flood the deepest level with many distinct keys (far exceeding 64 buckets).
	for i := 0; i < 100000; i++ {
		s.Increment(2, []byte{byte(i), byte(i >> 8), byte(i >> 16)})
	}

	assert.Equal(t, uint64(1), s.Estimate(0, shallow),
		"deep-level flood must not pollute the shallow level")
	assert.Equal(t, uint64(1), s.EntryCount(0))
	assert.Equal(t, uint64(100000), s.EntryCount(2))
}

// TestIndexSketch_OutOfRangeLevel covers the validLevel guards.
func TestIndexSketch_OutOfRangeLevel(t *testing.T) {
	s := NewIndexSketch(16, 2)
	k := []byte("x")
	s.Increment(5, k) // ignored
	s.Decrement(5, k) // ignored
	assert.Equal(t, uint64(0), s.Estimate(5, k))
	assert.Equal(t, uint64(0), s.EntryCount(5))
	assert.Equal(t, uint64(0), s.Estimate(-1, k))
}

// TestIndexSketch_DocCount covers Increment/DecrementDocCount + GetDocCount
// including the underflow-clamp at old==0.
func TestIndexSketch_DocCount(t *testing.T) {
	s := NewIndexSketch(DefaultSketchSize, 2)
	assert.Equal(t, uint64(0), s.GetDocCount())
	s.IncrementDocCount()
	s.IncrementDocCount()
	assert.Equal(t, uint64(2), s.GetDocCount())
	s.DecrementDocCount()
	assert.Equal(t, uint64(1), s.GetDocCount())
	s.DecrementDocCount()
	s.DecrementDocCount() // underflow → clamped
	assert.Equal(t, uint64(0), s.GetDocCount())
}

// TestIndexSketch_MarshalUnmarshal covers V2 MarshalBinary / UnmarshalBinary
// round-trip across multiple levels, including levelTotals and docCount.
func TestIndexSketch_MarshalUnmarshal(t *testing.T) {
	s := NewIndexSketch(4, 3)
	s.Increment(0, []byte("a"))
	s.Increment(1, []byte("ab"))
	s.Increment(1, []byte("ab"))
	s.Increment(2, []byte("abc"))
	s.IncrementDocCount()
	s.IncrementDocCount()

	data := s.MarshalBinary(nil)

	// Round-trip into a fresh same-shape sketch.
	s2 := NewIndexSketch(4, 3)
	s2.UnmarshalBinary(data)
	assert.Equal(t, s.Estimate(0, []byte("a")), s2.Estimate(0, []byte("a")))
	assert.Equal(t, s.Estimate(1, []byte("ab")), s2.Estimate(1, []byte("ab")))
	assert.Equal(t, s.Estimate(2, []byte("abc")), s2.Estimate(2, []byte("abc")))
	assert.Equal(t, uint64(1), s2.EntryCount(0))
	assert.Equal(t, uint64(2), s2.EntryCount(1))
	assert.Equal(t, uint64(1), s2.EntryCount(2))
	assert.Equal(t, uint64(2), s2.GetDocCount())

	// Round-trip into a differently-shaped sketch: UnmarshalBinary adopts the
	// blob's shape (the inspect path).
	s3 := NewIndexSketch(DefaultSketchSize, 1)
	s3.UnmarshalBinary(data)
	assert.Equal(t, 4, s3.Size)
	assert.Equal(t, 3, s3.NumLevels())
	assert.Equal(t, s.Estimate(1, []byte("ab")), s3.Estimate(1, []byte("ab")))
}

// Bytes under no tag this release knows are not a sketch to it: the counters
// stay as they were. That holds for the untagged bucket row builds before
// v2.0.0-alpha.13 wrote, with or without its trailing document count, for a
// tag of some later encoding, and for anything else.
func TestIndexSketch_UnmarshalUntagged(t *testing.T) {
	const size = 8
	oldRow := make([]byte, size*8+8) // buckets, then the document count
	for i := 0; i < size; i++ {
		binary.LittleEndian.PutUint64(oldRow[i*8:], uint64(i+1))
	}
	binary.LittleEndian.PutUint64(oldRow[size*8:], 7)

	for name, data := range map[string][]byte{
		"old row":                    oldRow,
		"old row, no document count": oldRow[:size*8],
		"empty":                      nil,
		"three bytes":                []byte("SK0"),
		"a later tag":                append([]byte("SK04"), oldRow...),
		"a later tag alone":          []byte("SK99"),
		"lower case":                 append([]byte("sk02"), oldRow...),
		"zeros":                      make([]byte, 64),
	} {
		for _, s := range []*IndexSketch{
			sketchWith(size, []uint64{5, 5}),                 // one level, the old row's shape
			sketchWith(size, []uint64{5, 5}, []uint64{0, 9}), // a compound index
		} {
			want := s.Snapshot(nil)
			assert.True(t, s.SameShape(data), name)
			assert.False(t, s.UnmarshalBinary(data), name)
			sameCounters(t, want, s.Snapshot(nil), name)
		}
	}
}

// TestIndexSketch_Reset pins Reset — all buckets, level totals and docCount go to
// zero.
func TestIndexSketch_Reset(t *testing.T) {
	s := NewIndexSketch(8, 2)
	s.Increment(0, []byte("a"))
	s.Increment(1, []byte("ab"))
	s.IncrementDocCount()
	s.Reset()
	assert.Equal(t, uint64(0), s.Estimate(0, []byte("a")))
	assert.Equal(t, uint64(0), s.Estimate(1, []byte("ab")))
	assert.Equal(t, uint64(0), s.EntryCount(0))
	assert.Equal(t, uint64(0), s.EntryCount(1))
	assert.Equal(t, uint64(0), s.GetDocCount())
}

// TestNewIndexSketch_Defaults covers the size<=0 and levels<1 clamps.
func TestNewIndexSketch_Defaults(t *testing.T) {
	s := NewIndexSketch(0, 1)
	assert.Equal(t, DefaultSketchSize, s.Size)
	s2 := NewIndexSketch(-5, 1)
	assert.Equal(t, DefaultSketchSize, s2.Size)
	s3 := NewIndexSketch(16, 0)
	assert.Equal(t, 1, s3.NumLevels())
	s4 := NewIndexSketch(16, -2)
	assert.Equal(t, 1, s4.NumLevels())
}

// TestIndexSketch_Distribution covers Distribution across the empty, uniform
// and skewed cases plus the percentile helper, on a chosen level.
func TestIndexSketch_Distribution(t *testing.T) {
	t.Run("empty", func(t *testing.T) {
		s := NewIndexSketch(64, 1)
		d := s.Distribution(0)
		assert.Equal(t, SketchDistribution{}, d)
	})

	t.Run("out-of-range level", func(t *testing.T) {
		s := NewIndexSketch(64, 1)
		assert.Equal(t, SketchDistribution{}, s.Distribution(3))
	})

	t.Run("uniform", func(t *testing.T) {
		// One increment into every bucket of level 1: fully filled, no skew.
		s := NewIndexSketch(64, 2)
		base := 1 * s.Size
		for i := 0; i < s.Size; i++ {
			s.Buckets[base+i] = 1
		}
		d := s.Distribution(1)
		assert.Equal(t, 64, d.NonEmptyBuckets)
		assert.Equal(t, 1.0, d.Fill)
		assert.Equal(t, uint64(1), d.MinNonEmpty)
		assert.Equal(t, uint64(1), d.MaxBucket)
		assert.Equal(t, 1.0, d.MeanNonEmpty)
		assert.Equal(t, uint64(1), d.P50)
		assert.Equal(t, uint64(1), d.P99)
		assert.Equal(t, 1.0, d.Skew)
		// Level 0 (untouched) is empty.
		assert.Equal(t, SketchDistribution{}, s.Distribution(0))
	})

	t.Run("skewed", func(t *testing.T) {
		// Many light buckets and one very hot bucket on level 0.
		s := NewIndexSketch(100, 1)
		for i := 0; i < 50; i++ {
			s.Buckets[i] = 2
		}
		s.Buckets[99] = 200
		d := s.Distribution(0)
		assert.Equal(t, 51, d.NonEmptyBuckets)
		assert.InDelta(t, 0.51, d.Fill, 1e-9)
		assert.Equal(t, uint64(2), d.MinNonEmpty)
		assert.Equal(t, uint64(200), d.MaxBucket)
		assert.Greater(t, d.Skew, 1.0)
		assert.Equal(t, uint64(2), d.P50)
		// The hot bucket sits in the top percentile.
		assert.Equal(t, uint64(200), d.P99)
	})
}

// A tagged blob cut off inside its header or body leaves the sketch as it was.
func TestIndexSketch_UnmarshalTruncatedV2(t *testing.T) {
	s := NewIndexSketch(8, 2)
	s.Increment(0, []byte("a"))
	s.Increment(1, []byte("ab"))
	s.IncrementDocCount()
	want := s.Snapshot(nil)
	blob := s.MarshalBinary(nil)

	for n := len(sketchMagic); n < len(blob); n++ {
		assert.False(t, s.UnmarshalBinary(blob[:n]), "prefix of %d bytes", n)
		assert.Equal(t, want, s.Snapshot(nil), "prefix of %d bytes", n)
	}
}

// A V2 header may claim any shape. One whose size in bytes overflows is
// refused like any other shape the blob is too short for.
func TestIndexSketch_UnmarshalV2HugeShape(t *testing.T) {
	s := NewIndexSketch(8, 2)
	s.Increment(0, []byte("a"))
	s.IncrementDocCount()
	want := s.Snapshot(nil)

	for _, shape := range [][2]uint32{
		{0x30303030, 0x58303030}, // 8*levels*size wraps to a negative int
		{1 << 31, 1 << 31},
		{1<<32 - 1, 1<<32 - 1},
		{1, 1<<32 - 1},
		{1<<32 - 1, 1},
	} {
		blob := append([]byte(nil), sketchMagic[:]...)
		blob = binary.LittleEndian.AppendUint32(blob, shape[0])
		blob = binary.LittleEndian.AppendUint32(blob, shape[1])
		assert.True(t, s.SameShape(blob), "%v", shape)
		assert.False(t, s.UnmarshalBinary(blob), "%v", shape)
		assert.Equal(t, want, s.Snapshot(nil), "%v", shape)
	}
}

func TestIndexSketch_SameShape(t *testing.T) {
	s := NewIndexSketch(64, 2)
	same := NewIndexSketch(64, 2).MarshalBinary(nil)
	otherLevels := NewIndexSketch(64, 1).MarshalBinary(nil)
	otherSize := NewIndexSketch(32, 2).MarshalBinary(nil)
	assert.True(t, s.SameShape(same))
	assert.False(t, s.SameShape(otherLevels))
	assert.False(t, s.SameShape(otherSize))
	// Bytes UnmarshalBinary loads into the existing shape or leaves alone.
	assert.True(t, s.SameShape(make([]byte, 8*64)), "untagged")
	assert.True(t, s.SameShape(nil))
	assert.True(t, s.SameShape(otherSize[:len(otherSize)-1]), "truncated")
	corrupt := append([]byte(nil), otherLevels...)
	binary.LittleEndian.PutUint32(corrupt[4:], 0)
	assert.True(t, s.SameShape(corrupt), "corrupt header")

	// A compressed blob counts by its header, as a V2 one does.
	same = NewIndexSketch(64, 2).MarshalCompressed(nil)
	otherLevels = NewIndexSketch(64, 1).MarshalCompressed(nil)
	otherSize = NewIndexSketch(32, 2).MarshalCompressed(nil)
	assert.True(t, s.SameShape(same))
	assert.False(t, s.SameShape(otherLevels))
	assert.False(t, s.SameShape(otherSize))
	assert.True(t, s.SameShape(otherSize[:sketchHeaderLen+1]), "truncated header")
	corrupt = append([]byte(nil), otherLevels...)
	binary.LittleEndian.PutUint32(corrupt[4:], 0)
	assert.True(t, s.SameShape(corrupt), "corrupt header")
	corrupt = append([]byte(nil), otherLevels...)
	corrupt[sketchHeaderLen] = 1 // a plane the block does not hold
	assert.True(t, s.SameShape(corrupt), "block of another length")
}

// sameCounters fails with the first counter that differs: two snapshots
// printed side by side run to thousands of lines.
func sameCounters(t *testing.T, want, got []uint64, msgAndArgs ...any) bool {
	t.Helper()
	if len(want) != len(got) {
		return assert.Fail(t, fmt.Sprintf("%d counters, want %d", len(got), len(want)), msgAndArgs...)
	}
	for i := range want {
		if want[i] != got[i] {
			return assert.Fail(t, fmt.Sprintf("counter %d is %d, want %d", i, got[i], want[i]), msgAndArgs...)
		}
	}
	return true
}

// craftCompressed builds a compressed blob with the given header over a block
// of zeros that declares exactly the length the header implies: only a check
// on the header itself can refuse it.
func craftCompressed(levels, size uint32, planes ...byte) []byte {
	blob := append([]byte(nil), sketchMagicS2[:]...)
	blob = binary.LittleEndian.AppendUint32(blob, levels)
	blob = binary.LittleEndian.AppendUint32(blob, size)
	blob = append(blob, planes...)
	body := 8*int(levels) + 8
	for _, p := range planes {
		body += int(p) * int(size)
	}
	return append(blob, s2.Encode(nil, make([]byte, body))...)
}

// sketchWith returns a sketch of the given shape whose counters are set by
// hand: bucket i of level l holds counts[l][i].
func sketchWith(size int, counts ...[]uint64) *IndexSketch {
	s := NewIndexSketch(size, len(counts))
	for l, level := range counts {
		var total uint64
		for i, c := range level {
			s.Buckets[l*size+i] = c
			total += c
		}
		s.levelTotals[l] = total
	}
	s.docCount.Store(uint64(len(counts)) * 1000003)
	return s
}

// The compressed format keeps every counter, whatever its width, and stores
// per level only the planes its widest count needs.
func TestIndexSketch_MarshalCompressed(t *testing.T) {
	type roundTrip struct {
		name   string
		s      *IndexSketch
		planes []byte
	}
	cases := []roundTrip{
		{"empty", NewIndexSketch(DefaultSketchSize, 2), []byte{0, 0}},
		{"width per level", sketchWith(4, []uint64{70000, 0, 2}, nil, []uint64{0, 9}, []uint64{1 << 40}), []byte{3, 0, 1, 6}},
		{"counted", filledSketch(5000, 2, 0), []byte{2, 1}},
	}
	// Every width a count can have, at its smallest and its largest value.
	for w := 1; w <= 8; w++ {
		least, most := uint64(1)<<(8*(w-1)), uint64(math.MaxUint64)>>(8*(8-w))
		cases = append(cases, roundTrip{
			fmt.Sprintf("%d-byte counts", w),
			sketchWith(8, []uint64{least, 0, most, 3, least | 1}),
			[]byte{byte(w)},
		})
	}
	// Level totals and the document count take all 64 bits whatever the buckets hold.
	full := sketchWith(8, []uint64{1, 2}, []uint64{0, 0, math.MaxUint64})
	full.levelTotals[0], full.levelTotals[1] = math.MaxUint64, math.MaxUint64-1
	full.docCount.Store(math.MaxUint64)
	cases = append(cases, roundTrip{"full totals and document count", full, []byte{1, 8}})

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			blob := tc.s.MarshalCompressed(nil)
			assert.Equal(t, sketchMagicS2[:], blob[:4])
			assert.Equal(t, tc.planes, blob[sketchHeaderLen:sketchHeaderLen+tc.s.Levels])

			// into a sketch of the same shape, in place
			got := NewIndexSketch(tc.s.Size, tc.s.Levels)
			got.Buckets[0], got.levelTotals[0] = 99, 99 // overwritten by the load
			got.docCount.Store(99)
			buckets := &got.Buckets[0]
			require.True(t, got.SameShape(blob))
			require.True(t, got.UnmarshalBinary(blob))
			sameCounters(t, tc.s.Snapshot(nil), got.Snapshot(nil))
			assert.Same(t, buckets, &got.Buckets[0], "loaded in place")

			// into a sketch of another shape, which adopts the blob's
			other := NewIndexSketch(tc.s.Size+1, tc.s.Levels+1)
			require.False(t, other.SameShape(blob))
			other.UnmarshalBinary(blob)
			assert.Equal(t, tc.s.Size, other.Size)
			assert.Equal(t, tc.s.Levels, other.NumLevels())
			sameCounters(t, tc.s.Snapshot(nil), other.Snapshot(nil), "into another shape")

			// the buffer is reused, and a second encoding is the same bytes
			again := tc.s.MarshalCompressed(blob[:0])
			assert.Same(t, &blob[0], &again[0])
			assert.True(t, bytes.Equal(blob, again), "a second encoding differs")

			// the V2 format carries the same counters
			v2 := NewIndexSketch(tc.s.Size, tc.s.Levels)
			v2.UnmarshalBinary(tc.s.MarshalBinary(nil))
			sameCounters(t, got.Snapshot(nil), v2.Snapshot(nil), "against the V2 encoding")
		})
	}
}

// The sizes the compressed format is for: a near-empty sketch is a small row
// and a saturated one stays well under a page per level.
func TestIndexSketch_MarshalCompressedSizes(t *testing.T) {
	assert.Less(t, len(NewIndexSketch(DefaultSketchSize, 1).MarshalCompressed(nil)), 40)
	assert.Less(t, len(filledSketch(20, 1, 0).MarshalCompressed(nil)), 200)
	assert.Less(t, len(filledSketch(20, 2, 0).MarshalCompressed(nil)), 400)
	assert.Less(t, len(filledSketch(100_000, 1, 0).MarshalCompressed(nil)), 1200)
	assert.Less(t, len(filledSketch(100_000, 2, 0).MarshalCompressed(nil)), 1500)
}

// A sketch too large for the compressed format's bound is written in the V2
// format, so that what MarshalCompressed returns always loads.
func TestIndexSketch_MarshalCompressedBound(t *testing.T) {
	atBound := NewIndexSketch(maxCompressedBuckets/2, 2)
	atBound.Increment(1, []byte("k"))
	blob := atBound.MarshalCompressed(nil)
	assert.Equal(t, sketchMagicS2[:], blob[:4])
	got := NewIndexSketch(maxCompressedBuckets/2, 2)
	got.UnmarshalBinary(blob)
	assert.Equal(t, uint64(1), got.Estimate(1, []byte("k")))

	over := NewIndexSketch(maxCompressedBuckets/2+1, 2)
	over.Increment(1, []byte("k"))
	blob = over.MarshalCompressed(nil)
	assert.True(t, bytes.Equal(over.MarshalBinary(nil), blob), "not the V2 bytes")
	got = NewIndexSketch(maxCompressedBuckets/2+1, 2)
	got.UnmarshalBinary(blob)
	assert.Equal(t, uint64(1), got.Estimate(1, []byte("k")))

	// The reader's bound is the writer's: a header at it parses, one above
	// it is refused, each over a block of the length its header implies.
	_, _, _, _, _, ok := s2Shape(craftCompressed(2, maxCompressedBuckets/2, 0, 0))
	assert.True(t, ok)
	_, _, _, _, _, ok = s2Shape(craftCompressed(2, maxCompressedBuckets/2+1, 0, 0))
	assert.False(t, ok)
}

// Each check on a compressed header refuses on its own: the block under these
// headers declares the length the header implies, so nothing else stops them.
// Loaded, a sketch without buckets divides by zero at the first estimate, and
// one of a claimed shape allocates what the header says.
func TestIndexSketch_UnmarshalCompressedHeaderChecks(t *testing.T) {
	key := []byte("k")
	sound := NewIndexSketch(8, 2)
	require.True(t, sound.UnmarshalBinary(craftCompressed(2, 8, 1, 0)), "the crafted form loads under a sound header")

	for _, tc := range []struct {
		name string
		blob []byte
	}{
		{"no levels", craftCompressed(0, 8)},
		{"no buckets", craftCompressed(2, 0, 1, 1)},
		{"no buckets, no planes", craftCompressed(2, 0, 0, 0)},
		{"above the bound", craftCompressed(2, maxCompressedBuckets/2+1, 0, 0)},
		{"above the bound, one level", craftCompressed(1, maxCompressedBuckets+1, 0)},
		{"nine planes", craftCompressed(2, 8, 9, 0)},
		{"nine planes on the last level", craftCompressed(2, 8, 0, 9)},
	} {
		for _, s := range []*IndexSketch{
			sketchWith(8, []uint64{5, 5}, []uint64{0, 0, 9}), // the blob's shape, where it has one
			NewIndexSketch(DefaultSketchSize, 1),             // another: a load would reshape
		} {
			want, size, levels := s.Snapshot(nil), s.Size, s.Levels
			assert.True(t, s.SameShape(tc.blob), tc.name)
			assert.False(t, s.UnmarshalBinary(tc.blob), tc.name)
			assert.Equal(t, [2]int{size, levels}, [2]int{s.Size, s.Levels}, tc.name)
			sameCounters(t, want, s.Snapshot(nil), tc.name)
			s.Increment(0, key)
			assert.Equal(t, want[s.bucket(0, key)]+1, s.Estimate(0, key), tc.name)
		}
	}
}

// A compressed blob that does not parse leaves the sketch as it was: every
// counter stays.
func TestIndexSketch_UnmarshalCorruptCompressed(t *testing.T) {
	src := sketchWith(8, []uint64{300, 0, 7}, []uint64{1, 2, 3, 70000})
	blob := src.MarshalCompressed(nil)
	block := sketchHeaderLen + src.Levels

	s := sketchWith(8, []uint64{5, 5}, []uint64{0, 0, 9})
	want := s.Snapshot(nil)
	check := func(name string, data []byte) {
		t.Helper()
		assert.False(t, s.UnmarshalBinary(data), name)
		assert.Equal(t, want, s.Snapshot(nil), name)
	}
	mutate := func(f func(b []byte)) []byte {
		b := append([]byte(nil), blob...)
		f(b)
		return b
	}

	// cut off anywhere after the tag: inside the header, the planes, the block
	for n := len(sketchMagicS2); n < len(blob); n++ {
		check(fmt.Sprintf("prefix of %d bytes", n), blob[:n])
	}
	check("trailing byte", append(append([]byte(nil), blob...), 0))
	check("no levels", mutate(func(b []byte) { binary.LittleEndian.PutUint32(b[4:], 0) }))
	check("no buckets", mutate(func(b []byte) { binary.LittleEndian.PutUint32(b[8:], 0) }))
	check("more levels", mutate(func(b []byte) { binary.LittleEndian.PutUint32(b[4:], 3) }))
	check("another size", mutate(func(b []byte) { binary.LittleEndian.PutUint32(b[8:], 9) }))
	check("huge shape", mutate(func(b []byte) {
		binary.LittleEndian.PutUint32(b[4:], 1<<31)
		binary.LittleEndian.PutUint32(b[8:], 1<<31)
	}))
	check("nine planes", mutate(func(b []byte) { b[sketchHeaderLen] = 9 }))
	check("a plane less", mutate(func(b []byte) { b[sketchHeaderLen]-- }))
	check("a plane more", mutate(func(b []byte) { b[sketchHeaderLen+1]++ }))
	check("another block length", mutate(func(b []byte) { b[block]++ }))

	// a block of the declared length whose content does not decode
	bad := mutate(func(b []byte) {
		for i := block + 1; i < len(b); i++ {
			b[i] = 0xff
		}
	})
	_, err := s2.Decode(nil, bad[block:])
	require.Error(t, err)
	_, _, _, _, _, ok := s2Shape(bad)
	require.True(t, ok, "the header and the declared length are intact")
	check("corrupt block", bad)

	// the same bytes into a sketch of another shape: not reshaped either
	fresh := NewIndexSketch(DefaultSketchSize, 1)
	fresh.UnmarshalBinary(bad)
	assert.Equal(t, DefaultSketchSize, fresh.Size)
	assert.Equal(t, 1, fresh.NumLevels())
	assert.Equal(t, uint64(0), fresh.GetDocCount())
}

// packLevel starts from the width the counters had when they were scanned. A
// counter that has grown past it since is still stored whole.
func TestIndexSketch_PackLevelWidens(t *testing.T) {
	level := []uint64{3, 0x1234, 0, 0x01020304}
	for estimate := 1; estimate <= 4; estimate++ {
		out := make([]byte, 8*len(level))
		planes := packLevel(out, level, estimate)
		require.Equal(t, 4, planes, "estimate %d", estimate)
		got := make([]uint64, len(level))
		readPlanes(got, out[:planes*len(level)], planes)
		assert.Equal(t, level, got, "estimate %d", estimate)
	}
	// wider than needed is stored as asked
	out := make([]byte, 8*len(level))
	assert.Equal(t, 6, packLevel(out, level, 6))
	// an all-zero scan writes nothing
	assert.Equal(t, 0, packLevel(nil, level, 0))

	// what is left above the planes written, over all counters
	assert.Equal(t, uint64(0x12|0x010203), writePlanes(make([]byte, 4), level, 1))
	assert.Equal(t, uint64(0x0102), writePlanes(make([]byte, 8), level, 2))
	assert.Equal(t, uint64(0x01), writePlanes(make([]byte, 12), level, 3))
	assert.Equal(t, uint64(0), writePlanes(make([]byte, 32), level, 8))
}

// A marshal beside the writer, for the race detector: the counts of a counter
// that only grows never go down from one blob to the next. Whether the two
// overlap at a width boundary is up to the scheduler; the widening itself is
// pinned by TestIndexSketch_PackLevelWidens.
func TestIndexSketch_MarshalCompressedBesideWriter(t *testing.T) {
	const incs = 70_000 // crosses one and two bytes
	s := NewIndexSketch(4, 1)
	key := []byte("k")
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < incs; i++ {
			s.Increment(0, key)
		}
	}()
	got := NewIndexSketch(4, 1)
	var blob []byte
	var last uint64
	for running := true; running; {
		select {
		case <-done:
			running = false
		default:
		}
		blob = s.MarshalCompressed(blob)
		got.UnmarshalBinary(blob)
		v := got.Estimate(0, key)
		require.GreaterOrEqual(t, v, last)
		last = v
	}
	assert.Equal(t, uint64(incs), last)
}

// Marshals and loads on many goroutines share nothing but the scratch pool:
// each round trip must give back its own counters.
func TestIndexSketch_CompressedConcurrent(t *testing.T) {
	const workers, rounds = 8, 300
	var wg sync.WaitGroup
	errs := make(chan string, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			size := 64 << (w % 3)
			level := make([]uint64, size)
			for i := range level {
				level[i] = uint64(w+1) << (8 * (i % 3))
			}
			src := sketchWith(size, level, level[:size/2])
			want := src.Snapshot(nil)
			got := NewIndexSketch(size, 2)
			var blob []byte
			for r := 0; r < rounds; r++ {
				blob = src.MarshalCompressed(blob)
				got.Reset()
				if !got.UnmarshalBinary(blob) || !slices.Equal(want, got.Snapshot(nil)) {
					errs <- fmt.Sprintf("worker %d, round %d: another sketch's counters", w, r)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		t.Error(e)
	}
}

func FuzzIndexSketch_UnmarshalBinary(f *testing.F) {
	src := sketchWith(8, []uint64{300, 0, 7}, []uint64{1, 2, 3, 70000})
	f.Add(src.MarshalBinary(nil))
	f.Add(src.MarshalCompressed(nil))
	f.Add(NewIndexSketch(8, 2).MarshalCompressed(nil))
	f.Add(make([]byte, 8*8+8))
	f.Add([]byte("SK03"))
	f.Add([]byte("SK020000000X"))
	f.Add(append([]byte("SK04"), make([]byte, 8*8+8)...))
	f.Add(craftCompressed(2, 8, 1, 0))
	f.Add(craftCompressed(0, 8))
	f.Add(craftCompressed(2, 0, 1, 1))
	f.Add(craftCompressed(2, 8, 9, 0))
	f.Add(craftCompressed(1, maxCompressedBuckets+1, 0))
	key := []byte("k")
	f.Fuzz(func(t *testing.T, data []byte) {
		s := sketchWith(8, []uint64{5, 5}, []uint64{0, 0, 9})
		before := s.Snapshot(nil)
		same := s.SameShape(data)
		loaded := s.UnmarshalBinary(data)
		known := len(data) >= 4 && ([4]byte(data[:4]) == sketchMagic || [4]byte(data[:4]) == sketchMagicS2)

		// Whatever the bytes, what is left is a sketch that works.
		if s.Size < 1 || s.Levels < 1 || len(s.Buckets) != s.Size*s.Levels || len(s.levelTotals) != s.Levels {
			t.Fatalf("shape %dx%d with %d buckets, %d totals", s.Levels, s.Size, len(s.Buckets), len(s.levelTotals))
		}
		if known && [4]byte(data[:4]) == sketchMagicS2 && s.Size*s.Levels > maxCompressedBuckets {
			t.Fatalf("a compressed blob gave %d buckets", s.Size*s.Levels)
		}
		if (same || !loaded) && (s.Size != 8 || s.Levels != 2) {
			t.Fatalf("reshaped to %dx%d (same shape %v, loaded %v)", s.Levels, s.Size, same, loaded)
		}
		if !loaded && !slices.Equal(before, s.Snapshot(nil)) {
			t.Fatal("bytes that were not loaded changed the sketch")
		}
		if loaded && !known {
			t.Fatal("bytes under no known tag were loaded")
		}
		for l := 0; l < s.Levels; l++ {
			s.Estimate(l, key)
			s.Distribution(l)
		}
		// And it is one that both encodings carry.
		want := s.Snapshot(nil)
		for _, blob := range [][]byte{s.MarshalCompressed(nil), s.MarshalBinary(nil)} {
			again := NewIndexSketch(s.Size, s.Levels)
			if !again.UnmarshalBinary(blob) || !slices.Equal(want, again.Snapshot(nil)) {
				t.Fatalf("what was loaded does not survive tag %s", blob[:4])
			}
		}
	})
}

func FuzzIndexSketch_CompressedRoundTrip(f *testing.F) {
	f.Add([]byte{1, 0, 0, 0, 0, 0, 0, 0, 0xff, 0xff}, uint8(2), uint8(3))
	f.Add([]byte{}, uint8(1), uint8(1))
	f.Fuzz(func(t *testing.T, counters []byte, levels, size uint8) {
		s := NewIndexSketch(int(size%32)+1, int(levels%4)+1)
		for i := 0; i+8 <= len(counters) && i/8 < len(s.Buckets); i += 8 {
			s.Buckets[i/8] = binary.LittleEndian.Uint64(counters[i:])
		}
		for l := range s.levelTotals {
			s.levelTotals[l] = uint64(len(counters)) << (8 * l)
		}
		s.docCount.Store(uint64(len(counters)))
		got := NewIndexSketch(s.Size, s.Levels)
		got.UnmarshalBinary(s.MarshalCompressed(nil))
		if want, have := s.Snapshot(nil), got.Snapshot(nil); !slices.Equal(want, have) {
			t.Fatalf("round trip: want %v, have %v", want, have)
		}
	})
}

// sketchFixtures are the counter distributions the stored formats are
// measured on: docs unique values in one field, or a compound index whose
// first field has few values.
var sketchFixtures = []struct {
	name string
	make func() *IndexSketch
}{
	{"empty", func() *IndexSketch { return NewIndexSketch(DefaultSketchSize, 1) }},
	{"docs=20", func() *IndexSketch { return filledSketch(20, 1, 0) }},
	{"docs=5k", func() *IndexSketch { return filledSketch(5_000, 1, 0) }},
	{"docs=100k", func() *IndexSketch { return filledSketch(100_000, 1, 0) }},
	{"docs=1M", func() *IndexSketch { return filledSketch(1_000_000, 1, 0) }},
	{"docs=100k,hot=50", func() *IndexSketch { return filledSketch(100_000, 1, 50) }},
	{"docs=20,levels=2", func() *IndexSketch { return filledSketch(20, 2, 0) }},
	{"docs=100k,levels=2", func() *IndexSketch { return filledSketch(100_000, 2, 0) }},
}

// filledSketch counts docs documents into a sketch of the given levels. The
// deepest level sees a value per document, or one of hot values when hot is
// set; a shallower level sees ten values.
func filledSketch(docs, levels, hot int) *IndexSketch {
	s := NewIndexSketch(DefaultSketchSize, levels)
	var key [16]byte
	for i := 0; i < docs; i++ {
		for l := 0; l < levels; l++ {
			v := uint64(i)
			if l < levels-1 {
				v = uint64(i % 10)
			} else if hot > 0 {
				// squared: the low values take most of the documents
				v = uint64(i%hot) * uint64(i%hot) / uint64(hot)
			}
			binary.LittleEndian.PutUint64(key[:], v)
			binary.LittleEndian.PutUint64(key[8:], uint64(l))
			s.Increment(l, key[:])
		}
		s.IncrementDocCount()
	}
	return s
}

// plainS2 is the V2 body under S2 with no byte planes: what the compressed
// format is measured against.
func plainS2(s *IndexSketch, dst, scratch []byte) (out, v2 []byte) {
	v2 = s.MarshalBinary(scratch)
	return s2.Encode(dst[:cap(dst)], v2[sketchHeaderLen:]), v2
}

func BenchmarkIndexSketch_Marshal(b *testing.B) {
	for _, fx := range sketchFixtures {
		s := fx.make()
		b.Run("V2/"+fx.name, func(b *testing.B) {
			var buf []byte
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				buf = s.MarshalBinary(buf)
			}
			b.ReportMetric(float64(len(buf)), "B/blob")
		})
		b.Run("PlainS2/"+fx.name, func(b *testing.B) {
			var buf, scratch []byte
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				buf, scratch = plainS2(s, buf, scratch)
			}
			b.ReportMetric(float64(len(buf)), "B/blob")
		})
		b.Run("Compressed/"+fx.name, func(b *testing.B) {
			var buf []byte
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				buf = s.MarshalCompressed(buf)
			}
			b.ReportMetric(float64(len(buf)), "B/blob")
		})
	}
}

// BenchmarkIndexSketch_Unmarshal loads a blob into a sketch of its shape.
// "same" loads it over the counters it already holds, as a reload that finds
// nothing changed; "changed" alternates it with an empty sketch's blob, so
// every non-zero counter is stored on each load.
func BenchmarkIndexSketch_Unmarshal(b *testing.B) {
	for _, fx := range sketchFixtures {
		s := fx.make()
		empty := NewIndexSketch(s.Size, s.Levels)
		for _, enc := range []struct {
			name        string
			blob, blank []byte
		}{
			{"V2", s.MarshalBinary(nil), empty.MarshalBinary(nil)},
			{"Compressed", s.MarshalCompressed(nil), empty.MarshalCompressed(nil)},
		} {
			b.Run(enc.name+"/same/"+fx.name, func(b *testing.B) {
				dst := NewIndexSketch(s.Size, s.Levels)
				b.ReportAllocs()
				for i := 0; i < b.N; i++ {
					dst.UnmarshalBinary(enc.blob)
				}
			})
			b.Run(enc.name+"/changed/"+fx.name, func(b *testing.B) {
				dst := NewIndexSketch(s.Size, s.Levels)
				blobs := [2][]byte{enc.blob, enc.blank}
				b.ReportAllocs()
				for i := 0; i < b.N; i++ {
					dst.UnmarshalBinary(blobs[i&1])
				}
			})
		}
	}
}

// groupSketch is a one-level sketch of n entries in runs of size per value,
// after heavy entries of one more value.
func groupSketch(n, size, heavy int) *IndexSketch {
	s := NewIndexSketch(DefaultSketchSize, 1)
	var key [8]byte
	for range heavy {
		s.Increment(0, []byte("heavy"))
	}
	for i := range n {
		binary.LittleEndian.PutUint64(key[:], uint64(i/size))
		s.Increment(0, key[:])
	}
	return s
}

// GroupProfile's mean is the group of an average entry: the run length of
// a level of equal runs at any ratio of values to buckets, and close to the
// heavy value's count where one value holds most entries.
func TestIndexSketch_GroupProfile(t *testing.T) {
	for _, tc := range []struct {
		n, size int
	}{
		{20000, 1}, {20000, 5}, {20000, 27}, {20000, 1000}, {20000, 5000}, {20000, 20000},
		{1000000, 1}, {1000000, 100},
	} {
		s := groupSketch(tc.n, tc.size, 0)
		p, ok := s.GroupProfile(0)
		require.True(t, ok)
		assert.Equal(t, float64(tc.n), p.Entries)
		// The estimate's relative error is about sqrt(2/Size), 4.4%; a run
		// of one entry is clamped from below.
		assert.InEpsilon(t, float64(tc.size), p.Mean, 0.2, "n=%d size=%d", tc.n, tc.size)
	}

	// 90% of the entries share one value, the rest are distinct.
	const n, heavy = 20000, 18000
	s := groupSketch(n-heavy, 1, heavy)
	p, ok := s.GroupProfile(0)
	require.True(t, ok)
	assert.InEpsilon(t, float64(heavy)*heavy/n, p.Mean, 0.05, "the heavy value weighs in by its share of the entries")
	assert.InDelta(t, heavy, p.Max, 10)
	assert.InDelta(t, 1, p.RestMean, 0.5, "the other entries are distinct")
	assert.True(t, p.fullest(s.bucket(0, []byte("heavy"))))
	var key [8]byte
	binary.LittleEndian.PutUint64(key[:], 7)
	assert.False(t, p.fullest(s.bucket(0, key[:])))

	// One value: nothing outside the fullest bucket.
	p, ok = groupSketch(0, 1, 500).GroupProfile(0)
	require.True(t, ok)
	assert.Equal(t, 500.0, p.Mean)
	assert.Zero(t, p.RestMean)

	// Nothing to estimate from.
	var none *IndexSketch
	_, ok = none.GroupProfile(0)
	assert.False(t, ok)
	_, ok = NewIndexSketch(DefaultSketchSize, 1).GroupProfile(0)
	assert.False(t, ok, "an empty level")
	_, ok = s.GroupProfile(1)
	assert.False(t, ok, "no such level")
	_, ok = groupSketch(100, 1, 0).GroupProfile(-1)
	assert.False(t, ok)
	small := NewIndexSketch(2, 1)
	small.Increment(0, []byte("a"))
	_, ok = small.GroupProfile(0)
	assert.False(t, ok, "two buckets")
}

func BenchmarkIndexSketch_GroupProfile(b *testing.B) {
	s := groupSketch(100000, 5, 0)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		s.GroupProfile(0)
	}
}

// A set of points holds the sum of its points' counts, never more than the
// level, and what its buckets hold of other values is not taken once more for
// each point of a long set.
func TestIndexSketch_PointEntries(t *testing.T) {
	points := func(vals ...int) (bs query.Bounds) {
		for _, v := range vals {
			k := anyenc.AppendAnyValue(nil, v)
			bs = append(bs, query.Bound{Start: k, End: k, StartInclude: true, EndInclude: true})
		}
		return bs
	}
	seq := func(from, n int) (vals []int) {
		for i := range n {
			vals = append(vals, from+i)
		}
		return vals
	}
	fill := func(n int, val func(i int) int) *IndexSketch {
		s := NewIndexSketch(DefaultSketchSize, 1)
		for i := range n {
			s.Increment(0, points(val(i))[0].Start)
		}
		return s
	}

	skewed := fill(10000, func(i int) int { // 0 in nine of ten, 1..100 ten times each
		if i%10 != 0 {
			return 0
		}
		return 1 + i/10%100
	})
	assert.InDelta(t, 10, skewed.pointEntries(0, points(7)), 30)
	assert.InDelta(t, 9010, skewed.pointEntries(0, points(7, 0)), 60)
	assert.InDelta(t, 9300, skewed.pointEntries(0, points(append(seq(1, 30), 0)...)), 100, "a heavy value in a long set")
	assert.Equal(t, 10000.0, skewed.pointEntries(0, points(0, 0, 0)), "no more than there are")
	assert.Equal(t, 10000.0, skewed.pointEntries(0, points(seq(0, 5000)...)))

	const n = 100_000
	distinct := fill(n, func(i int) int { return i })
	for _, k := range []int{100, 1000, 2400} {
		got := distinct.pointEntries(0, points(seq(0, k)...))
		assert.GreaterOrEqual(t, got, float64(k)/2, "%d points", k)
		assert.LessOrEqual(t, got, n/200+2*float64(k), "%d points of %d distinct values", k, n)
	}
	// Two buckets hold some 200 entries already, eight some 800.
	for _, k := range []int{2, 4, 8} {
		got := distinct.pointEntries(0, points(seq(0, k)...))
		assert.GreaterOrEqual(t, got, float64(k), "%d points", k)
		assert.LessOrEqual(t, got, n/1024+20*float64(k), "%d points of %d distinct values", k, n)
	}

	assert.Zero(t, NewIndexSketch(DefaultSketchSize, 1).pointEntries(0, points(seq(0, 100)...)), "an empty sketch")
	assert.Zero(t, distinct.pointEntries(1, points(seq(0, 100)...)), "a level it does not have")
	// What the buckets hold of other values is not counted for points whose
	// own buckets are empty.
	some := fill(200000, func(i int) int { return i % 600 })
	var absent []int
	for v := 1000; len(absent) < 5; v++ {
		if some.Estimate(0, points(v)[0].Start) == 0 {
			absent = append(absent, v)
		}
	}
	assert.Zero(t, some.pointEntries(0, points(absent...)), "points in empty buckets")
	some.Increment(0, points(absent[0])[0].Start)
	assert.Equal(t, 1.0, some.pointEntries(0, points(absent...)), "no more than their buckets hold")
	assert.Zero(t, distinct.pointEntries(0, nil))

	// Values of thirty entries each leave six in ten buckets empty and thirty
	// or more in the others. A list of fifty meets some twenty of those.
	groups := fill(15000, func(i int) int { return i % 500 })
	var sum float64
	for i := range 20 {
		list := append(seq(i, 2), seq(1000+50*i, 48)...) // two of them are there
		sum += groups.pointEntries(0, points(list...))
	}
	assert.Less(t, sum/20, 200.0, "two values of a list of fifty")
	assert.InDelta(t, 1500, groups.pointEntries(0, points(seq(0, 50)...)), 400, "all of them")

	// Two buckets of rare values hold about thirty entries of their own and
	// forty of others, which counts once.
	pair := fill(40000, func(i int) int {
		if i < 60 {
			return i % 2
		}
		return i
	})
	assert.InDelta(t, 100, pair.pointEntries(0, points(0, 1)), 15, "two values")

	// Heavy values make the background of a list uneven, and what is left of
	// its count beside it is not below the noise.
	for name, heavy := range map[string]func(i int) int{
		"two heavy values":   func(i int) int { return 3 + i/15000*12 },
		"forty heavy values": func(i int) int { return i % 40 },
	} {
		s := fill(30000, func(i int) int {
			if i < 27000 {
				return heavy(i)
			}
			return 40 + i%200
		})
		assert.GreaterOrEqual(t, s.pointEntries(0, points(seq(40, 200)...)), 1000.0, "3,000 entries beside %s", name)
	}

	// Beside two heavy values the background is that of the rare ones, though
	// both are among the buckets read for it.
	two := fill(30000, func(i int) int {
		if i < 27000 {
			return 3 + i/15000*12
		}
		return 40 + i - 27000
	})
	require.Greater(t, two.Buckets[two.bucket(0, points(3)[0].Start)], uint64(14000))
	assert.InDelta(t, 200, two.pointEntries(0, points(seq(40, 200)...)), 30, "two hundred rare values")

	assert.Zero(t, (&IndexSketch{Levels: 1}).pointEntries(0, points(1, 2)), "no buckets")
}
