package qplanner

import (
	"encoding/binary"
	"math"
	"math/bits"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/cespare/xxhash/v2"
	"github.com/klauspost/compress/s2"

	"github.com/anyproto/any-store/v2/query"
)

// IndexSketch is a multi-level frequency sketch for cardinality estimation.
//
// A compound index (a, b, c) keeps one isolated count-row per prefix length:
// level 0 counts values of `a`, level 1 counts `(a, b)`, level 2 counts the full
// `(a, b, c)`. Each level owns its own Size-bucket window of the flat Buckets
// array (level L → Buckets[L*Size : (L+1)*Size]); a value hashes only within its
// level, so a high-cardinality deep level cannot pollute the shallow levels the
// CBO relies on for prefix-scan selectivity. A single-field index has Levels==1
// and behaves exactly like the original single-row sketch.
//
// Two distinct totals are tracked and must not be conflated:
//   - docCount   — the collection document count, incremented ONCE per indexed
//     document regardless of how many entries it produces. This is the
//     query.docCount() proxy and is independent of sparsity / multikey fan-out.
//   - levelTotals[L] — the number of live index ENTRIES at level L. Sparse
//     documents contribute none; an array-valued field contributes one per
//     distinct element. So levelTotals[L] != docCount in general, and differs
//     between levels. Exposed via EntryCount(L).
//
// All methods are safe for concurrent use via atomic operations, except
// Snapshot: the writer's.
//
// # Plan-time only
//
// A sketch read may decide a PLAN — which index to pick, what cost to assign,
// what size to preallocate. It may NOT decide an ANSWER: no caller may treat a
// zero Estimate as "no rows match" and skip the scan, or return GetDocCount as
// a query result.
//
// The sketch is not snapshot-isolated, so it can disagree with the caller's
// snapshot in either direction. A write tx mutates the live sketch before it
// commits; a savepoint's rollback restores the sketches the savepoint wrote
// (Snapshot, Restore), and the deltas of a tx that rolled back or whose
// commit failed survive until the next write tx begins
// (db.resetUncommittedSketches). A peer process's commits arrive only via the
// reload at the next use (collection.refreshSketches), which is fail-soft for
// a reader: a decode error keeps the stale copy. A plan-time read tolerates
// all of this: execution runs against the snapshot, and where the plans a
// cost picks between return the same documents, a wrong cost means a slower
// query. For $knn over an approximate vector index (any mode but brute
// force) they do not: the cost picks between the index's search and an
// exact probe of the filter's candidates (knn_plan.go), and under a
// selective filter the two can return different documents, the search fewer
// than k. The search is approximate whatever the estimates; they decide
// whether a query gets its answer or the exact one. An answer-time read does
// not tolerate a wrong estimate: one of zero is a wrong answer.
//
// Making an answer-time read safe requires storing sketches in the btree under
// a versioned key and consulting them through the snapshot. Freshness checks or
// retries at the call site do not substitute — they only narrow the race.
type IndexSketch struct {
	// Buckets holds Levels*Size counts; level L occupies [L*Size:(L+1)*Size].
	Buckets []uint64
	// Size is the number of buckets per level.
	Size int
	// Levels is the number of prefix levels (>=1), equal to the number of
	// fields in the index.
	Levels int

	// levelTotals[L] is the live entry count at level L (see type doc).
	levelTotals []uint64
	// docCount is the collection document count (see type doc).
	docCount atomic.Uint64
}

// sketchMagic tags the V2 multi-level on-disk format. Every stored sketch
// carries a tag: bytes under none this release knows are not read. Builds
// before v2.0.0-alpha.13 wrote a single untagged bucket row, which is such
// bytes now.
var sketchMagic = [4]byte{'S', 'K', '0', '2'}

// sketchMagicS2 tags the compressed on-disk format (MarshalCompressed).
var sketchMagicS2 = [4]byte{'S', 'K', '0', '3'}

// sketchHeaderLen is the V2 header size: magic(4) + levels(4) + size(4). The
// compressed format has one more byte per level after it.
const sketchHeaderLen = 12

// maxCompressedBuckets bounds levels*size of a compressed blob: what a header
// may claim before its block is decoded, and so what MarshalCompressed writes.
// 128 levels of DefaultSketchSize.
const maxCompressedBuckets = 1 << 17

// NewIndexSketch creates a sketch with the given per-level bucket count and
// number of prefix levels. A non-positive size falls back to DefaultSketchSize;
// levels below 1 are clamped to 1.
func NewIndexSketch(size, levels int) *IndexSketch {
	if size <= 0 {
		size = DefaultSketchSize
	}
	if levels < 1 {
		levels = 1
	}
	return &IndexSketch{
		Buckets:     make([]uint64, size*levels),
		Size:        size,
		Levels:      levels,
		levelTotals: make([]uint64, levels),
	}
}

// NumLevels returns the number of prefix levels.
func (s *IndexSketch) NumLevels() int { return s.Levels }

func (s *IndexSketch) validLevel(level int) bool {
	return level >= 0 && level < s.Levels && s.Size > 0
}

// bucket returns the absolute bucket index for the given encoded prefix value at
// the given level.
func (s *IndexSketch) bucket(level int, value []byte) uint64 {
	return uint64(level*s.Size) + xxhash.Sum64(value)%uint64(s.Size)
}

// Increment increments the count for the given encoded prefix value at the given
// level and bumps that level's entry total. Out-of-range levels are ignored.
func (s *IndexSketch) Increment(level int, value []byte) {
	if !s.validLevel(level) {
		return
	}
	atomic.AddUint64(&s.Buckets[s.bucket(level, value)], 1)
	atomic.AddUint64(&s.levelTotals[level], 1)
}

// Decrement decrements the count for the given encoded prefix value at the given
// level and drops that level's entry total. Both are clamped to 0 to avoid
// underflow. Out-of-range levels are ignored.
func (s *IndexSketch) Decrement(level int, value []byte) {
	if !s.validLevel(level) {
		return
	}
	b := s.bucket(level, value)
	for {
		old := atomic.LoadUint64(&s.Buckets[b])
		if old == 0 {
			break
		}
		if atomic.CompareAndSwapUint64(&s.Buckets[b], old, old-1) {
			break
		}
	}
	for {
		old := atomic.LoadUint64(&s.levelTotals[level])
		if old == 0 {
			return
		}
		if atomic.CompareAndSwapUint64(&s.levelTotals[level], old, old-1) {
			return
		}
	}
}

// Estimate returns the estimated count for the given encoded prefix value at the
// given level. Out-of-range levels return 0.
//
// The result is a cost-model hint, never an answer — a zero is not proof that
// no row matches. See the "Plan-time only" section of the IndexSketch doc.
func (s *IndexSketch) Estimate(level int, value []byte) uint64 {
	if !s.validLevel(level) {
		return 0
	}
	return atomic.LoadUint64(&s.Buckets[s.bucket(level, value)])
}

// pointEntries estimates the entries a set of points ($in) holds at the given
// level, one encoded prefix value a point: the sum of their counts, no more
// than the level's entries.
//
// A count is its bucket's, other values of the bucket included. One point is
// over-rated by that share of the entries, about 1/Size, and a set by as many
// of them as it has points: 512 points of a level of distinct values would pass
// for half of it whatever its size, and eight of 50,000 values for 400 entries.
// So what a bucket holds of other values (background) is counted once, not for
// each point. It is taken from the sum and not from each count: of the buckets
// of absent points some hold more than that and as many less.
//
// What is left can be off by the noise of that background, and a set is not
// rated below it: few entries would be read out of a difference that says
// nothing, where a few heavy values make the background uneven.
func (s *IndexSketch) pointEntries(level int, points query.Bounds) float64 {
	var sum float64
	for i := range points {
		sum += float64(s.Estimate(level, points[i].Start))
	}
	if n := len(points); n > 1 && sum > 0 {
		floor, noise := s.background(level, n)
		sum = max(sum-float64(n-1)*floor, min(max(floor, noise), sum))
	}
	if total := s.EntryCount(level); total > 0 {
		sum = min(sum, float64(total))
	}
	return sum
}

// floorSample is how many buckets background reads at least. Values are hashed
// into them, so any will do.
const floorSample = 128

// background is what the buckets of n points hold of the values nobody asks
// for: floor, the part of one bucket, and noise, how far the sum of n buckets
// is off n floors (a standard deviation).
//
// The floor is the mean of the sampled buckets without the two fullest. A heavy
// value pulls the mean of all far above what the buckets of the others hold. No
// count is too high on its own: values of thirty entries each leave most
// buckets empty and thirty or sixty in the others, and a list meets those as
// well. More heavy values than two make the floor too high, and the noise with
// it. A set of points multiplies the error of the floor, so the sample grows
// with it.
func (s *IndexSketch) background(level, n int) (floor, noise float64) {
	if !s.validLevel(level) {
		return 0, 0
	}
	var sum, sumSq float64
	var most, second uint64
	sample := min(s.Size, max(n, floorSample))
	first := level * s.Size
	for i := range sample {
		b := atomic.LoadUint64(&s.Buckets[first+i])
		sum += float64(b)
		sumSq += float64(b) * float64(b)
		if b > most {
			most, second = b, most
		} else if b > second {
			second = b
		}
	}
	m, x, y := float64(max(sample-2, 1)), float64(most), float64(second)
	floor = (sum - x - y) / m
	return floor, math.Sqrt(max((sumSq-x*x-y*y)/m-floor*floor, 0) * float64(n))
}

// EntryCount returns the total live entry count at the given level — the honest
// denominator for that level's fraction-of-entries. Out-of-range levels return
// 0. This is NOT the collection document count (see GetDocCount and the type
// doc): sparse and multikey indexes make per-level entry counts diverge from it.
func (s *IndexSketch) EntryCount(level int) uint64 {
	if !s.validLevel(level) {
		return 0
	}
	return atomic.LoadUint64(&s.levelTotals[level])
}

// GroupProfile describes how the entries of one level spread over its
// values, for a scan that reads the index one run of equal values (a group)
// at a time. Plan-time only, like every sketch read.
type GroupProfile struct {
	// Entries is the level's entry count, as the buckets sum to it.
	Entries float64
	// Mean is the group of an average entry: the entries that share its
	// value. A group counts once per entry in it, so one heavy value weighs
	// in by its share of the entries, not as one value among many.
	Mean float64
	// Max is the count of the fullest bucket: an upper bound on the largest
	// group. RestMean is Mean over the entries outside that bucket, 0 when
	// there are none.
	Max      float64
	RestMean float64

	level     int
	maxBucket uint64 // the fullest bucket's absolute index
}

// GroupProfile computes the level's profile in one pass over its buckets.
// ok is false for a level that holds no entries or a sketch too small to
// estimate from.
//
// The mean comes from the second frequency moment F2 = Σ f(v)² over the
// values v: a bucket's count is the sum of the frequencies hashed to it, so
// E[Σ b²] = F2 + (N² − F2)/m over m buckets and N entries, which gives
// F2 = (Σ b² − N²/m)·m/(m−1), and Mean = F2/N. Unlike a count of the
// non-empty buckets it does not saturate once the values outnumber the
// buckets: the estimate of a level of distinct values stays near 1 at any N.
func (s *IndexSketch) GroupProfile(level int) (p GroupProfile, ok bool) {
	if !s.profiled(level) {
		return p, false
	}
	base := level * s.Size
	var sum, sumSq float64
	var maxB uint64
	maxAt := 0
	for i := range s.Size {
		b := atomic.LoadUint64(&s.Buckets[base+i])
		if b > maxB {
			maxB, maxAt = b, i
		}
		f := float64(b)
		sum += f
		sumSq += f * f
	}
	if sum <= 0 {
		return p, false
	}
	m := float64(s.Size)
	p.level = level
	p.maxBucket = uint64(base + maxAt)
	p.Entries = sum
	p.Max = float64(maxB)
	p.Mean = min(max(secondMoment(sumSq, sum, m)/sum, 1), p.Max)
	if rest := sum - p.Max; rest > 0 {
		p.RestMean = min(max(secondMoment(sumSq-p.Max*p.Max, rest, m-1)/rest, 1), rest)
	}
	return p, true
}

// secondMoment estimates Σ f(v)² from the squared counts of m buckets that
// hold n entries (see GroupProfile).
func secondMoment(sumSq, n, m float64) float64 {
	return (sumSq - n*n/m) * m / (m - 1)
}

// profiled reports whether the level has what GroupProfile reads: a sketch
// large enough to estimate from, and entries. It reads no bucket.
func (s *IndexSketch) profiled(level int) bool {
	return s != nil && s.Size >= 3 && s.EntryCount(level) != 0
}

// fullest reports whether slot, the bucket of a value at the profile's level
// (IndexSketch.bucket), is the level's fullest: the bucket of its heaviest
// value, when it has one.
func (p *GroupProfile) fullest(slot uint64) bool { return slot == p.maxBucket }

// IncrementDocCount atomically increments the collection document count.
func (s *IndexSketch) IncrementDocCount() {
	s.docCount.Add(1)
}

// DecrementDocCount atomically decrements the collection document count, clamped
// to 0.
func (s *IndexSketch) DecrementDocCount() {
	for {
		old := s.docCount.Load()
		if old == 0 {
			return
		}
		if s.docCount.CompareAndSwap(old, old-1) {
			return
		}
	}
}

// GetDocCount atomically returns the collection document count.
//
// The result is a cost-model hint (or a statistic to report), never a query
// answer. See the "Plan-time only" section of the IndexSketch doc.
func (s *IndexSketch) GetDocCount() uint64 {
	return s.docCount.Load()
}

// MarshalBinary serializes the sketch into dst (V2 format), reusing its capacity
// when possible.
// Format: [magic 4][levels u32][size u32][buckets levels*size*8][levelTotals levels*8][docCount 8]
func (s *IndexSketch) MarshalBinary(dst []byte) []byte {
	nb := s.Size * s.Levels
	need := sketchHeaderLen + 8*nb + 8*s.Levels + 8
	dst = slices.Grow(dst[:0], need)[:need]
	copy(dst[0:4], sketchMagic[:])
	binary.LittleEndian.PutUint32(dst[4:], uint32(s.Levels))
	binary.LittleEndian.PutUint32(dst[8:], uint32(s.Size))
	off := sketchHeaderLen
	for i := 0; i < nb; i++ {
		binary.LittleEndian.PutUint64(dst[off+i*8:], atomic.LoadUint64(&s.Buckets[i]))
	}
	off += 8 * nb
	for l := 0; l < s.Levels; l++ {
		binary.LittleEndian.PutUint64(dst[off+l*8:], atomic.LoadUint64(&s.levelTotals[l]))
	}
	off += 8 * s.Levels
	binary.LittleEndian.PutUint64(dst[off:], s.docCount.Load())
	return dst
}

// MarshalCompressed serializes the sketch into dst in the compressed format,
// reusing its capacity when possible.
//
// The counters of a level are written as byte planes: byte 0 of every bucket,
// then byte 1, and so on up to the widest count of the level. The zero high
// bytes of the counters are not stored, and the low ones lie together for S2:
// a near-empty sketch takes about 100 bytes and a saturated level 1 to 1.5 KiB,
// where the V2 format takes 8 KiB per level.
//
// Format: [magic 4][levels u32][size u32][planes u8 per level][S2 block]. The
// block holds, per level, planes[l] planes of size bytes each, then
// [levelTotals levels*8][docCount 8].
//
// A sketch above maxCompressedBuckets is written in the V2 format, which
// UnmarshalBinary reads wherever it reads this one.
//
// Counters may move while it runs, as under MarshalBinary: each is loaded
// atomically, and a count that outgrows the planes chosen for its level
// widens them.
func (s *IndexSketch) MarshalCompressed(dst []byte) []byte {
	nb := s.Size * s.Levels
	if nb > maxCompressedBuckets {
		return s.MarshalBinary(dst)
	}
	hdr := sketchHeaderLen + s.Levels
	dst = slices.Grow(dst[:0], hdr)[:hdr]
	copy(dst[0:4], sketchMagicS2[:])
	binary.LittleEndian.PutUint32(dst[4:], uint32(s.Levels))
	binary.LittleEndian.PutUint32(dst[8:], uint32(s.Size))

	// The block's content is laid out in one scratch buffer and encoded into
	// another, each sized for what it holds.
	scratch := getSketchScratch(8*nb + 8*s.Levels + 8)
	body := *scratch
	n := 0
	for l := 0; l < s.Levels; l++ {
		level := s.Buckets[l*s.Size : (l+1)*s.Size]
		var all uint64
		for i := range level {
			all |= atomic.LoadUint64(&level[i])
		}
		planes := packLevel(body[n:], level, byteWidth(all))
		dst[sketchHeaderLen+l] = byte(planes)
		n += planes * s.Size
	}
	for l := 0; l < s.Levels; l++ {
		binary.LittleEndian.PutUint64(body[n:], atomic.LoadUint64(&s.levelTotals[l]))
		n += 8
	}
	binary.LittleEndian.PutUint64(body[n:], s.docCount.Load())
	n += 8

	enc := getSketchScratch(s2.MaxEncodedLen(n))
	dst = append(dst, s2.Encode(*enc, body[:n])...)
	putSketchScratch(enc)
	putSketchScratch(scratch)
	return dst
}

// byteWidth returns the number of bytes v needs: 0 for zero.
func byteWidth(v uint64) int {
	return (bits.Len64(v) + 7) / 8
}

// packLevel writes the counters of level into out as byte planes and returns
// how many it wrote. planes is the width the counters had a moment ago: a
// counter that has outgrown it since widens the planes, so none is stored cut
// short. A level that was all zeros stays so, as if marshaled a moment earlier.
func packLevel(out []byte, level []uint64, planes int) int {
	for planes > 0 {
		over := writePlanes(out[:planes*len(level)], level, planes)
		if over == 0 {
			break
		}
		planes += byteWidth(over)
	}
	return planes
}

// writePlanes writes the low planes bytes of every counter of level into
// out, plane by plane, and returns the bits the counters have above them:
// zero unless one is wider than planes bytes. Each counter is loaded once, so
// its bytes come from one value.
func writePlanes(out []byte, level []uint64, planes int) (over uint64) {
	size := len(level)
	switch planes {
	case 1:
		p0 := out[:size]
		for i := range level {
			v := atomic.LoadUint64(&level[i])
			p0[i] = byte(v)
			over |= v >> 8
		}
	case 2:
		p0, p1 := out[:size], out[size:2*size]
		for i := range level {
			v := atomic.LoadUint64(&level[i])
			p0[i] = byte(v)
			p1[i] = byte(v >> 8)
			over |= v >> 16
		}
	default:
		for i := range level {
			v := atomic.LoadUint64(&level[i])
			for j := i; j < planes*size; j += size {
				out[j] = byte(v)
				v >>= 8
			}
			over |= v
		}
	}
	return over
}

// readPlanes sets the counters of level from src, which holds their low
// planes bytes plane by plane; the bytes above them are zero.
func readPlanes(level []uint64, src []byte, planes int) {
	size := len(level)
	switch planes {
	case 0:
		for i := range level {
			setCounter(&level[i], 0)
		}
	case 1:
		p0 := src[:size]
		for i := range level {
			setCounter(&level[i], uint64(p0[i]))
		}
	case 2:
		p0, p1 := src[:size], src[size:2*size]
		for i := range level {
			setCounter(&level[i], uint64(p0[i])|uint64(p1[i])<<8)
		}
	default:
		for i := range level {
			var v uint64
			for j := i + (planes-1)*size; j >= 0; j -= size {
				v = v<<8 | uint64(src[j])
			}
			setCounter(&level[i], v)
		}
	}
}

// setCounter stores v unless the counter holds it already: a load costs a
// fraction of an atomic store, and a reload finds most counters unchanged.
// The counter has one mutator while a blob is loaded into it.
func setCounter(p *uint64, v uint64) {
	if atomic.LoadUint64(p) != v {
		atomic.StoreUint64(p, v)
	}
}

// sketchScratch pools the buffers MarshalCompressed and the compressed load
// work in: a sketch has no buffer of its own for either. A buffer is as large
// as a block's content or its encoding, which maxCompressedBuckets bounds.
var sketchScratch sync.Pool

// getSketchScratch returns a buffer of n bytes.
func getSketchScratch(n int) *[]byte {
	p, _ := sketchScratch.Get().(*[]byte)
	if p == nil {
		p = new([]byte)
	}
	if cap(*p) < n {
		*p = make([]byte, n)
	}
	*p = (*p)[:n]
	return p
}

func putSketchScratch(p *[]byte) {
	sketchScratch.Put(p)
}

// UnmarshalBinary deserializes the sketch from a V2 or compressed blob,
// adopting its shape, and reports whether it did. Any other bytes leave the
// sketch as it was: a tagged blob that does not parse, down to a cut-off
// header, and bytes under no tag this release knows, which give it no
// statistics, not wrong ones.
//
// Atomic stores into Buckets/levelTotals/docCount let concurrent readers see
// consistent values without locking. Reshaping (reallocating the backing slices
// to match a blob's declared shape) only happens for a not-yet-published
// sketch — construction or InspectIndexSketch. A live, published sketch always
// carries the index's fixed (Size, Levels), so the reshape branch never
// reallocates a slice a concurrent reader might hold.
func (s *IndexSketch) UnmarshalBinary(data []byte) bool {
	if len(data) >= len(sketchMagic) {
		switch [4]byte(data[:4]) {
		case sketchMagic:
			return s.unmarshalV2(data)
		case sketchMagicS2:
			return s.unmarshalS2(data)
		}
	}
	return false
}

// v2Shape parses a V2 blob's header into its levels and size. ok is false
// for a blob without the magic, a corrupt header or a truncated body: none of
// these loads into a sketch with a reshape.
func v2Shape(data []byte) (levels, size int, ok bool) {
	if len(data) < sketchHeaderLen || [4]byte{data[0], data[1], data[2], data[3]} != sketchMagic {
		return 0, 0, false
	}
	l := uint64(binary.LittleEndian.Uint32(data[4:]))
	sz := uint64(binary.LittleEndian.Uint32(data[8:]))
	n := uint64(len(data))
	// Bounded by the blob before any arithmetic in bytes: a header may claim
	// a shape whose byte size does not fit an int.
	if l < 1 || sz < 1 || l*sz > n/8 || n < sketchHeaderLen+8*l*sz+8*l+8 {
		return 0, 0, false
	}
	return int(l), int(sz), true
}

// s2Shape parses a compressed blob's header: its levels and size, the planes
// stored per level and the S2 block, with the length the block decodes to.
// ok is false for a blob without the magic, a corrupt header, or a block that
// does not declare the length the header implies: none of these loads into a
// sketch.
func s2Shape(data []byte) (levels, size int, planes, block []byte, bodyLen int, ok bool) {
	if len(data) < sketchHeaderLen || [4]byte(data[:4]) != sketchMagicS2 {
		return 0, 0, nil, nil, 0, false
	}
	l := binary.LittleEndian.Uint32(data[4:])
	sz := binary.LittleEndian.Uint32(data[8:])
	if l < 1 || sz < 1 || uint64(l)*uint64(sz) > maxCompressedBuckets || len(data) < sketchHeaderLen+int(l) {
		return 0, 0, nil, nil, 0, false
	}
	levels, size = int(l), int(sz)
	planes = data[sketchHeaderLen : sketchHeaderLen+levels]
	block = data[sketchHeaderLen+levels:]
	bodyLen = 8*levels + 8
	for _, p := range planes {
		if p > 8 {
			return 0, 0, nil, nil, 0, false
		}
		bodyLen += int(p) * size
	}
	if n, err := s2.DecodedLen(block); err != nil || n != bodyLen {
		return 0, 0, nil, nil, 0, false
	}
	return levels, size, planes, block, bodyLen, true
}

// SameShape reports whether UnmarshalBinary would load data without
// reshaping the sketch: a V2 or compressed blob of its size and levels, or
// bytes that leave it alone (untagged, corrupt, truncated). A published
// sketch may be reloaded in place only when this holds, since a reshape
// replaces slices a concurrent reader holds.
func (s *IndexSketch) SameShape(data []byte) bool {
	levels, size, ok := v2Shape(data)
	if !ok {
		levels, size, _, _, _, ok = s2Shape(data)
	}
	return !ok || (levels == s.Levels && size == s.Size)
}

func (s *IndexSketch) unmarshalV2(data []byte) bool {
	levels, size, ok := v2Shape(data)
	if !ok {
		return false // corrupt header or truncated body: preserve current state
	}
	nb := size * levels
	if size != s.Size || levels != s.Levels {
		s.Buckets = make([]uint64, nb)
		s.levelTotals = make([]uint64, levels)
		s.Size = size
		s.Levels = levels
	}
	off := sketchHeaderLen
	for i := 0; i < nb; i++ {
		setCounter(&s.Buckets[i], binary.LittleEndian.Uint64(data[off+i*8:]))
	}
	off += 8 * nb
	for l := 0; l < levels; l++ {
		atomic.StoreUint64(&s.levelTotals[l], binary.LittleEndian.Uint64(data[off+l*8:]))
	}
	off += 8 * levels
	s.docCount.Store(binary.LittleEndian.Uint64(data[off:]))
	return true
}

func (s *IndexSketch) unmarshalS2(data []byte) bool {
	levels, size, planes, block, bodyLen, ok := s2Shape(data)
	if !ok {
		return false // corrupt header or block length: preserve current state
	}
	// Decoded in full before the first store: a block that fails partway
	// leaves the counters alone.
	scratch := getSketchScratch(bodyLen)
	defer putSketchScratch(scratch)
	body, err := s2.Decode(*scratch, block)
	if err != nil {
		return false // corrupt block: preserve current state
	}
	if size != s.Size || levels != s.Levels {
		s.Buckets = make([]uint64, size*levels)
		s.levelTotals = make([]uint64, levels)
		s.Size = size
		s.Levels = levels
	}
	off := 0
	for l, p := range planes {
		n := int(p) * size
		readPlanes(s.Buckets[l*size:(l+1)*size], body[off:off+n], int(p))
		off += n
	}
	for l := 0; l < levels; l++ {
		atomic.StoreUint64(&s.levelTotals[l], binary.LittleEndian.Uint64(body[off+l*8:]))
	}
	off += 8 * levels
	s.docCount.Store(binary.LittleEndian.Uint64(body[off:]))
	return true
}

// SketchDistribution summarizes the frequency distribution held in one level of
// a sketch's bucket array. Because values are hashed into a fixed number of
// buckets, it describes per-bucket load rather than exact per-value cardinality;
// it is still a good indicator of skew and of how saturated that level is.
type SketchDistribution struct {
	// NonEmptyBuckets is the number of buckets with a count greater than zero.
	NonEmptyBuckets int
	// Fill is NonEmptyBuckets/Size — the level's saturation. A value near 1.0
	// means distinct values far exceed Size and per-value estimates degrade.
	Fill float64
	// MinNonEmpty is the smallest non-zero bucket count.
	MinNonEmpty uint64
	// MaxBucket is the largest bucket count — the heaviest indexed value(s).
	MaxBucket uint64
	// MeanNonEmpty is the mean count over non-empty buckets.
	MeanNonEmpty float64
	// P50, P90 and P99 are percentile bucket counts over non-empty buckets.
	P50 uint64
	P90 uint64
	P99 uint64
	// Skew is MaxBucket/MeanNonEmpty — values well above 1 flag a hot value.
	Skew float64
}

// Distribution computes a summary of the given level's bucket frequency
// distribution in a single atomic-load pass. An empty level or out-of-range
// level yields the zero value.
func (s *IndexSketch) Distribution(level int) SketchDistribution {
	var d SketchDistribution
	if s.Size == 0 || !s.validLevel(level) {
		return d
	}
	base := level * s.Size
	counts := make([]uint64, 0, s.Size)
	var sum uint64
	for i := 0; i < s.Size; i++ {
		c := atomic.LoadUint64(&s.Buckets[base+i])
		if c == 0 {
			continue
		}
		counts = append(counts, c)
		sum += c
		if c > d.MaxBucket {
			d.MaxBucket = c
		}
		if d.MinNonEmpty == 0 || c < d.MinNonEmpty {
			d.MinNonEmpty = c
		}
	}
	d.NonEmptyBuckets = len(counts)
	d.Fill = float64(len(counts)) / float64(s.Size)
	if len(counts) == 0 {
		return d
	}
	d.MeanNonEmpty = float64(sum) / float64(len(counts))
	if d.MeanNonEmpty > 0 {
		d.Skew = float64(d.MaxBucket) / d.MeanNonEmpty
	}
	slices.Sort(counts)
	d.P50 = percentile(counts, 0.50)
	d.P90 = percentile(counts, 0.90)
	d.P99 = percentile(counts, 0.99)
	return d
}

// percentile returns the p-quantile of an ascending-sorted slice using the
// nearest-rank method. sorted must be non-empty.
func percentile(sorted []uint64, p float64) uint64 {
	idx := int(p * float64(len(sorted)))
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

// Snapshot copies the counters of s — buckets, level totals, document
// count — into dst, reusing its capacity: the pre-image a savepoint's
// rollback puts back with Restore. Writer only: s has a single mutator, so
// plain loads see its counts.
func (s *IndexSketch) Snapshot(dst []uint64) []uint64 {
	dst = append(dst[:0], s.Buckets...)
	dst = append(dst, s.levelTotals...)
	return append(dst, s.docCount.Load())
}

// Restore sets the counters from a Snapshot of s, with atomic stores for
// the readers loading them concurrently, and reports whether it did: a
// snapshot of another shape is ignored, as a live sketch keeps its index's
// shape.
func (s *IndexSketch) Restore(src []uint64) bool {
	nb := len(s.Buckets)
	if len(src) != nb+len(s.levelTotals)+1 {
		return false
	}
	for i := range s.Buckets {
		setCounter(&s.Buckets[i], src[i])
	}
	for l := range s.levelTotals {
		atomic.StoreUint64(&s.levelTotals[l], src[nb+l])
	}
	s.docCount.Store(src[nb+len(s.levelTotals)])
	return true
}

// Reset zeroes all buckets, level totals, and the document count.
func (s *IndexSketch) Reset() {
	for i := range s.Buckets {
		atomic.StoreUint64(&s.Buckets[i], 0)
	}
	for i := range s.levelTotals {
		atomic.StoreUint64(&s.levelTotals[i], 0)
	}
	s.docCount.Store(0)
}
