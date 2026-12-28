package vindex

import (
	"bytes"
	"fmt"
	"math"
	"slices"

	"github.com/anyproto/any-store/v2/internal/btree"
	"github.com/anyproto/any-store/v2/internal/vecf"
)

// Candidate is one ANN result: the document id and its distance to the query.
type Candidate struct {
	DocID    []byte
	Distance float32
}

// SearchCandidates runs the ANN beam search and returns up to ef live
// candidates with their distances, in (distance, docId) ascending order — a
// TOTAL order, so identical queries on identical snapshots return identical
// sequences (query verb coherence). Membership of the ef-cut is likewise
// deterministic: the beam admits at the boundary by (dist, label), so the
// result is the unique (dist,label)-smallest ef of the visited set. Unlike
// Search it does NOT rank/truncate to k — the query pipeline's k-cut/sort/limit
// own the final windowing.
func (ix *Index) SearchCandidates(rtx *btree.ReadTx, query []float32, ef int) ([]Candidate, error) {
	if len(query) != ix.dim {
		return nil, fmt.Errorf("vindex: dim mismatch: got %d want %d", len(query), ix.dim)
	}
	mt, err := ix.readMeta(rtx)
	if err != nil {
		return nil, err
	}
	if !mt.hasEntry {
		return nil, nil
	}
	if ef <= 0 {
		ef = ix.efS
	}
	s := ix.getSearcher(rtx, query)
	defer ix.putSearcher(s)
	if ix.normalize {
		s.normBuf = normalizeInto(s.normBuf, query)
		s.query = s.normBuf
	}
	// Enable the int8 byte-kernel distance for this (read-only) search and
	// precompute Σquery, the offset-binary correction term. Never set on Insert.
	if ix.distInt8 != nil {
		s.byteDistOn = true
		var sum float32
		for _, x := range s.query {
			sum += x
		}
		s.qsum = sum
	}
	s.checkDeleted = mt.deletedCount > 0
	// The RAM mirror and vector tier are fed ONLY from committed snapshots. On a
	// writer's view the meta gen/labels may be uncommitted: publishing a mirror
	// tagged with an uncommitted gen, or growing the tier past an uncommitted
	// nextLabel, would serve rolled-back adjacency/vectors to committed readers
	// once a later commit reuses the same gens/labels. A search inside a write tx
	// instead falls back to direct btree reads (nil l0/tierData), which correctly
	// see the tx's own in-progress graph.
	if ix.hybrid && !rtx.IsWriteTx() {
		if s.l0, err = ix.layer0Mirror(rtx, mt); err != nil {
			return nil, err
		}
		if ix.vecCache {
			if s.tierData, err = ix.vtier.ensure(rtx, ix.vvec, mt.nextLabel); err != nil {
				return nil, err
			}
			s.tierStride = ix.vtier.stride
		}
	}
	epn := mt.entryLabel
	for lc := mt.topLayer; lc > 0; lc-- {
		if epn, err = s.greedyClosest(epn, lc); err != nil {
			return nil, err
		}
	}
	found, err := s.searchLayer(epn, ef, 0)
	if err != nil {
		return nil, err
	}
	out := make([]Candidate, 0, len(found))
	var kbuf []byte
	for _, c := range found {
		docID, derr := rtx.Get(ix.vlbl, labelKey(kbuf, c.label))
		if derr != nil {
			return nil, derr
		}
		out = append(out, Candidate{DocID: append([]byte(nil), docID...), Distance: c.dist})
	}
	// found arrives (dist, label)-ascending from the beam; re-sort ties by docId
	// so the returned sequence is the (distance, docId) total order the query
	// layer's TotallyOrdered contract promises (labels are insertion-ordered,
	// docIds are not — the two tie orders differ).
	slices.SortFunc(out, func(a, b Candidate) int {
		if c := vecf.CompareDistance(a.Distance, b.Distance); c != 0 {
			return c
		}
		return bytes.Compare(a.DocID, b.DocID)
	})
	return out, nil
}

// EfSearch returns the index's default query-time candidate-list size.
func (ix *Index) EfSearch() int { return ix.efS }

// searcher carries the reusable per-operation buffers for traversing the
// btree-resident graph. One searcher serves a single Insert or Search call
// (not safe to share across goroutines). Vectors are read zero-copy into
// float32-backed scratch; adjacency into a reused byte buffer.
type searcher struct {
	ix    *Index
	rtx   *btree.ReadTx
	query []float32

	// l0 is the RAM layer-0 mirror for hybrid-mode READ searches; when set,
	// layer-0 neighbour and deleted lookups are served from it instead of the
	// btree. nil on the write path (Insert), which must see the in-progress graph.
	l0 *l0Mirror

	// tierData is a captured snapshot of the vector-tier slab for hybrid READ
	// searches; when non-nil, vecOf reads vectors from it instead of the btree.
	// nil on the write path. tierStride is the per-record byte stride.
	tierData   []byte
	tierStride int

	vbuf   []byte
	vf     []float32 // aliases vbuf — vector A (reused each read)
	vbuf2  []byte
	vf2    []float32 // aliases vbuf2 — vector B (held during pairwise prune)
	qbuf   []byte    // quantized-record read buffer for vf (int8 mode)
	qbuf2  []byte    // quantized-record read buffer for vf2 (int8 mode)
	recBuf []byte    // raw int8 record buffer for the byte-kernel distance path

	// normBuf holds the unit-normalized query for a Cosine index (the stored
	// vectors are normalized too, so distance is a dot product). Reused per op.
	normBuf []float32

	adjbuf  []byte
	nbrs    []uint32
	keyBuf  []byte
	visited u32set // search frontier's visited set (flat, O(1) reset)

	cand cheap
	res  cheap
	out  []candidate

	// dirtyL0 accumulates the layer-0 labels an Insert/Delete changes (new node,
	// its back-link neighbours, tombstoned labels) for the hybrid dirty ring.
	// Reused across inserts via the pooled searcher; reset at the start of Insert.
	dirtyL0 []uint32

	// byteDistOn enables the int8 byte-kernel query distance (set only on the
	// read/Search path, never during Insert, so builds stay on the float path).
	// qsum is Σ of the query components — the offset-binary correction term.
	qsum       float32
	byteDistOn bool

	// checkDeleted gates the per-visited-node tombstone read. When the index has
	// no tombstones (the common case, and always during a fresh build) every node
	// is live, so we skip that extra adjacency read entirely.
	checkDeleted bool

	// Vector cache (lever 1), consulted by vecOf/vec2Of on the insert path. Spans
	// a whole write BATCH: across the inserts in one WriteTx the same hub vectors
	// are read repeatedly, and vectors are immutable, so each is read from the
	// btree at most once per batch. Bounded by a configurable cap (ix.vcacheCap);
	// see vcache.go. Disabled on the read path (vcacheOn=false), where the hybrid
	// vecTier already serves this role. vcacheTx tracks the tx the cache was last
	// reset for, to detect a batch boundary.
	vcacheOn bool
	vcache   vecCache
	vcacheTx *btree.ReadTx
	// vcacheNext is the label high-water mark ("all cached labels < vcacheNext")
	// used by beginVecCache's rollback detection.
	vcacheNext uint32

	// write-path scratch reused by addNeighbor (insert connect phase, which runs
	// after searchLayer so these don't overlap with the read buffers above).
	naKey [4]byte // neighbour key buffer (field of the pooled searcher so the
	//                  big-endian label key handed to the btree doesn't heap-escape
	//                  per addNeighbor call)
	naAdj []byte     // a's adjacency record read buffer
	naEnc []byte     // re-encoded adjacency write buffer
	naDec [][]uint32 // decoded per-layer neighbour lists (reused)

	// neighbour-selection-heuristic scratch.
	sel      []candidate // selected diverse neighbours (reused)
	naCand   []candidate // candidate set for an addNeighbor prune (reused)
	aVecBuf  []float32   // stable copy of the centre vector during a prune
	keptVecs []float32   // RAM cache of kept-neighbour vectors (m*dim, reused)
}

// beginVecCache turns the vector cache on for an insert and resets it at a batch
// boundary. Within one batch the cache persists across inserts. Disabled when
// ix.vcacheCap <= 0. Reset is O(1) and allocation-free after the first batch
// (the arena and probe table are reused).
//
// nextLabel is the meta's label high-water mark at the start of this insert.
// A batch boundary is EITHER a different tx pointer OR nextLabel moving
// backwards: the pointer alone is unsound because (a) a savepoint rollback
// keeps the same btree WriteTx while releasing labels, and (b) pooled WriteTx
// objects can be reissued at the same address right after a rollback. In both
// cases the released labels are re-allocated for DIFFERENT vectors, and serving
// the cached ghosts would silently corrupt neighbour selection for the rest of
// the batch. Labels only ever move backwards via rollback, so `nextLabel <
// vcacheNext` detects exactly those cases.
func (s *searcher) beginVecCache(nextLabel uint32) {
	if s.ix.vcacheCap <= 0 {
		s.vcacheOn = false
		return
	}
	s.vcacheOn = true
	if s.vcacheTx != s.rtx || nextLabel < s.vcacheNext {
		s.vcache.reset(s.ix.dim, s.ix.vcacheCap)
		s.vcacheTx = s.rtx
	}
	// This insert allocates nextLabel itself, so cached labels stay < nextLabel+1.
	s.vcacheNext = nextLabel + 1
}

func (ix *Index) newSearcher(rtx *btree.ReadTx, query []float32) *searcher {
	vf := make([]float32, ix.dim)
	vf2 := make([]float32, ix.dim)
	return &searcher{
		ix:    ix,
		rtx:   rtx,
		query: query,
		vf:    vf,
		vbuf:  f32bytes(vf),
		vf2:   vf2,
		vbuf2: f32bytes(vf2),
	}
}

// distToQuery returns the distance from the (fixed) query to label's stored
// vector. For an eligible int8 read search it uses the SIMD byte kernel straight
// on the stored bytes (no dequant); otherwise it decodes to float32 and applies
// the metric's distance function. Both produce the same ranking.
func (s *searcher) distToQuery(label uint32) (float32, error) {
	if s.byteDistOn {
		rec, err := s.rawRecOf(label)
		if err != nil {
			return 0, err
		}
		scale, comps, ok := int8ScaleBytes(rec, s.ix.dim)
		if !ok {
			return 0, fmt.Errorf("vindex: bad quantized vector record len %d", len(rec))
		}
		return s.ix.distInt8(s.query, scale, comps, s.qsum), nil
	}
	v, err := s.vecOf(label)
	if err != nil {
		return 0, err
	}
	return s.ix.dist(s.query, v), nil
}

// rawRecOf returns label's raw stored record ([scale][offset-binary comps]),
// from the RAM vector tier when present else the btree (into recBuf). The slice
// is valid until the next rawRecOf call; distInt8 consumes it immediately.
func (s *searcher) rawRecOf(label uint32) ([]byte, error) {
	if s.tierData != nil {
		off := int(label) * s.tierStride
		return s.tierData[off : off+s.tierStride], nil
	}
	s.keyBuf = labelKey(s.keyBuf, label)
	rec, err := s.rtx.AppendValue(s.ix.vvec, s.keyBuf, s.recBuf[:0])
	if err != nil {
		return nil, err
	}
	s.recBuf = rec
	return rec, nil
}

// vecOf reads label's vector into the primary scratch (valid until the next
// vecOf call). On the hybrid read path with the vector tier, the record comes
// from the RAM slab instead of the btree; decoding is identical either way.
func (s *searcher) vecOf(label uint32) ([]float32, error) {
	if !s.vcacheOn {
		return s.readVec(label)
	}
	dst, hit := s.vcache.reserve(label)
	if hit {
		return dst, nil
	}
	v, err := s.readVec(label) // miss: read into vf scratch
	if err != nil {
		return nil, err
	}
	if dst == nil { // cache full: return scratch directly (valid until next read)
		return v, nil
	}
	copy(dst, v) // copy into the stable arena slot
	return dst, nil
}

// readVec is vecOf's uncached body: reads label's vector into the primary scratch
// (vf), from the hybrid vector tier when present else the btree.
func (s *searcher) readVec(label uint32) ([]float32, error) {
	if s.tierData != nil {
		off := int(label) * s.tierStride
		rec := s.tierData[off : off+s.tierStride]
		if s.ix.quant != QuantNone {
			if v, ok := decodeVecInto(rec, s.ix.dim, s.ix.quant, s.vf); ok {
				return v, nil
			}
			return nil, fmt.Errorf("vindex: bad quantized vector record len %d", len(rec))
		}
		return bytesAsF32(rec, s.ix.dim), nil
	}
	s.keyBuf = labelKey(s.keyBuf, label)
	if s.ix.quant != QuantNone {
		var err error
		// A read that failed is the caller's error, not a record of length 0.
		if s.qbuf, err = s.rtx.AppendValue(s.ix.vvec, s.keyBuf, s.qbuf[:0]); err != nil {
			return nil, err
		}
		if v, ok := decodeVecInto(s.qbuf, s.ix.dim, s.ix.quant, s.vf); ok {
			return v, nil
		}
		return nil, fmt.Errorf("vindex: bad quantized vector record len %d", len(s.qbuf))
	}
	b, err := s.rtx.AppendValue(s.ix.vvec, s.keyBuf, s.vbuf[:0])
	if err != nil {
		return nil, err
	}
	if len(b) != s.ix.dim*4 {
		return nil, fmt.Errorf("vindex: bad vector record len %d", len(b))
	}
	if &b[0] == &s.vbuf[0] {
		return s.vf, nil
	}
	return bytesAsF32(b, s.ix.dim), nil
}

// vec2Of reads label's vector into the secondary scratch (held across a prune).
// When the per-insert cache is on it returns a stable cache slice instead — the
// "secondary scratch" distinction exists only to stop vecOf clobbering a held
// vector, which the cache (distinct stable slabs per label) already guarantees.
func (s *searcher) vec2Of(label uint32) ([]float32, error) {
	if !s.vcacheOn {
		return s.readVec2(label)
	}
	dst, hit := s.vcache.reserve(label)
	if hit {
		return dst, nil
	}
	v, err := s.readVec2(label)
	if err != nil {
		return nil, err
	}
	if dst == nil { // cache full: return scratch directly (valid until next read)
		return v, nil
	}
	copy(dst, v)
	return dst, nil
}

// readVec2 is vec2Of's uncached body: reads into the secondary scratch (vf2).
func (s *searcher) readVec2(label uint32) ([]float32, error) {
	s.keyBuf = labelKey(s.keyBuf, label)
	if s.ix.quant != QuantNone {
		var err error
		// A read that failed is the caller's error, not a record of length 0.
		if s.qbuf2, err = s.rtx.AppendValue(s.ix.vvec, s.keyBuf, s.qbuf2[:0]); err != nil {
			return nil, err
		}
		if v, ok := decodeVecInto(s.qbuf2, s.ix.dim, s.ix.quant, s.vf2); ok {
			return v, nil
		}
		return nil, fmt.Errorf("vindex: bad quantized vector record len %d", len(s.qbuf2))
	}
	b, err := s.rtx.AppendValue(s.ix.vvec, s.keyBuf, s.vbuf2[:0])
	if err != nil {
		return nil, err
	}
	if len(b) != s.ix.dim*4 {
		return nil, fmt.Errorf("vindex: bad vector record len %d", len(b))
	}
	if &b[0] == &s.vbuf2[0] {
		return s.vf2, nil
	}
	return bytesAsF32(b, s.ix.dim), nil
}

func (s *searcher) adjBytesOf(label uint32) ([]byte, error) {
	s.keyBuf = labelKey(s.keyBuf, label)
	b, err := s.rtx.AppendValue(s.ix.vadj, s.keyBuf, s.adjbuf[:0])
	if err != nil {
		return nil, err
	}
	s.adjbuf = b
	return b, nil
}

func (s *searcher) isDeleted(label uint32) (bool, error) {
	b, err := s.adjBytesOf(label)
	if err != nil {
		return false, err
	}
	_, deleted, err := adjHeader(b)
	return deleted, err
}

// neighborsAt returns label's neighbours at layer, served from the RAM mirror
// when available (hybrid read path, layer 0) else from the btree.
func (s *searcher) neighborsAt(label uint32, layer int32) ([]uint32, error) {
	if s.l0 != nil && layer == 0 {
		return s.l0.neighbors(label), nil
	}
	adjB, err := s.adjBytesOf(label)
	if err != nil {
		return nil, err
	}
	s.nbrs, err = adjNeighbors(adjB, layer, s.nbrs)
	return s.nbrs, err
}

// isDeletedAt reports whether label is tombstoned, from the mirror on the hybrid
// layer-0 read path, else from the btree.
func (s *searcher) isDeletedAt(label uint32, layer int32) (bool, error) {
	if s.l0 != nil && layer == 0 {
		return s.l0.isDeleted(label), nil
	}
	return s.isDeleted(label)
}

// selectNeighborsHeuristic picks up to m diverse neighbours from cands (which
// must be sorted closest-first, with cand.dist = distance to the centre node)
// using Malkov's Algorithm 4: keep a candidate only if it is closer to the
// centre than to every already-kept neighbour. Plain "keep the m closest"
// instead fills a node's edges with same-cluster points and keeps no long-range
// bridges, fragmenting the graph on clustered (real-embedding) data so recall
// plateaus far below 1 regardless of ef. The result aliases s.sel (reused) —
// the caller must copy out the labels before the next heuristic call.
//
// Buffers: candidate vectors are read into the secondary scratch (vec2Of, vf2),
// kept-neighbour vectors into the primary scratch (vecOf, vf); the two never
// alias, and any centre vector the caller needs must live in its own buffer.
func (s *searcher) selectNeighborsHeuristic(cands []candidate, m int) ([]candidate, error) {
	if len(cands) <= m {
		return cands, nil
	}
	// Cache kept-neighbour vectors in a reused RAM slab (m*dim floats, bounded by
	// graph degree — not N). Each candidate is read from the btree once (vec2Of);
	// the inner "closer to a kept neighbour?" check then runs entirely in RAM,
	// instead of re-reading every kept vector from the btree per candidate. This
	// removes the dominant cost of the heuristic (it was ~64% of insert time, all
	// btree reads). Distances use the same SIMD kernel; results are identical.
	dim := s.ix.dim
	// m*dim is checked before it is computed: at a large M and Dim it passes
	// what a 32-bit int holds, and the slab then grows with the vectors kept.
	if dim > 0 && m <= math.MaxInt/dim && cap(s.keptVecs) < m*dim {
		s.keptVecs = make([]float32, m*dim)
	}
	kept := s.keptVecs[:0]
	s.sel = s.sel[:0]
	for ci := range cands {
		if len(s.sel) >= m {
			break
		}
		c := cands[ci]
		cv, err := s.vec2Of(c.label)
		if err != nil {
			return nil, err
		}
		keep := true
		for r := 0; r < len(s.sel); r++ {
			rv := kept[r*dim : r*dim+dim]
			if s.ix.dist(cv, rv) < c.dist {
				keep = false
				break
			}
		}
		if keep {
			kept = append(kept, cv...) // copy into the slab (cv is reused scratch)
			s.sel = append(s.sel, c)
		}
	}
	return s.sel, nil
}

// insertionSortCands sorts candidates ascending by distance, in place and
// allocation-free. Used on the tiny addNeighbor candidate set (<= maxConn+1),
// where insertion sort beats a general sort and avoids reflection (sort.Slice).
func insertionSortCands(c []candidate) {
	for i := 1; i < len(c); i++ {
		x := c[i]
		j := i - 1
		for j >= 0 && c[j].dist > x.dist {
			c[j+1] = c[j]
			j--
		}
		c[j+1] = x
	}
}

// greedyClosest walks one layer toward the query, returning the closest label.
func (s *searcher) greedyClosest(ep uint32, layer int32) (uint32, error) {
	best := ep
	bestDist, err := s.distToQuery(best)
	if err != nil {
		return 0, err
	}
	for {
		adjB, err := s.adjBytesOf(best)
		if err != nil {
			return 0, err
		}
		s.nbrs, err = adjNeighbors(adjB, layer, s.nbrs)
		if err != nil {
			return 0, err
		}
		improved := false
		for _, nb := range s.nbrs {
			d, err := s.distToQuery(nb)
			if err != nil {
				return 0, err
			}
			if d < bestDist {
				bestDist, best, improved = d, nb, true
			}
		}
		if !improved {
			return best, nil
		}
	}
}

// searchLayer is the two-heap HNSW layer search. Deleted nodes are still
// expanded (they route) but never enter the result set. Returns results
// closest-first.
func (s *searcher) searchLayer(ep uint32, ef int, layer int32) ([]candidate, error) {
	s.visited.reset()
	s.cand.reset(false)
	s.res.reset(true)

	d0, err := s.distToQuery(ep)
	if err != nil {
		return nil, err
	}
	s.visited.visit(ep)
	s.cand.push(candidate{d0, ep})
	epDel := false
	if s.checkDeleted {
		if epDel, err = s.isDeletedAt(ep, layer); err != nil {
			return nil, err
		}
	}
	if !epDel {
		s.res.push(candidate{d0, ep})
	}

	for s.cand.len() > 0 {
		cur := s.cand.pop()
		if s.res.len() >= ef && cur.dist > s.res.peek().dist {
			break
		}
		// nbrs may alias the read-only mirror slice (hybrid layer 0) or the
		// reused s.nbrs buffer (btree); iterate it read-only either way.
		nbrs, nerr := s.neighborsAt(cur.label, layer)
		if nerr != nil {
			return nil, nerr
		}
		for _, nb := range nbrs {
			if !s.visited.visit(nb) {
				continue // already seen
			}
			d, err := s.distToQuery(nb)
			if err != nil {
				return nil, err
			}
			// Admission at the ef boundary is (dist, label)-lexicographic, not
			// distance-only: on an exact-distance tie with the current worst
			// result, the smaller label wins. This makes the result MEMBERSHIP
			// the unique (dist,label)-smallest ef of the visited set, instead of
			// an arbitrary tie subset dependent on traversal order.
			if s.res.len() >= ef && !candLess(candidate{d, nb}, s.res.peek()) {
				continue
			}
			s.cand.push(candidate{d, nb})
			if s.checkDeleted {
				del, derr := s.isDeletedAt(nb, layer)
				if derr != nil {
					return nil, derr
				}
				if del {
					continue
				}
			}
			s.res.push(candidate{d, nb})
			if s.res.len() > ef {
				s.res.pop()
			}
		}
	}

	s.out = s.out[:0]
	for s.res.len() > 0 {
		s.out = append(s.out, s.res.pop())
	}
	for i, j := 0, len(s.out)-1; i < j; i, j = i+1, j-1 {
		s.out[i], s.out[j] = s.out[j], s.out[i]
	}
	return s.out, nil
}
