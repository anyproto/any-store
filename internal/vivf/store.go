package vivf

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/anyproto/any-store/v2/internal/btree"
	"github.com/anyproto/any-store/v2/internal/simd"
	"github.com/anyproto/any-store/v2/internal/vecf"
)

// Candidate is one search result: the document id and its distance to the query
// (cosine distance for a normalized index, L2 otherwise). Smaller is closer.
type Candidate struct {
	DocID    []byte
	Distance float32
}

// StoreParams configures a btree-resident IVF-SQ index.
type StoreParams struct {
	Dim       int
	NList     int
	Assign    int  // closure factor: each vector placed in its Assign nearest cells, at most maxDocCells
	NProbe    int  // default cells scanned per search
	Normalize bool // cosine: store/query unit-normalized vectors
	KMeansPP  bool
	Seed      int64
}

// defaultNProbe is the cells a search probes when the index names none.
const defaultNProbe = 16

func (p *StoreParams) withDefaults() {
	if p.Assign < 1 {
		p.Assign = 1
	}
	p.Assign = min(p.Assign, maxDocCells)
	if p.NProbe < 1 {
		p.NProbe = defaultNProbe
	}
}

// StoreIndex is a btree-resident IVF-SQ index: vectors are partitioned into
// nlist coarse cells and each is stored as an int8 scalar-quantized full vector
// under its cell(s), scanned directly with exact int8 distance. It owns no
// vector state beyond the coarse centroids (read once into RAM at open); the
// inverted lists and label maps live in btree namespaces and are read at the tx
// snapshot — so it is MVCC-consistent and multiprocess-safe, like internal/vindex.
type StoreIndex struct {
	vmeta, vcb, vcell, vvec, vlbl, vdoc *btree.Namespace
	// build is the identity of the build this object was opened for or
	// made by (meta.build).
	build uint64

	dim, nlist, nprobe, assign int
	normalize                  bool

	// byteDist enables the SIMD float×byte distance on the read path: cell
	// records are scored straight from their stored bytes (no dequant). Set
	// when a byte kernel is available for this CPU.
	byteDist bool

	metaRoot uint32

	// coarse is the RAM-resident centroid table, held as ONE flat, contiguous
	// float32 view of its :cb blob (an arena) rather than nested slices: opening
	// an index aliases the blob with zero extra allocation, and the hot loops
	// read it contiguously. Row c is coarseRow(c).
	coarse []float32 // nlist·dim

	searchers sync.Pool // *searcher — reusable per-query scratch (alloc-free search)
	// wide is the scratch of the searches told to read wideScratch vectors or more
	// (SearchWide), whose tables grow with the vectors they read: collecting a
	// table costs its size, which an ordinary search handed one would pay on every
	// query.
	wide sync.Pool
}

// cand is one scanned candidate: a label and its exact distance.
type cand struct {
	label uint32
	dist  float32
}

// cellDist pairs a coarse cell index with the query's distance to its centroid.
type cellDist struct {
	idx  int
	dist float32
}

// searcher holds all per-query scratch so a search allocates nothing beyond its
// result. Pooled on the index and reused across queries.
type searcher struct {
	normBuf []float32
	cd      []cellDist
	cands   []cand
	dedup   u32fmap // label -> best distance, map-free with O(1) reset
	docOff  [][2]int
	vbufF32 []float32 // reused dequant target for a cell record (scalar path)
	dbuf    []byte    // reused :lbl (docID) read buffer
	seek    [8]byte   // the key scanCell seeks

	// byteDist mirrors StoreIndex.byteDist for this (read-only) search; qsum=Σq
	// and qnorm2=‖q‖² are the per-query terms of the offset-binary byte distance.
	byteDist bool
	qsum     float32
	qnorm2   float32
}

// coarseRow returns coarse centroid c (a view into the flat coarse arena).
func (ix *StoreIndex) coarseRow(c int) []float32 {
	return ix.coarse[c*ix.dim : (c+1)*ix.dim]
}

// nearestCellsInto fills out with the n coarse cells nearest (L2) to q, reusing
// the scratch slice, and leaves every cell in *scratch sorted by distance. The
// flat-coarse cell finder for both search and build/insert.
//
// Cells at an exact distance tie (duplicated centroids, say) come out in the
// order this distance-only sort of this input leaves them. Every release has
// placed vectors and probed cells in that order, so it must not change: a
// vector placed in one cell of a tie by one release would be missed by another
// release probing a different one (see tiedCells).
func (ix *StoreIndex) nearestCellsInto(q []float32, n int, scratch *[]cellDist, out []int) []int {
	cd := *scratch
	if cap(cd) < ix.nlist {
		cd = make([]cellDist, ix.nlist)
	} else {
		cd = cd[:ix.nlist]
	}
	for c := 0; c < ix.nlist; c++ {
		cd[c] = cellDist{c, simd.Distance(q, ix.coarseRow(c))}
	}
	slices.SortFunc(cd, func(a, b cellDist) int { return cmpF32(a.dist, b.dist) })
	if n > ix.nlist {
		n = ix.nlist
	}
	out = out[:0]
	for i := 0; i < n; i++ {
		out = append(out, cd[i].idx)
	}
	*scratch = cd
	return out
}

// wideScratch is how many vectors a search is told to read for it to take its
// scratch from StoreIndex.wide: with fewer it grows no larger than others do.
const wideScratch = 4096

// maxTieProbes bounds the cells a search adds for a tie (tiedCells), so a query
// against many duplicated centroids stays a bounded number of cell seeks.
const maxTieProbes = 64

// tiedCells returns the cells a search reads past the first n of ranked (as
// nearestCellsInto leaves it): up to maxTieProbes more, exactly as near as the
// n-th. Which cell of such a tie a vector went in is down to the sort that
// ranked the cells when it was written; a build whose sort ordered equal
// elements differently (a release built with another Go version) put tied
// vectors in other cells of the tie, and the extra cells give bounded coverage
// of those. They come in the sort's order or, when more than maxTieProbes tie,
// are the lowest-index ones, so a larger tie is covered only in part.
func tiedCells(ranked []cellDist, n int) []cellDist {
	if n == 0 {
		return nil
	}
	end := n
	for end < len(ranked) && ranked[end].dist == ranked[n-1].dist {
		end++
	}
	tied := ranked[n:end]
	if len(tied) > maxTieProbes {
		slices.SortFunc(tied, func(a, b cellDist) int { return a.idx - b.idx })
		tied = tied[:maxTieProbes]
	}
	return tied
}

// nearestCells is the allocating form of nearestCellsInto for the build/insert
// paths (not hot — one assignment per vector).
func (ix *StoreIndex) nearestCells(q []float32, n int) []int {
	var cd []cellDist
	return ix.nearestCellsInto(q, n, &cd, nil)
}

func getSearcher(pool *sync.Pool) *searcher {
	if v := pool.Get(); v != nil {
		return v.(*searcher)
	}
	return &searcher{}
}

func storeNsNames(prefix string) [6]string {
	return [6]string{prefix + nsMeta, prefix + nsCB, prefix + nsCell, prefix + nsVec, prefix + nsLbl, prefix + nsDoc}
}

// DropNamespaces deletes every btree namespace backing an IVF index.
func DropNamespaces(wtx *btree.WriteTx, prefix string) error {
	for _, name := range storeNsNames(prefix) {
		if err := wtx.DeleteNamespace(name); err != nil && !errors.Is(err, btree.ErrNamespaceNotFound) {
			return err
		}
	}
	return nil
}

// BulkBuild trains the coarse quantizer on (ids, vecs) and writes the whole index:
// centroids to :cb, per-cell int8 vectors to :cell, and the label↔docID maps
// (see place). ids[i] is the document id for vecs[i], which gets label i.
func BulkBuild(wtx *btree.WriteTx, prefix string, p StoreParams, ids [][]byte, vecs [][]float32) (*StoreIndex, error) {
	if p.Dim <= 0 {
		return nil, fmt.Errorf("vivf: dim %d must be positive", p.Dim)
	}
	if len(vecs) == 0 {
		// k-means needs at least one point; an IVF store cannot exist without
		// trained centroids. (Rebuild handles the emptied-index case itself by
		// keeping the previous centroids.)
		return nil, fmt.Errorf("vivf: cannot build from an empty vector set")
	}
	if len(ids) != len(vecs) {
		return nil, fmt.Errorf("vivf: ids/vecs length mismatch: %d != %d", len(ids), len(vecs))
	}
	for i, v := range vecs {
		if len(v) != p.Dim {
			return nil, fmt.Errorf("vivf: vec %d dim mismatch: got %d want %d", i, len(v), p.Dim)
		}
	}
	p.withDefaults()
	ix := &StoreIndex{dim: p.Dim, nlist: p.NList, nprobe: p.NProbe, assign: p.Assign, normalize: p.Normalize}
	ix.byteDist = simd.AcceleratedFloatByte()

	names := storeNsNames(prefix)
	ns := make([]*btree.Namespace, len(names))
	for i, name := range names {
		n, err := ensureNS(wtx, name)
		if err != nil {
			return nil, err
		}
		ns[i] = n
	}
	ix.vmeta, ix.vcb, ix.vcell, ix.vvec, ix.vlbl, ix.vdoc = ns[0], ns[1], ns[2], ns[3], ns[4], ns[5]

	// Normalize a working copy (cosine -> unit vectors). The unit vectors land in
	// one contiguous arena (one allocation + better locality) instead of a fresh
	// slice per vector; norm[i] is a view into it.
	norm := make([][]float32, len(vecs))
	if p.Normalize {
		arena := make([]float32, len(vecs)*p.Dim)
		parallelRange(len(vecs), func(lo, hi int) {
			for i := lo; i < hi; i++ {
				norm[i] = normalizeInto(arena[i*p.Dim:(i+1)*p.Dim:(i+1)*p.Dim], vecs[i])
			}
		})
	} else {
		copy(norm, vecs)
	}

	// Train the coarse quantizer. The centroids are persisted and then held as
	// the flat view of that blob (same layout the reader gets), so there is one
	// representation, not two.
	coarseN := kmeans(norm, p.NList, 15, p.Seed, p.KMeansPP)
	coarseBlob := encodeCentroids(coarseN)
	if err := wtx.Put(ix.vcb, coarseKey, coarseBlob); err != nil {
		return nil, err
	}
	ix.coarse = bytesAsF32(coarseBlob, ix.nlist*ix.dim)

	// Placing each vector in one cell, a vector whose nearest centroid is
	// unique goes there with no full ranking of the cells (see place).
	var assign []int32
	if min(ix.assign, ix.nlist) == 1 {
		assign = assignUnique(norm, coarseN)
	}
	reconSum, err := ix.place(wtx, ids, norm, assign)
	if err != nil {
		return nil, err
	}

	n := len(vecs)
	reconBase := 0.0
	if n > 0 {
		reconBase = reconSum / float64(n)
	}
	mt := &meta{dim: p.Dim, nlist: p.NList, pqM: legacySubquantizers(p.Dim), assign: p.Assign, nprobe: p.NProbe, normalize: p.Normalize, count: int64(n), nextLabel: uint32(n), reconBase: reconBase, buildCount: int64(n), build: newBuild()}
	if err := wtx.Put(ix.vmeta, metaKey, encodeMeta(mt)); err != nil {
		return nil, err
	}
	ix.build = mt.build
	ix.metaRoot = ix.vmeta.RootPage()
	return ix, nil
}

// placeChunkBytes bounds the int8 records place holds encoded at once: it
// encodes the :cell records a chunk at a time, in key order, not all n up
// front. A var so tests can force many chunks.
var placeChunkBytes = 32 << 20

// place writes the vectors of a build under labels 0..n−1 (build order):
// :lbl in label order, :doc in docID order and :cell in (cell, label) order,
// so each namespace is written as one ascending run of keys and its leaves
// fill left to right instead of splitting mid-tree. Each vector's cells, its
// nearest-cell residual and its int8 record are computed on build-budget
// workers (parallelRange); the btree writes run on the calling goroutine, as
// the write tx is single-threaded, and so do the sorts and the residual sum.
//
// A vector goes in the cells nearestCellsInto ranks first, as an insert's
// does: on an exact distance tie that is the cell every release picks and
// probes. When each vector goes in one cell, assign is required: assign[i] is
// vector i's nearest centroid (assignUnique), used as its cell, or -1 when that
// is not unique (an exact tie, or a NaN distance). A -1 vector, and with
// closure every vector, gets its cells from nearestCellsInto; with closure
// assign is unused. Returns the sum of the squared nearest-cell residuals, the
// drift baseline.
//
// Besides the input and the btree's own memory, it holds 8·Assign+8 bytes per
// vector (cells, residual, sort orders), 16 bytes per cell (8 on 32-bit),
// encoded records of at most max(placeChunkBytes, one record), and, per chunk
// running at once, 4·Dim bytes of residual scratch plus, when the chunk has a
// -1 vector or the index uses closure, 16·NList bytes of cell-distance scratch
// (8·NList on 32-bit). A vector in several cells is encoded once per cell; the
// encoding is deterministic, so its records are identical.
func (ix *StoreIndex) place(wtx *btree.WriteTx, ids [][]byte, norm [][]float32, assign []int32) (float64, error) {
	n := len(norm)
	a := min(ix.assign, ix.nlist) // cells per vector, clamped as nearestCellsInto does

	// cells[i*a:(i+1)*a] are vector i's cells, nearest first; resid[i] is its
	// squared residual to the nearest one.
	cells := make([]int32, n*a)
	resid := make([]float32, n)
	parallelRange(n, func(lo, hi int) {
		var scratch []cellDist
		var ranked []int
		r := make([]float32, ix.dim)
		for i := lo; i < hi; i++ {
			own := cells[i*a : (i+1)*a]
			if a == 1 && assign[i] >= 0 {
				own[0] = assign[i]
			} else {
				ranked = ix.nearestCellsInto(norm[i], a, &scratch, ranked)
				for j, c := range ranked {
					own[j] = int32(c)
				}
			}
			simd.Sub_Into(r, norm[i], ix.coarseRow(int(own[0])))
			resid[i] = sqNorm(r)
		}
	})
	// Summed in label order, one vector after another: the baseline is the
	// same float64 whatever the worker count, and the one earlier releases
	// compute.
	var reconSum float64
	for _, d := range resid {
		reconSum += float64(d)
	}

	// :lbl — label order is key order.
	for i := 0; i < n; i++ {
		if err := ix.writeLabel(wtx, uint32(i), ids[i]); err != nil {
			return 0, err
		}
	}

	// :doc — sorted by docID: a rebuild collects its vectors in the old index's
	// (cell, label) order, so its ids arrive shuffled. Equal ids keep label
	// order, so the last label wins, as when written in label order.
	byDoc := make([]uint32, n)
	for i := range byDoc {
		byDoc[i] = uint32(i)
	}
	slices.SortFunc(byDoc, func(x, y uint32) int {
		if c := bytes.Compare(ids[x], ids[y]); c != 0 {
			return c
		}
		return cmp.Compare(x, y)
	})
	var docBuf []byte
	for _, label := range byDoc {
		docBuf = appendDocCells(docBuf[:0], label, cells[int(label)*a:(int(label)+1)*a])
		if err := wtx.Put(ix.vdoc, ids[label], docBuf); err != nil {
			return 0, err
		}
	}

	// :cell — a counting sort groups the placements by cell, labels ascending
	// within a cell: byCell[start[c]:start[c+1]] are the labels in cell c.
	start := make([]int, ix.nlist+1)
	for _, c := range cells {
		start[int(c)+1]++
	}
	for c := 0; c < ix.nlist; c++ {
		start[c+1] += start[c]
	}
	byCell := make([]uint32, len(cells))
	next := slices.Clone(start[:ix.nlist])
	for i, c := range cells {
		byCell[next[c]] = uint32(i / a)
		next[c]++
	}

	// Encode a chunk of records in parallel, each into its fixed-size slot of
	// the arena, then write the chunk in key order; Put copies the value. A
	// record of any other length (a vector without dim components) fails the
	// build before its chunk is written.
	l2 := !ix.normalize
	recSize := int8RecordSize(ix.dim, l2)
	chunk := min(max(placeChunkBytes/recSize, 1), len(byCell))
	arena := make([]byte, chunk*recSize)
	var keyBuf []byte
	cell := 0
	for lo := 0; lo < len(byCell); lo += chunk {
		hi := min(lo+chunk, len(byCell))
		var bad atomic.Int64 // the chunk's first slot holding a wrong-length record
		bad.Store(math.MaxInt64)
		parallelRange(hi-lo, func(plo, phi int) {
			for k := plo; k < phi; k++ {
				rec := encodeVecInt8(arena[k*recSize:k*recSize:(k+1)*recSize], norm[byCell[lo+k]], l2)
				if len(rec) != recSize {
					for b := bad.Load(); int64(k) < b && !bad.CompareAndSwap(b, int64(k)); b = bad.Load() {
					}
				}
			}
		})
		if k := bad.Load(); k != math.MaxInt64 {
			label := byCell[lo+int(k)]
			return 0, fmt.Errorf("vivf: vector %d encodes to a %d-byte record, want %d", label, len(encodeVecInt8(nil, norm[label], l2)), recSize)
		}
		for j := lo; j < hi; j++ {
			for start[cell+1] <= j {
				cell++
			}
			keyBuf = cellKey(keyBuf, uint32(cell), byCell[j])
			k := j - lo
			if err := wtx.Put(ix.vcell, keyBuf, arena[k*recSize:(k+1)*recSize]); err != nil {
				return 0, err
			}
		}
	}
	return reconSum, nil
}

// writeLabel records the label → docID map entry.
func (ix *StoreIndex) writeLabel(wtx *btree.WriteTx, label uint32, docID []byte) error {
	var lk [4]byte
	binary.BigEndian.PutUint32(lk[:], label)
	return wtx.Put(ix.vlbl, lk[:], docID)
}

// putDocCells records, under docID, the label and the cells it was placed in — so
// delete/update can remove its :cell entries without scanning.
func (ix *StoreIndex) putDocCells(wtx *btree.WriteTx, docID []byte, label uint32, cells []int) error {
	return wtx.Put(ix.vdoc, docID, appendDocCells(make([]byte, 0, 4+1+4*len(cells)), label, cells))
}

// maxDocCells is the most cells a vector is placed in: its :doc record holds
// the count in one byte. A larger closure, which an earlier release took and
// stored in an index's meta record, is taken as this one: placed in 256 cells,
// a vector's count would read 0, and a delete would leave its entries in them.
const maxDocCells = 1<<8 - 1

// appendDocCells appends the :doc record of a vector to buf: label(le32), the
// cell count (one byte, at most maxDocCells), then each cell(le32).
func appendDocCells[C int | int32](buf []byte, label uint32, cells []C) []byte {
	buf = binary.LittleEndian.AppendUint32(buf, label)
	buf = append(buf, byte(len(cells)))
	for _, c := range cells {
		buf = binary.LittleEndian.AppendUint32(buf, uint32(c))
	}
	return buf
}

func decodeDocCells(data []byte) (label uint32, cells []uint32) {
	label = binary.LittleEndian.Uint32(data)
	n := int(data[4])
	off := 5
	cells = make([]uint32, n)
	for i := 0; i < n; i++ {
		cells[i] = binary.LittleEndian.Uint32(data[off:])
		off += 4
	}
	return label, cells
}

// OpenTx resolves an existing index, reading params and centroids into RAM.
func OpenTx(rtx *btree.ReadTx, prefix string) (*StoreIndex, error) {
	names := storeNsNames(prefix)
	ns := make([]*btree.Namespace, len(names))
	for i, name := range names {
		n, err := rtx.GetNamespace(name)
		if err != nil {
			return nil, err
		}
		ns[i] = n
	}
	ix := &StoreIndex{}
	ix.vmeta, ix.vcb, ix.vcell, ix.vvec, ix.vlbl, ix.vdoc = ns[0], ns[1], ns[2], ns[3], ns[4], ns[5]

	b, err := rtx.Get(ix.vmeta, metaKey)
	if err != nil {
		return nil, err
	}
	mt, err := decodeMeta(b)
	if err != nil {
		return nil, err
	}
	ix.build = mt.build
	ix.dim, ix.nlist = mt.dim, mt.nlist
	ix.nprobe, ix.assign, ix.normalize = mt.nprobe, min(mt.assign, maxDocCells), mt.normalize
	if ix.nprobe < 1 {
		// No build stores 0 (withDefaults), but an earlier release stored an
		// NProbe of 2^32 or a multiple of it in four bytes, as 0: a search
		// probing no cell finds nothing. Take the default, as a definition
		// with NProbe 0 does. A count past NList needs no bound here: the
		// search ranks the NList cells and probes at most all of them
		// (nearestCellsInto).
		ix.nprobe = defaultNProbe
	}
	ix.byteDist = simd.AcceleratedFloatByte()

	cb, err := rtx.Get(ix.vcb, coarseKey)
	if err != nil {
		return nil, err
	}
	// rtx.Get already returns an owned copy (safe to retain after pages release), so
	// the decoded float32 view can alias cb directly — no extra clone.
	ix.coarse = bytesAsF32(cb, ix.nlist*ix.dim) // flat arena view, no per-row headers
	ix.metaRoot = ix.vmeta.RootPage()
	return ix, nil
}

// MetaRoot is the :meta namespace root page. A rebuild can put it back on the
// same page; Build tells the builds apart.
func (ix *StoreIndex) MetaRoot() uint32 { return ix.metaRoot }

// Build returns the identity of the build this object serves (meta.build).
func (ix *StoreIndex) Build() uint64 { return ix.build }

// Roots returns the root page of every namespace of the index, by the
// namespace's suffix: what a view must have for this object to serve it.
func (ix *StoreIndex) Roots() map[string]uint32 {
	return map[string]uint32{
		":meta": ix.vmeta.RootPage(), ":cb": ix.vcb.RootPage(), ":cell": ix.vcell.RootPage(),
		":vec": ix.vvec.RootPage(), ":lbl": ix.vlbl.RootPage(), ":doc": ix.vdoc.RootPage(),
	}
}

// StoreStats reports per-namespace sizes and counts for the index.
type StoreStats struct {
	Dim, NList, NProbe, Assign    int
	Count                         int64
	Cell, Vec, CB, Lbl, Doc, Meta btree.NamespaceSize // Vec: the empty namespace kept for earlier releases
}

// Stats reads the namespace sizes and meta counters at rtx's snapshot.
func (ix *StoreIndex) Stats(rtx *btree.ReadTx) (StoreStats, error) {
	var s StoreStats
	mt, err := ix.readMeta(rtx)
	if err != nil {
		return s, err
	}
	s.Dim, s.NList, s.NProbe, s.Assign = mt.dim, mt.nlist, mt.nprobe, mt.assign
	s.Count = mt.count
	for _, p := range []struct {
		ns  *btree.Namespace
		dst *btree.NamespaceSize
	}{
		{ix.vcell, &s.Cell}, {ix.vvec, &s.Vec}, {ix.vcb, &s.CB},
		{ix.vlbl, &s.Lbl}, {ix.vdoc, &s.Doc}, {ix.vmeta, &s.Meta},
	} {
		sz, err := rtx.NamespaceSize(p.ns)
		if err != nil {
			return s, err
		}
		*p.dst = sz
	}
	return s, nil
}

// NProbe returns the index's default cells-per-search.
func (ix *StoreIndex) NProbe() int { return ix.nprobe }

// DriftScore returns how far the index has drifted from its build-time centroids,
// as max(reconRatio−1, churnRatio):
//   - reconRatio = mean residual norm of inserts-since-build ÷ the build baseline
//     (how much worse new data fits the frozen centroids), and
//   - churnRatio = writes-since-build ÷ built size (a delete-heavy backstop).
//
// Both are ~0 on a fresh build and grow with drift. A caller rebuilds when the
// score crosses a threshold (the IVF analog of HNSW's tombstone CompactRatio). It
// is O(1): just a meta read.
func (ix *StoreIndex) DriftScore(rtx *btree.ReadTx) (float64, error) {
	mt, err := ix.readMeta(rtx)
	if err != nil {
		return 0, err
	}
	if mt.buildCount <= 0 {
		return 0, nil
	}
	// The reconstruction-error signal only counts once a meaningful fraction (~10%)
	// of the built size has been inserted, so a handful of outliers can't trigger a
	// rebuild — it needs a sustained distribution shift. Below that, only the churn
	// backstop applies.
	var recon float64
	if mt.reconBase > 0 && mt.driftN*10 >= mt.buildCount && mt.driftN > 0 {
		recon = (mt.driftSum / float64(mt.driftN)) / mt.reconBase
	}
	churn := float64(mt.churn) / float64(mt.buildCount)
	score := churn
	if recon-1 > score {
		score = recon - 1
	}
	return score, nil
}

// Count is the number of live vectors. Like DriftScore it is just a meta read.
func (ix *StoreIndex) Count(rtx *btree.ReadTx) (int, error) {
	mt, err := ix.readMeta(rtx)
	if err != nil {
		return 0, err
	}
	return int(mt.count), nil
}

// Rebuild re-trains the centroids from the live vectors and rewrites the whole
// index, clearing accumulated drift (the IVF analog of compaction). It recreates
// the namespaces under a new build identity (the caller MarkSchemaChanged so
// peers reconcile). nlist is re-derived from the current live count, so the
// partition also rescales. Returns a fresh StoreIndex bound to the rebuilt
// namespaces.
func Rebuild(wtx *btree.WriteTx, prefix string) (*StoreIndex, error) {
	rtx := &wtx.ReadTx
	old, err := OpenTx(rtx, prefix)
	if err != nil {
		return nil, err
	}

	// Collect the live (docID, vector) set into RAM before dropping the
	// namespaces: the int8 records in :cell, replicated by closure → dedup by
	// label (the :cell key's label is its last 4 bytes).
	var ids [][]byte
	var vecs [][]float32
	cur := rtx.NewCursor(old.vcell)
	defer cur.Close()
	if err := cur.First(); err != nil && !errors.Is(err, btree.ErrKeyNotFound) {
		return nil, err
	}
	seen := make(map[uint32]struct{})
	for cur.Valid() {
		key, err := cur.Key()
		if err != nil {
			return nil, err
		}
		label := cellKeyLabel(key)
		if _, dup := seen[label]; dup {
			if err := cur.Next(); err != nil {
				return nil, err
			}
			continue
		}
		seen[label] = struct{}{}
		vb, err := cur.Value()
		if err != nil {
			return nil, err
		}
		docID, err := rtx.Get(old.vlbl, key[4:8])
		if err != nil {
			if errors.Is(err, btree.ErrKeyNotFound) {
				if err := cur.Next(); err != nil {
					return nil, err
				}
				continue
			}
			return nil, err
		}
		ids = append(ids, docID) // rtx.Get returns an owned copy
		v := make([]float32, old.dim)
		decodeVecInt8(vb, old.dim, !old.normalize, v)
		vecs = append(vecs, v)
		if err := cur.Next(); err != nil {
			return nil, err
		}
	}
	cur.Close()

	if len(vecs) == 0 {
		// Every document was deleted since the last build: there is nothing to
		// retrain on (kmeans on an empty set is not defined), and an IVF store
		// cannot exist without centroids (index creation requires documents).
		// Keep the trained centroids, clear the per-vector namespaces, and reset
		// the drift counters. Inserts keep placing into the last trained
		// centroids; the first insert's churn ratio (buildCount=1) then makes the
		// next drift check retrain on real data.
		names := storeNsNames(prefix)
		for _, name := range names[2:] { // :cell, :vec, :lbl, :doc — keep :meta and :cb
			if err := wtx.DeleteNamespace(name); err != nil && !errors.Is(err, btree.ErrNamespaceNotFound) {
				return nil, err
			}
			if _, err := ensureNS(wtx, name); err != nil {
				return nil, err
			}
		}
		b, err := rtx.Get(old.vmeta, metaKey)
		if err != nil {
			return nil, err
		}
		mt, err := decodeMeta(b)
		if err != nil {
			return nil, err
		}
		mt.count, mt.nextLabel = 0, 0
		// The count of cells a search probes, as the index opened with it:
		// a 0 an earlier release stored is written back as the default, as
		// the build below writes it for an index with vectors.
		mt.nprobe = old.nprobe
		mt.churn, mt.driftSum, mt.driftN = 0, 0, 0
		mt.buildCount = 1 // churn-ratio denominator; a build never has n=0 otherwise
		mt.build = newBuild()
		if err := wtx.Put(old.vmeta, metaKey, encodeMeta(mt)); err != nil {
			return nil, err
		}
		return OpenTx(rtx, prefix)
	}

	if err := DropNamespaces(wtx, prefix); err != nil {
		return nil, err
	}
	p := StoreParams{
		Dim: old.dim, NList: ivfRebuildNList(old.nlist, len(vecs)),
		Assign: old.assign, NProbe: old.nprobe, Normalize: old.normalize,
		KMeansPP: true, Seed: 1,
	}
	return BulkBuild(wtx, prefix, p, ids, vecs)
}

// ivfRebuildNList keeps the configured nlist but clamps it to the live count (a
// shrunken index can't have more cells than points).
func ivfRebuildNList(configured, n int) int {
	if n > 0 && configured > n {
		return n
	}
	if configured < 1 {
		return 1
	}
	return configured
}

// SearchCandidates returns up to ef nearest candidates, closest-first. It scans
// the nprobe nearest cells that hold vectors, plus up to maxTieProbes more
// exactly tied with the farthest of them (see tiedCells) — each a contiguous
// :cell range — scoring every member by exact distance on its int8 record, keeps
// the ef best, and resolves their docIDs. The cell scans are sequential — the
// btree-fit read pattern.
//
// A cell whose vectors were all deleted or moved does not count towards nprobe:
// the centroids stay where the last build put them, so after deletes around the
// query its nearest cells can all be empty.
func (ix *StoreIndex) SearchCandidates(rtx *btree.ReadTx, q []float32, ef int) ([]Candidate, error) {
	cands, _, err := ix.SearchWide(rtx, q, ef, 0)
	return cands, err
}

// SearchWide is SearchCandidates that also goes on to further cells, nearest
// first, while it has read fewer than atLeast vectors. more reports whether a
// wider search can return candidates this one did not: false once it read every
// cell and returned every vector in them.
func (ix *StoreIndex) SearchWide(rtx *btree.ReadTx, q []float32, ef, atLeast int) (_ []Candidate, more bool, err error) {
	if len(q) != ix.dim {
		return nil, false, fmt.Errorf("vivf: dim mismatch: got %d want %d", len(q), ix.dim)
	}
	if ef < 1 {
		ef = 1
	}
	pool := &ix.searchers
	if atLeast >= wideScratch {
		pool = &ix.wide
	}
	s := getSearcher(pool)
	defer pool.Put(s)

	qn := q
	if ix.normalize {
		s.normBuf = normalizeInto(s.normBuf, q)
		qn = s.normBuf
	}
	// Per-query terms for the int8 byte-kernel distance (read-only path): Σqn for
	// the offset-binary correction, and ‖qn‖² for L2's squared-distance expansion.
	s.byteDist = ix.byteDist
	if s.byteDist {
		var sum float32
		for _, x := range qn {
			sum += x
		}
		s.qsum = sum
		if !ix.normalize {
			s.qnorm2 = simd.Dot(qn, qn)
		}
	}

	// Scan cells into s.dedup (label -> best distance).
	s.dedup.reset()
	cur := rtx.NewCursor(ix.vcell)
	defer cur.Close()
	if more, err = ix.scanCells(s, cur, qn, atLeast); err != nil {
		return nil, false, err
	}

	// Keep the ef best by distance. Use quickselect to partition out the ef smallest
	// in O(n) — full-sorting the whole (often thousands-strong) candidate set just to
	// take the top ef was ~23% of search — then sort only those ef.
	s.cands = s.dedup.collect(s.cands)
	if len(s.cands) > ef {
		selectSmallest(s.cands, ef)
		s.cands = s.cands[:ef]
		more = true
	}
	// Resolve docIDs reading :lbl in LABEL order rather than distance order: the
	// records are keyed by label, so a label-sorted pass walks the btree in
	// ascending key order — leaf-local and prefetch-friendly, sharing upper-tree
	// pages — instead of N random reads that thrash the cache. The result is
	// re-sorted by distance just below.
	slices.SortFunc(s.cands, func(a, b cand) int {
		switch {
		case a.label < b.label:
			return -1
		case a.label > b.label:
			return 1
		default:
			return 0
		}
	})
	out := make([]Candidate, 0, len(s.cands))
	s.docOff = s.docOff[:0]
	backing := make([]byte, 0, len(s.cands)*12)
	var lk [4]byte
	for _, c := range s.cands {
		binary.BigEndian.PutUint32(lk[:], c.label)
		docID, err := rtx.AppendValue(ix.vlbl, lk[:], s.dbuf[:0])
		if err != nil {
			if errors.Is(err, btree.ErrKeyNotFound) {
				continue // defensive: the snapshot has the label's record whenever it has the cell entry
			}
			return nil, false, err
		}
		s.dbuf = docID
		start := len(backing)
		backing = append(backing, docID...)
		s.docOff = append(s.docOff, [2]int{start, len(backing)})
		out = append(out, Candidate{Distance: c.dist})
	}
	// backing is final now — slice docIDs out of it, then sort (distance, docId)
	// ascending. Sorting the ~ef survivors here (and marking the spec
	// TotallyOrdered) is measurably cheaper than returning them unordered and
	// letting the pipeline's SortIter collect+heap+fetch: the planner skips the
	// SortIter for the default distance order and streams straight to LimitIter
	// (~19% faster end to end). An explicit multi-key Sort still goes through
	// SortIter regardless. The docId tie-break makes the output a TOTAL order, so
	// every verb pages the same sequence through identical ties.
	for i := range out {
		out[i].DocID = backing[s.docOff[i][0]:s.docOff[i][1]]
	}
	slices.SortFunc(out, func(a, b Candidate) int {
		if c := vecf.CompareDistance(a.Distance, b.Distance); c != 0 {
			return c
		}
		return bytes.Compare(a.DocID, b.DocID)
	})
	return out, more, nil
}

// candLess orders candidates by (dist, label). The label tie-break is what makes
// the ef-cut deterministic: s.cands arrives from dedup.collect in SLOT order — a
// function of the pooled searcher's table size, i.e. of its history — so a
// distance-only cut selects an arbitrary subset of an exact-tie group straddling
// the boundary, and two verbs of the same query can rank different candidate
// sets. With the tie-break, cs[:ef] is the unique (dist,label)-smallest ef.
func candLess(a, b cand) bool {
	return a.dist < b.dist || (a.dist == b.dist && a.label < b.label)
}

// selectSmallest partitions cs in place so the k smallest by (dist, label)
// occupy cs[:k] (in arbitrary order). Quickselect (Hoare partition,
// median-of-three pivot), O(n) average — used instead of a full sort when only
// the ef best are needed.
func selectSmallest(cs []cand, k int) {
	lo, hi := 0, len(cs)-1
	for lo < hi {
		p := partitionDist(cs, lo, hi)
		switch {
		case p == k:
			return
		case p < k:
			lo = p + 1
		default:
			hi = p - 1
		}
	}
}

// partitionDist partitions cs[lo:hi+1] around a median-of-three pivot by
// (dist, label), returning the final pivot index.
func partitionDist(cs []cand, lo, hi int) int {
	mid := lo + (hi-lo)/2
	// median-of-three (lo, mid, hi) → move median to hi-1 as pivot
	if candLess(cs[mid], cs[lo]) {
		cs[lo], cs[mid] = cs[mid], cs[lo]
	}
	if candLess(cs[hi], cs[lo]) {
		cs[lo], cs[hi] = cs[hi], cs[lo]
	}
	if candLess(cs[hi], cs[mid]) {
		cs[mid], cs[hi] = cs[hi], cs[mid]
	}
	pivot := cs[mid]
	cs[mid], cs[hi-1] = cs[hi-1], cs[mid]
	i := lo
	for j := lo; j < hi-1; j++ {
		if candLess(cs[j], pivot) {
			cs[i], cs[j] = cs[j], cs[i]
			i++
		}
	}
	cs[i], cs[hi-1] = cs[hi-1], cs[i]
	return i
}

// ensureF32 returns a length-n float32 slice reusing buf's capacity when possible.
func ensureF32(buf []float32, n int) []float32 {
	if cap(buf) < n {
		return make([]float32, n)
	}
	return buf[:n]
}

// exactDist is the candidate distance: cosine (1−dot on unit vectors) for a
// normalized index, L2 otherwise — matching the metric the DB exposes as _distance.
func (ix *StoreIndex) exactDist(qn, x []float32) float32 {
	if ix.normalize {
		return 1 - simd.Dot(qn, x)
	}
	return simd.Distance(qn, x)
}

// distBytes is exactDist computed straight from an int8 record's offset-binary
// bytes via the SIMD float×byte kernel — no dequant. comps are the dim component
// bytes, sqnorm = ‖x‖² (L2 only), and qsum=Σqn / qnorm2=‖qn‖² are the per-query
// terms. Returns the SAME distance as exactDist(qn, decode(record)).
//
//	d = dot(qn, x) = scale·(DotFloatByte(qn, comps) − 128·Σqn)
//	cosine: 1 − d         (stored x is unit length)
//	L2:     sqrt(max(0, ‖qn‖² + ‖x‖² − 2·d))
func (ix *StoreIndex) distBytes(qn []float32, scale, sqnorm float32, comps []byte, qsum, qnorm2 float32) float32 {
	d := scale * (simd.DotFloatByte(qn, comps) - int8Bias*qsum)
	if ix.normalize {
		return 1 - d
	}
	v := qnorm2 + sqnorm - 2*d
	if v < 0 {
		v = 0 // float roundoff when qn ≈ x; ‖q−x‖² is never truly negative
	}
	return float32(math.Sqrt(float64(v)))
}

// scanCells ranks the cells and scores the members of the nearest ones into
// s.dedup: nprobe cells that hold vectors, further ones while fewer than atLeast
// vectors are read, and the cells tied with the last (tiedCells). more reports
// whether cells were left unread.
func (ix *StoreIndex) scanCells(s *searcher, cur *btree.Cursor, qn []float32, atLeast int) (more bool, err error) {
	ix.nearestCellsInto(qn, 0, &s.cd, nil)
	s.vbufF32 = ensureF32(s.vbufF32, ix.dim)
	read, held := 0, 0 // cells read, and those of them that hold vectors
	for read < len(s.cd) && (held < ix.nprobe || s.dedup.n < atLeast) {
		found, err := ix.scanCell(s, cur, qn, s.cd[read].idx)
		if err != nil {
			return false, err
		}
		if found {
			held++
		}
		read++
	}
	tied := tiedCells(s.cd, read)
	for _, c := range tied {
		if _, err := ix.scanCell(s, cur, qn, c.idx); err != nil {
			return false, err
		}
	}
	return read+len(tied) < len(s.cd), nil
}

// scanCell scores every member of cell c by exact distance on its int8 record:
// straight from the bytes with the byte kernel, else dequantized. found reports
// whether the cell holds any.
func (ix *StoreIndex) scanCell(s *searcher, cur *btree.Cursor, qn []float32, c int) (found bool, err error) {
	seek := s.seek[:] // the cell's first possible key: label 0
	binary.BigEndian.PutUint32(seek, uint32(c))
	if err := cur.Seek(seek); err != nil {
		if errors.Is(err, btree.ErrKeyNotFound) {
			return false, nil
		}
		return false, err
	}
	for cur.Valid() {
		key, err := cur.Key()
		if err != nil {
			return false, err
		}
		if !bytes.Equal(key[:4], seek[:4]) {
			break
		}
		found = true
		val, err := cur.Value()
		if err != nil {
			return false, err
		}
		var d float32
		if s.byteDist {
			scale, sqnorm, comps, ok := int8Split(val, ix.dim, !ix.normalize)
			if !ok {
				return false, fmt.Errorf("vivf: bad int8 cell record len %d", len(val))
			}
			d = ix.distBytes(qn, scale, sqnorm, comps, s.qsum, s.qnorm2)
		} else {
			d = ix.exactDist(qn, decodeVecInt8(val, ix.dim, !ix.normalize, s.vbufF32))
		}
		s.dedup.putMin(cellKeyLabel(key), d)
		if err := cur.Next(); err != nil {
			return false, err
		}
	}
	return found, nil
}

// Insert adds (or replaces) docID's vector: assign to its Assign nearest cells and
// write its int8 record under each. A replace first removes the old entries.
func (ix *StoreIndex) Insert(wtx *btree.WriteTx, docID []byte, vec []float32) error {
	if len(vec) != ix.dim {
		return fmt.Errorf("vivf: dim mismatch: got %d want %d", len(vec), ix.dim)
	}
	rtx := &wtx.ReadTx
	mt, err := ix.readMeta(rtx)
	if err != nil {
		return err
	}
	if _, derr := ix.removeDoc(wtx, docID, mt); derr != nil {
		return derr
	}
	x := vec
	if ix.normalize {
		x = normalize(vec)
	}
	label := mt.nextLabel
	mt.nextLabel++
	mt.count++
	if err := ix.writeLabel(wtx, label, docID); err != nil {
		return err
	}
	cells := ix.nearestCells(x, ix.assign)
	if err := ix.putDocCells(wtx, docID, label, cells); err != nil {
		return err
	}
	// Track how well the frozen centroids fit this new vector (drift signal).
	r := make([]float32, ix.dim)
	simd.Sub_Into(r, x, ix.coarseRow(cells[0]))
	mt.driftSum += float64(sqNorm(r))
	mt.driftN++
	var keyBuf []byte
	rec := encodeVecInt8(nil, x, !ix.normalize)
	for _, c := range cells {
		keyBuf = cellKey(keyBuf, uint32(c), label)
		if err := wtx.Put(ix.vcell, keyBuf, rec); err != nil {
			return err
		}
	}
	mt.churn++
	return wtx.Put(ix.vmeta, metaKey, encodeMeta(mt))
}

// Delete removes docID from the index, returning whether it was present.
func (ix *StoreIndex) Delete(wtx *btree.WriteTx, docID []byte) (bool, error) {
	rtx := &wtx.ReadTx
	mt, err := ix.readMeta(rtx)
	if err != nil {
		return false, err
	}
	removed, err := ix.removeDoc(wtx, docID, mt)
	if err != nil || !removed {
		return removed, err
	}
	mt.churn++ // a delete also shifts the live distribution away from the centroids
	return true, wtx.Put(ix.vmeta, metaKey, encodeMeta(mt))
}

// removeDoc deletes docID's :cell/:lbl/:doc records (if present) and updates
// mt.count. It does NOT persist mt (the caller does).
func (ix *StoreIndex) removeDoc(wtx *btree.WriteTx, docID []byte, mt *meta) (bool, error) {
	rtx := &wtx.ReadTx
	dc, err := rtx.Get(ix.vdoc, docID)
	if err != nil {
		if errors.Is(err, btree.ErrKeyNotFound) {
			return false, nil
		}
		return false, err
	}
	label, cells := decodeDocCells(dc)
	var keyBuf []byte
	for _, c := range cells {
		keyBuf = cellKey(keyBuf, c, label)
		if derr := wtx.Delete(ix.vcell, keyBuf); derr != nil && !errors.Is(derr, btree.ErrKeyNotFound) {
			return false, derr
		}
	}
	var lk [4]byte
	binary.BigEndian.PutUint32(lk[:], label)
	if derr := wtx.Delete(ix.vlbl, lk[:]); derr != nil && !errors.Is(derr, btree.ErrKeyNotFound) {
		return false, derr
	}
	if derr := wtx.Delete(ix.vdoc, docID); derr != nil && !errors.Is(derr, btree.ErrKeyNotFound) {
		return false, derr
	}
	mt.count--
	return true, nil
}

func ensureNS(wtx *btree.WriteTx, name string) (*btree.Namespace, error) {
	ns, err := wtx.GetNamespace(name)
	if err == nil {
		return ns, nil
	}
	if !errors.Is(err, btree.ErrNamespaceNotFound) {
		return nil, err
	}
	return wtx.CreateNamespace(name)
}

func (ix *StoreIndex) readMeta(rtx *btree.ReadTx) (*meta, error) {
	b, err := rtx.Get(ix.vmeta, metaKey)
	if err != nil {
		return nil, err
	}
	return decodeMeta(b)
}
