package qplanner

import (
	"bytes"
	"fmt"
	"math"
	"slices"
	"strconv"

	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-store/v2/internal/btree"
	"github.com/anyproto/any-store/v2/internal/vecf"
	"github.com/anyproto/any-store/v2/query"
	"github.com/anyproto/any-store/v2/syncpool"
)

// DistanceField is the virtual field name under which a vector query exposes the
// per-document distance. It is injected into the in-flight parsed document so
// the filter and SortIter can read it like any field, and is surfaced
// on the public iterator via Distance().
const DistanceField = "_distance"

// VectorCandidate is one ANN result handed to the planner by the search closure.
type VectorCandidate struct {
	DocId    []byte
	Distance float32
}

// VectorSearchFunc runs the ANN search on the given read tx and returns up to ef
// candidates. Supplied by the anystore layer so qplanner stays free of any
// vindex dependency. wide is set on the searches that widen a first one (see
// VectorIter): the backend then reads enough of the index to hold ef candidates.
// more reports whether a wider search can find candidates this one did not.
// VectorIter does not widen past a candidate the filter rejects for its distance
// and with it every farther one. A backend whose first search reads too little of
// the index to have the nearer ones reads more under a filter on _distance.
type VectorSearchFunc func(tx *btree.ReadTx, query []float32, ef int, wide bool) (cands []VectorCandidate, more bool, err error)

// VectorQuerySpec directs BuildPlan to build a vector-search ($knn) plan. When
// present the ANN search is the source, or, where that is cheaper, the exact
// distances of the documents an index or a list of ids gives (buildKnnPlan).
type VectorQuerySpec struct {
	Query []float32
	// K is the $knn clause's mandatory neighbour count: the k-cut
	// (LimitIter{Limit:K}) sits after the residual filter and before any user
	// sort, bounding the denoted set to at most K documents on every verb.
	K int
	// Ef is the candidates the first search returns at most. MaxEf bounds the
	// ones judged when the search widens, as those hold fewer than K documents
	// that pass the residual filter; at 0 it never widens.
	Ef, MaxEf int
	// IndexName is the resolved vector index, reported by Explain.
	IndexName string
	Search    VectorSearchFunc
	// NeedDistances gates ONLY the Plan.Distances sidecar (Iterator.Distance()
	// on the read verb). injectDistance is unconditional: the residual filter
	// reads _distance from Plan.DocParsed on every verb, so gating the
	// injection would turn a {"_distance":{"$lt":x}} residual into match-all
	// (Comp.Ok(nil) is true for $lt against null) on Count/Update/Delete.
	NeedDistances bool
	// TotallyOrdered is true when Search returns candidates in (distance, docId)
	// ascending order — a TOTAL order, ties included. All three backends (HNSW,
	// IVF, brute-force) enforce it at the source; the planner then skips the
	// SortIter for the default distance order and streams straight through. It
	// must be total, not merely closest-first: the k-cut and pagination windows
	// slice this sequence, so an under-specified tie order would make different
	// verbs page different documents.
	TotallyOrdered bool

	// ---- probe (pre-filter exact) form, filled by the anystore layer ----

	// SearchCostPerCand estimates the ANN search's own cost per ef candidate
	// (graph/list traversal + rerank, amortized); BruteDriver marks the
	// brute-force backend, whose driver cost is a full collection scan.
	BruteDriver       bool
	SearchCostPerCand float64
	// Count reads how many vectors a search can pass, in one point read: the HNSW
	// graph still leads over the deleted ones. It is nil for the brute-force
	// backend, which keeps no count.
	Count func(tx *btree.ReadTx) (int, error)
	// DistFromDoc computes the query↔document distance from a parsed document
	// (the same vector source and kernel as the brute-force backend). nil
	// means the probe form is unavailable and only the ANN driver is legal.
	DistFromDoc func(doc *anyenc.Value) (float32, bool)
}

// knnWiden is the factor by which each search that widens the one before is
// deeper, up to MaxEf.
const knnWiden = 4

// VectorIter is the source iterator for a vector query: it runs the ANN search,
// fetches+parses each candidate's document, injects the _distance virtual field,
// and yields the ones that pass the residual filter, nearest first. The distance
// goes to Plan.Distances too (so a post-sort re-fetch and the public Distance()
// still work).
//
// A search that leaves fewer than K documents is widened: run again knnWiden
// times as deep, until K documents pass, the index has no more candidates, or
// Spec.MaxEf candidates were judged. A wider search can find documents
// nearer than those of the search before, so the K documents are selected before
// the first is yielded (fill). Limit, Offset, the sort and the verb then only
// decide how far this one sequence is read, and which K documents it holds
// follows from the clause and the snapshot alone.
type VectorIter struct {
	Spec   *VectorQuerySpec
	Data   *CursorSource
	Buf    *syncpool.DocBuffer
	Filter query.Filter // the residual; nil passes every candidate
	// NeedDocs is set when the plan reads the yielded rows' documents
	// (Plan.DocParsed): the ones fill selected are read and filtered again as
	// they are yielded, which also skips one deleted or changed since. The verbs
	// that read none drain the plan before they change anything.
	NeedDocs bool
	Plan     *Plan

	arena      anyenc.Arena
	candidates []VectorCandidate   // the last search's that none before returned
	idx        int                 // the first candidate not read yet
	seen       map[string]struct{} // the ids all searches returned, once one widens
	judged     int                 // the ones fill ran the filter on
	kept       []VectorCandidate   // the documents fill selected, yielded first
	keptIdx    int
	spare      []VectorCandidate // found by a search before, not selected
	yielded    int
	loaded     int
	inited     bool

	// The filter's condition on _distance (pastBounds): its bounds, or that it
	// holds for no distance.
	distBounds query.Bounds
	noDist     bool
	distKey    []byte
}

func (it *VectorIter) Next() (key []byte, docId []byte, multiKey bool, err error) {
	if !it.inited {
		it.inited = true
		err = it.init()
		it.seen = nil
		if err != nil {
			return nil, nil, false, err
		}
	}
	if it.yielded == it.Spec.K {
		return nil, nil, false, nil // the k-cut: judge no candidate past it
	}
	for it.keptIdx < len(it.kept) {
		c := it.kept[it.keptIdx]
		it.keptIdx++
		if it.NeedDocs {
			ok, err := it.passes(c)
			if err != nil {
				return nil, nil, false, err
			}
			if !ok {
				continue
			}
		} else if it.Plan != nil {
			it.Plan.DocParsed = nil // of the last candidate fill judged
		}
		return it.yield(c)
	}
	// Without fill the filter runs here, on each candidate as it is read. After
	// it, on the ones it left: they take the place of kept documents gone since.
	if len(it.spare) > 0 {
		it.candidates = slices.Concat(it.candidates[it.idx:], it.spare)
		slices.SortFunc(it.candidates, compareCands)
		it.idx, it.spare = 0, nil
	}
	for it.idx < len(it.candidates) {
		c := it.candidates[it.idx]
		it.idx++
		ok, err := it.passes(c)
		if err != nil {
			return nil, nil, false, err
		}
		if ok {
			return it.yield(c)
		}
	}
	return nil, nil, false, nil
}

func (it *VectorIter) yield(c VectorCandidate) (key []byte, docId []byte, multiKey bool, err error) {
	it.yielded++
	// The sidecar (public Distance()) is kept only when the verb asked for
	// it; injectDistance in load stays UNCONDITIONAL — see NeedDistances.
	if it.Spec.NeedDistances && it.Plan != nil {
		if it.Plan.Distances == nil {
			it.Plan.Distances = &FloatSidecar{}
		}
		it.Plan.Distances.Set(c.DocId, distanceValue(c.Distance))
	}
	return c.DocId, c.DocId, false, nil
}

// init runs the search and, while it holds fewer than K documents, widens it.
func (it *VectorIter) init() error {
	spec := it.Spec
	more, err := it.search(spec.Ef, false)
	if err != nil {
		return err
	}
	// IVF can hold fewer candidates than asked for: it reads a number of cells,
	// whatever is in them.
	depth := len(it.candidates)
	if !more || depth >= spec.MaxEf {
		return nil
	}
	if it.Filter == nil {
		if depth < spec.K {
			it.spare = it.candidates
			_, err = it.search(spec.Ef, true)
		}
		return err
	}
	it.distBounds, it.noDist = query.TightIndexBounds(it.Filter, DistanceField)
	for {
		past, err := it.fill()
		if err != nil {
			return err
		}
		if len(it.kept) == spec.K || past || !more || depth >= spec.MaxEf || it.judged == spec.MaxEf {
			return nil
		}
		depth = min(knnWiden*max(depth, spec.K), spec.MaxEf)
		if more, err = it.search(depth, true); err != nil {
			return err
		}
	}
}

// search runs the ANN search and leaves in candidates the ones no search before
// it returned, so that none is judged twice. A wider search returns those of the
// one before again, but can leave some out for nearer ones, which a still wider
// one then returns. Of a wider search's no more are left than MaxEf allows yet.
func (it *VectorIter) search(ef int, wide bool) (more bool, err error) {
	if it.Data.Ctx != nil {
		if err = it.Data.Ctx.Err(); err != nil {
			return false, err
		}
	}
	found, more, err := it.Spec.Search(it.Data.Tx, it.Spec.Query, ef, wide)
	if err != nil {
		return false, err
	}
	if wide {
		if it.seen == nil {
			it.seen = make(map[string]struct{}, len(it.candidates)+len(found))
			it.unseen(it.candidates)
		}
		found = it.unseen(found)
		found = found[:min(len(found), it.Spec.MaxEf-it.judged)]
	}
	it.candidates, it.idx = found, 0
	return more, nil
}

// unseen adds the candidates to seen and returns the ones that were not in it, in
// their order and memory.
func (it *VectorIter) unseen(cands []VectorCandidate) []VectorCandidate {
	fresh := cands[:0]
	for _, c := range cands {
		if _, ok := it.seen[string(c.DocId)]; !ok {
			it.seen[string(c.DocId)] = struct{}{}
			fresh = append(fresh, c)
		}
	}
	return fresh
}

// fill runs the filter on the last search's candidates, nearest first, and
// merges the documents that pass into kept, which holds those of the searches
// before, until there are K. past reports that the rest are rejected by their
// distance alone, as every farther candidate a wider search could add is.
func (it *VectorIter) fill() (past bool, err error) {
	prev := it.kept
	it.kept = make([]VectorCandidate, 0, min(it.Spec.K, len(prev)+len(it.candidates)))
	for len(it.kept) < it.Spec.K {
		if len(prev) > 0 && (it.idx == len(it.candidates) || compareCands(prev[0], it.candidates[it.idx]) < 0) {
			it.kept = append(it.kept, prev[0])
			prev = prev[1:]
			continue
		}
		if it.idx == len(it.candidates) {
			break
		}
		c := it.candidates[it.idx]
		it.idx++
		if it.pastBounds(c.Distance) {
			it.idx, past = len(it.candidates), true
			continue
		}
		it.judged++
		ok, err := it.passes(c)
		if err != nil {
			return false, err
		}
		if ok {
			it.kept = append(it.kept, c)
		}
	}
	it.spare = prev
	return past, nil
}

// compareCands orders candidates as the backends do: by (distance, docId).
func compareCands(a, b VectorCandidate) int {
	if c := vecf.CompareDistance(a.Distance, b.Distance); c != 0 {
		return c
	}
	return bytes.Compare(a.DocId, b.DocId)
}

// pastBounds reports whether the filter's own condition on _distance rejects
// dist and every larger distance. Without it a threshold that holds for fewer
// than K documents would widen every search to MaxEf, for candidates that are
// all farther.
func (it *VectorIter) pastBounds(dist float32) bool {
	if len(it.distBounds) == 0 || dist != dist {
		return it.noDist
	}
	it.distKey = anyenc.AppendAnyValue(it.distKey[:0], float64(dist))
	for _, b := range slices.Backward(it.distBounds) { // the last ends farthest
		c := bytes.Compare(it.distKey, b.End)
		if len(b.End) == 0 || c < 0 || (c == 0 && b.EndInclude) {
			return false
		}
	}
	return true
}

// passes reads the candidate's document and reports whether it is there and
// passes the residual filter.
func (it *VectorIter) passes(c VectorCandidate) (ok bool, err error) {
	doc, err := it.load(c)
	if err != nil || doc == nil {
		return false, err
	}
	return it.Filter == nil || it.Filter.Ok(doc, it.Buf), nil
}

// load reads the candidate's document, decorated with its distance, into
// Plan.DocParsed. It is nil when the document is gone since the search ran.
func (it *VectorIter) load(c VectorCandidate) (doc *anyenc.Value, err error) {
	if it.Plan != nil {
		it.Plan.DocParsed = nil
	}
	it.loaded++
	if err = it.Data.pollLookup(it.loaded); err != nil {
		return nil, err
	}
	it.Buf.DocBuf, err = it.Data.AppendValue(c.DocId, it.Buf.DocBuf[:0])
	if err != nil {
		if err == btree.ErrKeyNotFound {
			return nil, nil
		}
		return nil, err
	}
	if doc, err = it.Buf.Parser.ParseOwned(it.Buf.DocBuf); err != nil {
		return nil, err
	}
	injectDistance(&it.arena, doc, c.Distance)
	if it.Plan != nil {
		it.Plan.DocParsed = doc
	}
	return doc, nil
}

// injectDistance sets the _distance virtual field on the in-flight document. The
// arena is reset each call: the previous candidate's doc has already been
// consumed downstream (SortIter copies the sort key into its own arena, and
// the filter has run) by the time the next candidate is read.
func injectDistance(arena *anyenc.Arena, doc *anyenc.Value, dist float32) {
	arena.Reset()
	doc.Set(DistanceField, arena.NewNumberFloat64(distanceValue(dist)))
}

// distanceValue is dist as _distance holds it. A NaN loses its sign, because one
// with a sign is encoded before every number. It is made as a float32, so that the
// public Distance() returns the same bits.
func distanceValue(dist float32) float64 {
	if dist != dist {
		dist = float32(math.NaN())
	}
	return float64(dist)
}

func (it *VectorIter) Close() {}

func (it *VectorIter) String() string {
	ef := strconv.Itoa(it.Spec.Ef)
	if it.Filter != nil && it.Spec.MaxEf > it.Spec.Ef {
		ef += ".." + strconv.Itoa(it.Spec.MaxEf)
	}
	s := fmt.Sprintf("KnnSearch(k=%d,ef=%s)", it.Spec.K, ef)
	if it.Filter != nil {
		s += " -> Filter"
	}
	return s
}
