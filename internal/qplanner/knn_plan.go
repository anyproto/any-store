package qplanner

import (
	"bytes"
	"fmt"
	"math"
	"slices"

	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-store/v2/internal/btree"
	"github.com/anyproto/any-store/v2/internal/vecf"
	"github.com/anyproto/any-store/v2/query"
	"github.com/anyproto/any-store/v2/syncpool"
)

// knn_plan.go is the cost-based plan selection for $knn queries.
//
// The clause's semantics are "the K nearest documents among those passing the
// residual filter". Two enforcement forms exist:
//
//   - DRIVER (approximate): the ANN index returns ef candidates in distance
//     order, the residual filters them, and the k-cut keeps the first K
//     survivors. A more selective residual needs more candidates for K
//     survivors: the search widens for them (VectorIter), up to a bound past
//     which it returns fewer.
//   - PROBE (exact): a bounded access path (fixed pk bounds, a bounded
//     secondary index) enumerates the filter candidates, each one's stored
//     vector is scored directly (same kernel and vector source as the
//     brute-force backend), and the true K nearest survivors are kept.
//
// The probe form is exact — under a selective filter it is both faster AND
// more correct than post-filtering an ANN result, so the cost model prefers
// it whenever the candidate count is small. The k-cut, user sort, and
// pagination stack identically on both forms ("k selects, Sort orders, Limit
// paginates").

type knnCandidate struct {
	name string
	cost float64
	est  float64
	idx  *CBOIndex // nil for driver and pk-ids plans
	kind knnPlanKind
}

type knnPlanKind int

const (
	knnPlanDriver knnPlanKind = iota
	knnPlanProbeIds
	knnPlanProbeSeek
)

// KnnBruteScanPerId is how many documents for each id listed settle, at the costs
// below, that reading the ids is cheaper than the brute-force scan.
const KnnBruteScanPerId = 4

// buildKnnPlan enumerates the legal $knn plans, costs them, and builds the
// cheapest. Without a probe form (no DistFromDoc) or without any bounded
// access path it degenerates to the ANN driver plan.
func buildKnnPlan(params *PlanParams) *Plan {
	spec := params.Vector
	totalDocs := float64(params.TotalDocs)
	if totalDocs < 1 {
		totalDocs = 1
	}
	needFilter := params.Filter != nil && !isAllFilter(params.Filter)

	pResidual := calculateSelectivity(params.Filter, params.Indexes, totalDocs, params.FieldBounds)
	idFixed := len(params.IDBounds) > 0 && AllBoundsFixed(params.IDBounds)

	// Per-candidate exact scoring: vector extraction is zero-copy from the
	// already-parsed doc, so the kernel cost scales with the dimension.
	scoreCost := CostVecScoreBase + float64(len(spec.Query))*CostVecScoreDim

	var cands []knnCandidate

	// ---- ANN driver (always legal) -------------------------------------
	{
		ef := float64(spec.Ef)
		if ef < 1 {
			ef = 1
		}
		k := float64(spec.K)
		// The k-cut stops consumption after K residual survivors.
		pass := 1.0
		if needFilter {
			pass = pResidual
		}
		need := k / max(pass, 0.0001)
		var searchCost, consumed, est float64
		if spec.BruteDriver {
			// Brute-force scans and scores the whole collection; with a
			// residual it returns every doc ranked (topK=0) and the k-cut
			// consumes candidates until K survivors, without one exactly K.
			searchCost = totalDocs * (CostSeqRead + CostKnnBruteDoc + scoreCost)
			consumed = need
			if needFilter {
				consumed = min(need, totalDocs)
			}
			est = min(consumed, k)
		} else {
			perCand := spec.SearchCostPerCand
			if perCand <= 0 {
				perCand = CostKnnSearchPerCand
			}
			if params.TotalDocs > 0 {
				if idFixed {
					pass = min(pass, float64(len(params.IDBounds))/totalDocs)
					need = k / max(pass, 0.0001)
				}
				need = min(need, totalDocs)
			}
			// A search that comes up short of K widens (VectorIter), so it costs
			// every depth it runs at. It is priced to the depth K survivors take
			// even where MaxEf stops it before: leaving documents out does not
			// make it the cheaper plan. Its estimate is what MaxEf lets through.
			// The estimate is rounded down: its division can leave a hair above a
			// depth that suffices.
			searched := ef
			for depth := ef; depth < math.Floor(need); {
				depth = min(depth*knnWiden, max(need, totalDocs))
				searched += depth
			}
			searchCost = searched * perCand
			consumed = need
			maxEf := max(ef, float64(spec.MaxEf))
			if params.TotalDocs > 0 {
				maxEf = min(maxEf, totalDocs)
			}
			est = min(k, maxEf*pass)
		}
		cands = append(cands, knnCandidate{
			name: "KnnSearch", cost: searchCost + consumed*(CostDocFetch+CostFilter),
			est: est, kind: knnPlanDriver,
		})
	}

	if spec.DistFromDoc != nil {
		finish := func(e float64) float64 {
			kept := min(e, float64(spec.K))
			return e*(CostDocFetch+CostFilter+scoreCost) + sortCost(kept)
		}
		if idFixed {
			e := float64(len(params.IDBounds))
			cands = append(cands, knnCandidate{
				name: "KnnProbeIds", cost: finish(e), est: min(e, float64(spec.K)),
				kind: knnPlanProbeIds,
			})
		}
		var fieldSelBuf [8]fieldSelEntry
		fieldSel := collectFieldSelectivity(params, totalDocs, fieldSelBuf[:0])
		for i := range params.Indexes {
			idx := &params.Indexes[i]
			if len(idx.Bounds) == 0 {
				continue
			}
			if !sparseIndexComplete(idx, params.Filter) {
				continue
			}
			e := estimateIndexDocsWithFieldSel(idx, totalDocs, fieldSel)
			if e < 1 {
				e = 1
			}
			nSeeks := float64(len(idx.Bounds))
			if nSeeks < 1 {
				nSeeks = 1
			}
			cands = append(cands, knnCandidate{
				name: idx.candidateName("KnnProbeSeek"), idx: idx,
				cost: nSeeks*CostIndexSeek + e*CostSeqRead + finish(e),
				est:  min(e, float64(spec.K)), kind: knnPlanProbeSeek,
			})
		}
	}

	// Hint boosts: the vector index name boosts the driver, the pk field the
	// pk probe, a secondary index name its probe.
	if len(params.IndexHints) > 0 {
		pk := params.PrimaryKey
		if pk == "" {
			pk = "id"
		}
		for ci := range cands {
			c := &cands[ci]
			hintName := spec.IndexName
			switch {
			case c.idx != nil:
				hintName = c.idx.Info.Name
			case c.kind == knnPlanProbeIds:
				hintName = pk
			}
			for _, h := range params.IndexHints {
				if h.IndexName == hintName {
					c.cost -= float64(h.Boost)
				}
			}
		}
	}

	best := &cands[0]
	for ci := 1; ci < len(cands); ci++ {
		c := &cands[ci]
		if c.cost < best.cost {
			best = c
			continue
		}
		// Break an exact tie between two per-index probe candidates on the index
		// name: those are appended in index order, which differs between a live
		// and a reopened collection. KnnProbeSeek is the only
		// index-bearing kind here, so this cannot cross plan shapes; the
		// no-index candidates sit at fixed positions, so first-wins is already
		// deterministic for them and their preference is preserved.
		if c.cost == best.cost && c.idx != nil && best.idx != nil &&
			c.idx.Info.Name < best.idx.Info.Name {
			best = c
		}
	}

	var plan *Plan
	if best.kind == knnPlanDriver {
		plan = buildVectorPlan(params)
	} else {
		plan = buildKnnProbePlan(params, best)
	}
	plan.Cost = best.cost
	if !params.CountOnly && !params.NoExplain {
		explainCands := make([]CandidatePlan, 0, len(cands))
		for ci := range cands {
			c := cands[ci]
			explainCands = append(explainCands, CandidatePlan{Name: c.name, Cost: c.cost, EstRows: c.est})
		}
		slices.SortFunc(explainCands, compareCandidates)
		plan.Explain = ExplainInfo{
			TotalDocs:   int(totalDocs),
			Selectivity: pResidual,
			Candidates:  explainCands,
			ChosenIndex: plan.IndexName,
		}
	}
	return plan
}

// buildKnnProbePlan assembles the exact pre-filter chain:
//
//	driver -> [dedup] -> Fetch -> VectorScore(residual, k-cut) -> [Sort] -> [Limit]
//
// VectorScoreIter owns the residual (it must run over _distance-decorated
// documents, exactly like VectorIter in the driver plan) and the k-cut.
func buildKnnProbePlan(params *PlanParams, cand *knnCandidate) *Plan {
	dataCS := &CursorSource{Ctx: params.Ctx, Tx: params.Tx, Ns: params.DataNs}
	indexName := params.Vector.IndexName

	var root Iterator
	if cand.kind == knnPlanProbeIds {
		root = &IdBoundsIter{Bounds: params.IDBounds, Data: dataCS}
	} else {
		idx := cand.idx
		indexName = idx.Info.Name
		if len(idx.Bounds) > 0 {
			idx.Bounds = AdjustBoundsForNonUnique(idx.Bounds)
		}
		if idx.coverLookup() {
			// CoverIter takes the UN-finalized bounds — it seeks the raw
			// prefix itself; the reverse-tail pad would double-pad and
			// MergeOverlappingBounds would collapse distinct point probes
			// (see buildIndexSeekChain).
			root = &CoverIter{
				Source:       &CursorSource{Ctx: params.Ctx, Tx: params.Tx, Ns: idx.Info.Ns},
				IdxInfo:      idx.Info,
				Bounds:       idx.Bounds,
				ScalarProven: idx.ScalarProven,
			}
			if len(idx.Bounds) > 1 {
				root = &DocDedupIter{Source: root}
			}
		} else {
			finalizeIndexBounds(idx)
			root = &IndexIter{
				Source:       &CursorSource{Ctx: params.Ctx, Tx: params.Tx, Ns: idx.Info.Ns},
				IdxInfo:      idx.Info,
				Bounds:       idx.Bounds,
				PointLookup:  idx.PointLookup,
				FullKeyBound: idx.fullKeyPointBound(),
				ScalarProven: idx.ScalarProven,
			}
			if !idx.ScalarProven {
				root = &DocDedupIter{Source: root}
			}
		}
	}

	root = &FetchIter{Source: root, Data: dataCS, Buf: params.Buf}
	root = &VectorScoreIter{
		Spec:   params.Vector,
		Source: root,
		Data:   dataCS,
		Buf:    params.Buf,
		Filter: params.Filter,
	}
	if params.Sorter != nil {
		root = &SortIter{
			Source: root,
			Data:   dataCS,
			Sorter: params.Sorter,
			Buf:    params.Buf,
			TopK:   sortTopK(params),
		}
	}
	if params.Limit > 0 || params.Offset > 0 {
		root = &LimitIter{Source: root, Limit: params.Limit, Offset: params.Offset}
	}

	plan := &Plan{Root: root, Name: cand.name, IndexName: indexName}
	setPlanRef(root, plan)
	return plan
}

// VectorScoreIter is the exact form of the $knn source: it drains an upstream
// document stream (FetchIter beneath — Plan.DocParsed is the current doc),
// scores each distinct document's stored vector against the query, evaluates
// the residual filter over the _distance-decorated document, and keeps the K
// nearest survivors — the clause's exact semantics. Emission is in the same
// total (distance asc, docId asc) order the ANN backends guarantee, and each
// emitted row's document is re-fetched and re-decorated so downstream stages
// (a user SortIter reading _distance, Doc()) see the driver plan's shape.
type VectorScoreIter struct {
	Spec   *VectorQuerySpec
	Source Iterator
	Data   *CursorSource
	Buf    *syncpool.DocBuffer
	Filter query.Filter
	Plan   *Plan

	inited bool
	kept   []scoredVecCand
	arena  []byte
	// keptBytes tracks the live id bytes in arena; evictions strand their
	// incumbent's bytes until compact reclaims them.
	keptBytes int
	idx       int

	injArena anyenc.Arena
}

// compact rewrites arena to hold only the kept entries' id bytes.
func (it *VectorScoreIter) compact() {
	fresh := make([]byte, 0, it.keptBytes)
	for i := range it.kept {
		e := &it.kept[i]
		off := uint32(len(fresh))
		fresh = append(fresh, it.arena[e.off:e.off+e.ln]...)
		e.off = off
	}
	it.arena = fresh
}

type scoredVecCand struct {
	off  uint32
	ln   uint32
	dist float32
}

func (it *VectorScoreIter) less(a, b scoredVecCand) bool {
	if c := vecf.CompareDistance(a.dist, b.dist); c != 0 {
		return c < 0
	}
	return bytes.Compare(it.arena[a.off:a.off+a.ln], it.arena[b.off:b.off+b.ln]) < 0
}

func (it *VectorScoreIter) init() error {
	it.inited = true
	k := it.Spec.K
	var dedup DocDedup
	for {
		_, docId, mk, err := it.Source.Next()
		if err != nil {
			return err
		}
		if docId == nil {
			break
		}
		if !dedup.Accept(docId, mk) {
			continue
		}
		doc := docOf(it.Plan)
		if doc == nil {
			continue // defensive: the chain always has a FetchIter beneath
		}
		dist, ok := it.Spec.DistFromDoc(doc)
		if !ok {
			continue // no valid vector at the field — never an ANN candidate
		}
		full := k > 0 && len(it.kept) == k
		if full {
			// Compared against the worst kept BEFORE the residual, which can cost
			// far more, and any arena append: on a tie the incumbent wins only
			// when its docId is smaller — the total order decides, not arrival.
			root := it.kept[0]
			c := vecf.CompareDistance(dist, root.dist)
			if c > 0 || (c == 0 && bytes.Compare(docId, it.arena[root.off:root.off+root.ln]) >= 0) {
				continue
			}
		}
		// The residual runs over the decorated document and before the k-cut, as
		// in VectorIter.
		injectDistance(&it.injArena, doc, dist)
		if it.Filter != nil && !it.Filter.Ok(doc, it.Buf) {
			continue
		}
		if full {
			root := &it.kept[0]
			// An eviction strands the incumbent's id bytes; compact when the
			// waste dominates (an enumeration order correlated with distance
			// would otherwise grow the arena with every candidate).
			if len(it.arena) > 1<<16 && len(it.arena) > 4*it.keptBytes {
				it.compact()
				root = &it.kept[0]
			}
			it.keptBytes += len(docId) - int(root.ln)
			if !fitsSortArena(len(it.arena) + len(docId)) {
				// Past the 32-bit offsets: pack the kept ids, the evicted
				// one's bytes now dead, before appending.
				root.ln = 0
				it.compact()
				if !fitsSortArena(len(it.arena) + len(docId)) {
					return errRankedTooLarge
				}
			}
			nc := scoredVecCand{off: uint32(len(it.arena)), ln: uint32(len(docId)), dist: dist}
			it.arena = append(it.arena, docId...)
			it.kept[0] = nc
			it.siftDown(0)
			continue
		}
		if !fitsSortArena(len(it.arena) + len(docId)) {
			return errRankedTooLarge
		}
		nc := scoredVecCand{off: uint32(len(it.arena)), ln: uint32(len(docId)), dist: dist}
		it.arena = append(it.arena, docId...)
		it.keptBytes += len(docId)
		it.kept = append(it.kept, nc)
		if k > 0 {
			it.siftUp(len(it.kept) - 1)
		}
	}
	slices.SortFunc(it.kept, func(a, b scoredVecCand) int {
		if it.less(a, b) {
			return -1
		}
		if it.less(b, a) {
			return 1
		}
		return 0
	})
	return nil
}

// siftUp/siftDown maintain a max-heap under less (root = worst kept).
func (it *VectorScoreIter) siftUp(i int) {
	for i > 0 {
		parent := (i - 1) / 2
		if !it.less(it.kept[parent], it.kept[i]) {
			return
		}
		it.kept[parent], it.kept[i] = it.kept[i], it.kept[parent]
		i = parent
	}
}

func (it *VectorScoreIter) siftDown(i int) {
	n := len(it.kept)
	for {
		l, r := 2*i+1, 2*i+2
		worst := i
		if l < n && it.less(it.kept[worst], it.kept[l]) {
			worst = l
		}
		if r < n && it.less(it.kept[worst], it.kept[r]) {
			worst = r
		}
		if worst == i {
			return
		}
		it.kept[i], it.kept[worst] = it.kept[worst], it.kept[i]
		i = worst
	}
}

func docOf(plan *Plan) *anyenc.Value {
	if plan == nil {
		return nil
	}
	return plan.DocParsed
}

func (it *VectorScoreIter) Next() (key []byte, docId []byte, multiKey bool, err error) {
	if !it.inited {
		if err = it.init(); err != nil {
			return nil, nil, false, err
		}
	}
	for it.idx < len(it.kept) {
		if err = it.Data.pollLookup(it.idx); err != nil {
			return nil, nil, false, err
		}
		c := it.kept[it.idx]
		it.idx++
		id := it.arena[c.off : c.off+c.ln]

		// Re-fetch + re-decorate: downstream stages must see the same
		// document shape the driver plan streams past its k-cut.
		it.Buf.DocBuf, err = it.Data.AppendValue(id, it.Buf.DocBuf[:0])
		if err != nil {
			if err == btree.ErrKeyNotFound {
				// Deleted since the probe kept it (a write of the same
				// transaction): yielded as kept, without a document —
				// the public iterator's Doc fails with ErrDocNotFound,
				// its distance stands. DocParsed cleared so that no
				// stage reads the previous row's document as this one's.
				if it.Plan != nil {
					it.Plan.DocParsed = nil
					if it.Spec.NeedDistances {
						if it.Plan.Distances == nil {
							it.Plan.Distances = &FloatSidecar{}
						}
						it.Plan.Distances.Set(id, distanceValue(c.dist))
					}
				}
				return id, id, false, nil
			}
			return nil, nil, false, err
		}
		doc, perr := it.Buf.Parser.ParseOwned(it.Buf.DocBuf)
		if perr != nil {
			return nil, nil, false, perr
		}
		if it.Plan != nil {
			if it.Spec.NeedDistances {
				if it.Plan.Distances == nil {
					it.Plan.Distances = &FloatSidecar{}
				}
				it.Plan.Distances.Set(id, distanceValue(c.dist))
			}
			injectDistance(&it.injArena, doc, c.dist)
			it.Plan.DocParsed = doc
		}
		return id, id, false, nil
	}
	return nil, nil, false, nil
}

func (it *VectorScoreIter) Close() {
	if it.Source != nil {
		it.Source.Close()
	}
}

func (it *VectorScoreIter) String() string {
	return fmt.Sprintf("%s -> VectorScore(k=%d)", it.Source, it.Spec.K)
}
