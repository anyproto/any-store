package qplanner

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"hash/maphash"
	"math"
	"math/bits"
	"slices"
	"strings"

	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-store/v2/internal/btree"
	"github.com/anyproto/any-store/v2/query"
	"github.com/anyproto/any-store/v2/syncpool"
)

// fieldSelEntry holds per-field selectivity from single-field index sketches.
type fieldSelEntry struct {
	field string
	sel   float64
}

// CandidatePlan represents one plan alternative considered by the CBO.
type CandidatePlan struct {
	Name    string        // "FullScan", "IndexSeek(a)", "IndexScan(a)"
	Cost    float64       // computed cost
	EstRows float64       // estimated rows scanned/fetched
	details func() string // lazy one-line cost formula (only evaluated by ExplainString)
}

// Details returns the cost formula string, computing it lazily on first call.
func (c *CandidatePlan) Details() string {
	if c.details != nil {
		return c.details()
	}
	return ""
}

// ExplainInfo holds rich explain metadata collected during BuildPlan.
type ExplainInfo struct {
	TotalDocs   int
	Selectivity float64
	Candidates  []CandidatePlan // all plans considered, sorted by cost
	ChosenIndex string
}

// Plan holds the root iterator of a query execution plan.
type Plan struct {
	Root      Iterator
	DocParsed *anyenc.Value // set by FilterIter/FetchIter/FullScanIter after parsing

	// DocRaw is the current row's decoded (s2-decompressed) document bytes,
	// set by a RawForSort FullScanIter instead of parsing. Consumed — and
	// cleared — by SortIter's raw sort-key path. Valid only until the next
	// row's decode: the bytes live in the parser's decode buffer.
	DocRaw []byte

	// Distances is the per-document ANN distance sidecar for a vector query
	// (docId bytes -> distance). Populated by VectorIter; consumed by the
	// public iterator's Distance(). nil for non-vector plans.
	Distances *FloatSidecar

	// Scores is the per-document BM25 relevance sidecar for a full-text query
	// (docId bytes -> score). Populated by FtsIter; consumed by the public
	// iterator's Score(). nil for non-fts plans.
	Scores *FloatSidecar

	// CBO metadata (for Explain)
	Name      string  // "FullScan", "IndexSeek", "IndexScan"
	Cost      float64 // computed cost
	IndexName string  // name of the index used (empty for full scan)
	Ordered   bool    // the index's ordered-channel candidate was chosen (CBOIndex.Ordered)

	Explain ExplainInfo // rich explain data

	// CtxErr is the error of the plan's context, when a read made to price
	// the plan met it: the plan was priced without that read, and is not to
	// be run.
	CtxErr error
}

// Close releases all cursor resources held by the plan's iterator chain.
func (p *Plan) Close() {
	if p.Root != nil {
		p.Root.Close()
	}
}

// String returns a human-readable description of the full plan chain.
func (p *Plan) String() string {
	if p.Root == nil {
		return "NoPlan"
	}
	return p.Root.String()
}

// ExplainString returns a multi-line human-readable explain output with
// cost breakdown and all candidate plans considered.
func (p *Plan) ExplainString() string {
	var sb strings.Builder

	// Header line
	sb.WriteString(fmt.Sprintf("Plan: %s", p.Name))
	if p.IndexName != "" {
		sb.WriteString(fmt.Sprintf("  Index: %s", p.IndexName))
	}
	sb.WriteString(fmt.Sprintf("  Cost: %.1f\n", p.Cost))

	// Selectivity info
	info := &p.Explain
	estRows := float64(info.TotalDocs) * info.Selectivity
	sb.WriteString(fmt.Sprintf("  Selectivity: %.2f (%.0f of %d docs)\n", info.Selectivity, estRows, info.TotalDocs))

	// Iterator chain
	sb.WriteString(fmt.Sprintf("  Iterator: %s\n", p.String()))

	// Chosen candidate's cost details
	chosenName := p.chosenCandidateName()
	for i := range info.Candidates {
		c := &info.Candidates[i]
		if c.Cost == p.Cost && p.isChosen(c.Name, chosenName) {
			if d := c.Details(); d != "" {
				sb.WriteString(fmt.Sprintf("  Cost breakdown: %s\n", d))
			}
			break
		}
	}

	// Candidates list
	if len(info.Candidates) > 0 {
		sb.WriteString("Candidates:\n")
		for i, c := range info.Candidates {
			chosen := ""
			if c.Cost == p.Cost && p.isChosen(c.Name, chosenName) {
				chosen = "  [chosen]"
			}
			sb.WriteString(fmt.Sprintf("  %d. %-25s cost=%-10.1f est_rows=%.0f%s\n",
				i+1, c.Name, c.Cost, c.EstRows, chosen))
		}
	}

	return sb.String()
}

// formatFullScanDetails returns a cost formula string for a full scan plan.
func formatFullScanDetails(totalDocs, estimatedYield float64, needSort, idBoundsSeek bool, topK float64) string {
	perDocCost := CostDocFetch
	label := "fetch"
	if totalDocs > 500 && !idBoundsSeek {
		perDocCost = CostScanDoc
		label = "scan"
	}
	s := fmt.Sprintf("%.0f×%s(%g) + %.0f×filter(%g)", totalDocs, label, perDocCost, totalDocs, CostFilter)
	if needSort {
		s += fmt.Sprintf(" + sort(%.0f)=%.1f + %.0f×materialize(%g)",
			estimatedYield, boundedSortCost(estimatedYield, topK), sortKept(estimatedYield, topK), CostMaterialize)
	}
	s += fmt.Sprintf(" = %.1f", computeFullScanCost(totalDocs, estimatedYield, needSort, idBoundsSeek, topK))
	return s
}

// formatSeekDetails returns a cost formula string for an index seek plan.
// walkRows is the entry walk of a whole-index presence scan, 0 for a seek.
func formatSeekDetails(nSeeks, estRows, fetchCost, seekSortCost, walkRows float64) string {
	s := fmt.Sprintf("%.0f×seek(%g) + %.0f×fetch(%g) + %.0f×filter(%g)",
		nSeeks, CostIndexSeek, estRows, fetchCost, estRows, CostFilter)
	if walkRows > 0 {
		s += fmt.Sprintf(" + %.0f×walk(%g)", walkRows, CostSeqRead)
	}
	if seekSortCost > 0 {
		s += fmt.Sprintf(" + sort=%.1f", seekSortCost)
	}
	total := (nSeeks * CostIndexSeek) + (estRows * fetchCost) + (estRows * CostFilter) + (walkRows * CostSeqRead) + seekSortCost
	s += fmt.Sprintf(" = %.1f", total)
	return s
}

// formatScanDetails returns a cost formula string for an index scan plan.
func formatScanDetails(scanRows, fetchCost float64, hasLimit bool) string {
	return formatScanSortDetails(scanRows, fetchCost, hasLimit, 0, false, 0)
}

// formatScanSortDetails is formatScanDetails for a scan that feeds a
// group-wise sort of cost sortCost, and for one that tests filter fields on
// the index key (covered): its entries are read in sequence, and the share
// coverSel of them fetched.
func formatScanSortDetails(scanRows, fetchCost float64, hasLimit bool, sortCost float64, covered bool, coverSel float64) string {
	label, read, fetched := "seek", CostIndexSeek, scanRows
	if covered {
		label, read, fetched = "read", CostSeqRead, scanRows*coverSel
	}
	s := fmt.Sprintf("%.0f×%s(%g) + %.0f×fetch(%g) + %.0f×filter(%g)",
		scanRows, label, read, fetched, fetchCost, scanRows, CostFilter)
	if sortCost > 0 {
		s += fmt.Sprintf(" + sort=%.1f", sortCost)
	}
	if hasLimit {
		s += " [limit-optimized]"
	}
	total := (scanRows * read) + (fetched * fetchCost) + (scanRows * CostFilter) + sortCost
	s += fmt.Sprintf(" = %.1f", total)
	return s
}

// PlanParams holds all the parameters needed to build a query plan.
type PlanParams struct {
	// Ctx is the ctx of the call the plan runs for: the plan's cursors poll
	// it once per leaf they leave (CursorSource.Ctx), so a scan ends with
	// the ctx's error within a page of the ctx ending.
	Ctx      context.Context
	Tx       *btree.ReadTx
	DataNs   *btree.Namespace
	Filter   query.Filter
	Sorter   query.Sort
	IDBounds query.Bounds

	// SortFields is Sorter.Fields(), when the caller resolved it already; the
	// planner reads it through sortFields, which resolves it once otherwise.
	SortFields []query.SortField

	// PrimaryKey is the collection's primary-key field. Empty ⇒ "id". A sort
	// that starts with this field needs no SortIter because a full scan already
	// yields primary-key order, and the key is unique.
	PrimaryKey string

	Limit  int
	Offset int
	Buf    *syncpool.DocBuffer

	// CBO parameters
	TotalDocs  int
	Indexes    []CBOIndex
	IndexHints []IndexHintParam

	// CountOnly signals that the caller only needs a count of matching documents.
	// When true and the chosen index covers all filter fields, FetchIter and
	// FilterIter are skipped (covering index count optimization).
	CountOnly bool

	// NoExplain says the caller never reads Plan.Explain (Iter and the
	// write verbs): the candidate report — names, cost formulas and their
	// closures — is not built. The plan choice never reads it.
	NoExplain bool

	// FieldBounds is an optional pre-computed bounds result.
	// When set, calculateSelectivity uses cached bounds instead of calling
	// filter.IndexBounds repeatedly (avoids ~N redundant filter tree traversals).
	FieldBounds *BoundsResult

	// Vector, when set, makes this a vector (ANN) query: BuildPlan builds a
	// VectorIter source and ignores all other indexes. Filter (the residual,
	// minus the vector clause) and Sorter still apply as downstream stages.
	Vector *VectorQuerySpec

	// Fts, when set, makes this a full-text query: BuildPlan builds an FtsIter
	// source and ignores all other indexes. Filter (the residual, minus the
	// $text clause) and Sorter still apply as downstream stages.
	Fts *FtsQuerySpec

	// groupStats memoizes groupStat per candidate, and leadIns what is read
	// of an ordered candidate's lead-in. Planner-internal.
	groupStats []groupStat
	leadIns    []leadIn
	// ctxErr is Ctx's error, once a probe has met it (Plan.CtxErr).
	ctxErr error
}

// sortFields returns Sorter's field list, resolved once per plan.
func (p *PlanParams) sortFields() []query.SortField {
	if p.SortFields == nil && p.Sorter != nil {
		p.SortFields = p.Sorter.Fields()
	}
	return p.SortFields
}

// IndexHintParam mirrors the public IndexHint type.
type IndexHintParam struct {
	IndexName string
	Boost     int
}

// CBOIndex represents an index candidate for the CBO planner.
type CBOIndex struct {
	Info    *IndexInfo
	Sketch  *IndexSketch
	Bounds  query.Bounds
	Reverse []bool // per-field reverse flags

	// Ns is the index's B-tree namespace, used by BuildPlan to estimate range
	// selectivity via page interpolation (RangeFraction) at plan time. May be nil
	// in unit tests, in which case the planner falls back to DefaultRangeSelectivity.
	Ns *btree.Namespace

	// BoundFields is the number of index fields covered by the bound chain.
	// Sketch estimates are only valid when BoundFields == len(Info.FieldNames).
	BoundFields int

	// UsableFields is how many leading index fields the bound chain and the
	// entry-level cover filters may use — len(Info.FieldNames), or
	// Info.SharedFrom when the index may hold correlated fan-out entries
	// (0 in hand-built candidates means no cap).
	UsableFields int

	// PointLookup is true when ALL original bounds are equality (Start == End),
	// before AdjustBoundsForNonUnique modifies End. This allows correct sketch estimation.
	PointLookup bool

	// ScalarProven is true when the index provably holds no fan-out (multikey)
	// entries in the query's snapshot — the sticky index-level multikey flag
	// read through the query's own read tx (index.go isScalarProven). False
	// means "unknown or multikey": the flag is only resolved when a consumer
	// needs it (a systemNS point Get per index), so absence of proof must
	// always degrade to the conservative path.
	ScalarProven bool

	// Sort coverage analysis
	ExactSort   bool
	PartialSort bool

	// Ordered marks the second candidate of an index built from the ordered
	// channel (BoundsResult.LookupOrdered: the conjunct that keeps the index
	// order-providing); Explain names it kind(index)[ordered]. In the bool
	// run, so the struct does not grow.
	Ordered bool

	// sparseComplete memoizes sparseIndexComplete for this candidate, valid
	// only for the filter of the plan the candidate was built for —
	// candidates are built per plan and never reused across filters. Kept in
	// the bool run so the struct does not grow. Planner-internal.
	sparseComplete      bool
	sparseCompleteKnown bool

	// SortMatched is the number of leading sort fields the index orders
	// (IndexSortMatchCount), read for a partial match: the fields a group-wise
	// sort groups by (sortGroupFields). In the bool run's padding byte, so
	// the struct does not grow; 0 in a hand-built partial candidate means 1.
	SortMatched uint8

	// SortMatchStart is the index-field position where IndexSortMatch aligned
	// the sort run (0 for a prefix match, or the equality prefix when the
	// equality-pinned start wins). shouldReverse reads idx.Reverse[SortMatchStart]
	// to decide forward vs reverse scan. Load-bearing when the index provides
	// the order: ExactSort, or PartialSort under a group-wise sort.
	SortMatchStart int

	// rangeSel is the within-index selectivity of this index's RANGE bounds,
	// estimated by BuildPlan via B-tree page interpolation (sum of RangeFraction
	// over the bounds). It is the real ordered-stats estimate the hash sketch
	// cannot give for ranges. Zero means "not computed" (no read txn / namespace,
	// or an equality lookup that uses the sketch instead) — the estimators then
	// fall back to DefaultRangeSelectivity. Planner-internal; not set by callers.
	rangeSel float64

	// EstBounds is the tuple bounds to RATE — the tight channel
	// (ComputeIndexBoundsTight) when it differs from Bounds, or the
	// bracket-exact bounds a sort-edge widening opened up in Bounds.
	// DOC-SELECTIVITY ESTIMATION ONLY:
	// rangeSelTight ranks them so a two-sided range's match fraction is rated
	// (lo,hi) instead of (lo,+inf). Seeks — and the SCAN-COST estimate, which
	// must price the entries the chain actually visits — keep Bounds unless
	// the index is proven fan-out-free (then Bounds IS tight and EstBounds is
	// nil). An index whose entries outnumber the documents gets no tight
	// EstBounds either (query.go buildCBOIndexesInto, FanOut): a document can
	// satisfy each conjunct through a different element, so the intersection
	// describes no document set and only the wide bounds bound the matches
	// from above. Built through the same reverse-flag transform as Bounds, so
	// RangeFraction ranks them in stored-key space.
	EstBounds query.Bounds

	// rangeSelTight is the interpolated fraction of EstBounds (== rangeSel
	// when EstBounds is nil). It feeds calculateSelectivity's per-field match
	// fraction (how many DOCS match — tight is sound and more accurate there)
	// but never the seek/scan cost terms, which are priced from the bounds
	// the chain executes with (rangeSel over Bounds): costing tight while
	// seeking wide undercharges the seek and picks index scans that still
	// walk half the index. Planner-internal.
	rangeSelTight float64
}

// candidateName is the Explain name of this candidate: kind(index) for the
// primary, kind(index)[ordered] for the index's ordered-channel candidate.
func (idx *CBOIndex) candidateName(kind string) string {
	return candidateName(kind, idx.Info.Name, idx.Ordered)
}

func candidateName(kind, index string, ordered bool) string {
	if ordered {
		return kind + "(" + index + ")[ordered]"
	}
	return kind + "(" + index + ")"
}

// chosenCandidateName is the Explain name of the candidate this plan runs:
// exact for the three CBO kinds (an index's two candidates share a prefix)
// and for a driver plan named after a candidate of its report (a probe of an
// index and its ordered second candidate share a prefix too), empty
// otherwise.
func (p *Plan) chosenCandidateName() string {
	switch p.Name {
	case "FullScan":
		return p.Name
	case "IndexSeek", "IndexScan":
		return candidateName(p.Name, p.IndexName, p.Ordered)
	}
	for i := range p.Explain.Candidates {
		if p.Explain.Candidates[i].Name == p.Name {
			return p.Name
		}
	}
	return ""
}

// isChosen reports whether a candidate name is the plan's: by exact name
// when chosenCandidateName knows it, by prefix otherwise.
func (p *Plan) isChosen(name, chosenName string) bool {
	if chosenName != "" {
		return name == chosenName
	}
	return strings.Contains(name, p.Name)
}

// coverLookup reports whether the seek runs as CoverIter point probes: a
// unique index with every field pinned. The probes come back in bound order,
// so such a chain keeps its SortIter whatever ExactSort says.
func (idx *CBOIndex) coverLookup() bool {
	return idx.Info.Unique && idx.fullKeyPointBound()
}

// sortGroupFields is the number of leading sort fields a scan of this
// candidate yields in order when it orders only part of the sort: the
// SortIter above it then sorts group-wise (SortIter.GroupFields). 0 when the
// index orders the whole sort or none of it, and for a cover lookup, whose
// point probes come back in bound order.
func (idx *CBOIndex) sortGroupFields() int {
	if !idx.PartialSort || idx.coverLookup() {
		return 0
	}
	return max(int(idx.SortMatched), 1)
}

// fullKeyPointBound reports whether the bound chain pins EVERY index field
// with an equality. One definition for its three consumers — the CoverIter
// routing gate and the two IndexIter.FullKeyBound assignments — so they can
// never drift on what "full-key point bound" means (a doc contributes at most
// one entry per full key tuple, even on a multikey index; a trailing RANGE
// bound does not qualify).
func (idx *CBOIndex) fullKeyPointBound() bool {
	return idx.PointLookup && idx.BoundFields == len(idx.Info.FieldNames)
}

// BuildPlan constructs an iterator chain using the Cost-Based Optimizer.
// It evaluates full scan, index seek, and index scan plans, then picks the cheapest.
func BuildPlan(params *PlanParams) *Plan {
	plan := buildPlan(params)
	plan.CtxErr = params.ctxErr
	return plan
}

func buildPlan(params *PlanParams) *Plan {
	// Every path prices range candidates from a measurement, not a guess —
	// the $text and $knn probe/driver decisions included.
	measureRanges(params)
	dropCustomSortMatches(params)

	// Vector query: the $knn clause is enforced by the ANN driver (VectorIter)
	// or the exact pre-filter probe (VectorScoreIter); buildKnnPlan costs both
	// against the query's other access paths and picks the cheapest.
	if params.Vector != nil {
		return buildKnnPlan(params)
	}
	// Full-text query: the $text predicate is enforced by the driver (FtsIter)
	// or the probe (FtsProbeIter) form; buildTextPlan costs both against the
	// query's other access paths and picks the cheapest.
	if params.Fts != nil {
		plan := buildTextPlan(params)
		// A plan that orders nothing and feeds no public iterator reads
		// each row's score once, as the row comes: it keeps that one, not
		// the score of every match it met.
		if fts := params.Fts; fts.NeedScores && !fts.Ranked && params.Sorter == nil && plan.Scores == nil {
			plan.Scores = &FloatSidecar{Latest: true}
		}
		return plan
	}

	needSort := params.Sorter != nil
	needFilter := params.Filter != nil && !isAllFilter(params.Filter)
	totalDocs := float64(params.TotalDocs)
	if totalDocs < 1 {
		totalDocs = 1
	}

	// Collect all candidate plans for explain output (skipped when the
	// caller never reads it: CountOnly, NoExplain)
	collectExplain := !params.CountOnly && !params.NoExplain
	var candidates []CandidatePlan
	if collectExplain {
		candidates = make([]CandidatePlan, 0, len(params.Indexes)+1)
	}

	// ---- Plan A: Full Collection Scan ----
	// Primary-key bounds restrict the scan itself (FullScanIter.nextWithBounds):
	// fixed ids are point lookups, a range seeks the data B-tree to its start
	// and stops at its end, so the scan reads only the fraction the range
	// covers — measured the same way as an index range.
	fullScanDocs := totalDocs
	idBoundsSeek := false
	idMeasured := false
	if len(params.IDBounds) > 0 {
		if AllBoundsFixed(params.IDBounds) {
			fullScanDocs = float64(len(params.IDBounds))
			idBoundsSeek = true
			idMeasured = true
		} else if params.Tx != nil && params.DataNs != nil {
			cur := params.Tx.NewCursor(params.DataNs)
			f := rangeFraction(cur, params.IDBounds)
			cur.Close()
			if f > 0 {
				fullScanDocs = max(f*totalDocs, 1)
				idMeasured = true
			}
		}
	}
	// Two rates of the filter. pFilter is the rate inside the primary-key
	// bounds: where those are counted or measured, the filter's conditions
	// on the key are left out of it (the bounds ARE those conditions, and an
	// index that holds the key would rate them a second time). pTotal is
	// the share of the whole collection that passes: the two multiplied, as
	// any two conditions are. The scan inside the bounds meets the rest of
	// the filter at pFilter; an index plan does not seek by the bounds and
	// meets the collection at pTotal.
	skip := ""
	if idMeasured {
		if skip = params.PrimaryKey; skip == "" {
			skip = "id"
		}
	}
	pFilter := selectivityExcept(params.Filter, params.Indexes, totalDocs, params.FieldBounds, skip)
	pTotal := pFilter * fullScanDocs / totalDocs
	estimatedYield := totalDocs * pFilter
	if idMeasured {
		estimatedYield = max(fullScanDocs*pFilter, 1)
	}

	// FullScan naturally reads in primary-key order, so a sort that starts
	// with the primary key is free: the key is unique, so the fields after it
	// never reorder the rows.
	fullScanNeedSort := needSort
	if needSort {
		fields := params.sortFields()
		pk := params.PrimaryKey
		if pk == "" {
			pk = "id"
		}
		if len(fields) > 0 && sortsByPk(fields[0], pk) {
			fullScanNeedSort = false
		}
	}
	// When FullScan provides id-order (no sort needed) and there's a LIMIT,
	// we only need to scan enough docs to find `limit+offset` matching rows.
	// An offset alone never stops the scan (Plans B and C price it the same
	// way).
	fullScanEffective := fullScanDocs
	if !fullScanNeedSort && params.Limit > 0 {
		needed := float64(params.Limit + params.Offset)
		if pFilter > 0 && pFilter < 1.0 {
			// Scan needed/selectivity docs on average to find enough matches
			needed = needed / pFilter
		}
		if needed < fullScanDocs {
			fullScanEffective = needed
		}
	}
	// A LIMIT bounds every in-memory sort to a heap of limit+offset rows.
	topK := float64(sortTopK(params))
	fullScanCost := computeFullScanCost(fullScanEffective, estimatedYield, fullScanNeedSort, idBoundsSeek, topK)

	if collectExplain {
		fse := fullScanEffective
		candidates = append(candidates, CandidatePlan{
			Name:    "FullScan",
			Cost:    fullScanCost,
			EstRows: fse,
			details: func() string { return formatFullScanDetails(fse, estimatedYield, fullScanNeedSort, idBoundsSeek, topK) },
		})
	}

	bestPlanName := "FullScan"
	bestCost := fullScanCost
	var bestIndex *CBOIndex

	// Build hint lookup (skip allocation when no hints)
	var hintBoosts map[string]int
	if len(params.IndexHints) > 0 {
		hintBoosts = make(map[string]int, len(params.IndexHints))
		for _, h := range params.IndexHints {
			hintBoosts[h.IndexName] = h.Boost
		}
	}

	// Compute per-field selectivity from single-field indexes with sketches.
	// This allows compound indexes with partial bounds to get accurate estimates.
	// Use inline array to avoid map allocation for typical queries.
	var fieldSelBuf [8]fieldSelEntry
	nFieldSel := 0
	for i := range params.Indexes {
		idx := &params.Indexes[i]
		if len(idx.Info.FieldNames) == 1 && idx.PointLookup && len(idx.Bounds) > 0 {
			var est float64
			if idx.Info.Unique && !idx.Info.Sparse {
				// Each equality bound matches at most one document (see
				// uniqueFullKeyDocs) — no sketch needed. Sparse is excluded:
				// a sparse index drops docs missing the field, so eq-null
				// bounds can match far more documents than the index has
				// entries.
				est = float64(len(idx.Bounds))
			} else if idx.Sketch != nil {
				// Bounds are in stored key space already; a multi-point set
				// matches the sum of its points.
				for _, b := range idx.Bounds {
					est += float64(idx.Sketch.Estimate(0, b.Start))
				}
			}
			if est > 0 && nFieldSel < len(fieldSelBuf) {
				fieldSelBuf[nFieldSel] = fieldSelEntry{
					field: idx.Info.FieldNames[0],
					sel:   est / totalDocs,
				}
				nFieldSel++
			}
		}
	}
	var fieldSelectivity []fieldSelEntry
	if nFieldSel > 0 {
		fieldSelectivity = fieldSelBuf[:nFieldSel]
	}

	// ---- Plan B: Index Seek (Filtering Priority) ----
	for i := range params.Indexes {
		idx := &params.Indexes[i]
		if len(idx.Bounds) == 0 && !PresenceScan(idx, params.Filter) {
			continue
		}
		// A sparse index omits documents missing any of its fields, so it can
		// only answer a query that constrains every field to exist — otherwise
		// seeking it would silently drop matching rows.
		if !sparseIndexComplete(idx, params.Filter) {
			continue
		}

		// Estimate docs matching this index seek
		e := estimateIndexDocsWithFieldSel(idx, totalDocs, fieldSelectivity)
		if e < 1 {
			e = 1
		}

		// Remaining filter selectivity after index seek. e counts fetched
		// entries and may exceed the collection on a multikey index; the rows
		// that reach a sort are deduped documents, so the yield is capped at
		// the collection too.
		idxSel := selectivityForIndex(idx, totalDocs)
		filteredYield := e * (pTotal / idxSel)
		if filteredYield < 1 {
			filteredYield = 1
		}
		if filteredYield > e {
			filteredYield = e
		}
		if filteredYield > totalDocs {
			filteredYield = totalDocs
		}

		// Index seek cost: B-tree seeks (one per bound) + fetch only matching docs + evaluate filter
		// The key advantage is that e << totalDocs for selective queries
		fetchCost := indexFetchCost(totalDocs)
		nSeeks := float64(len(idx.Bounds))
		if nSeeks < 1 {
			nSeeks = 1
		}
		seekCost := (nSeeks * CostIndexSeek) + (e * fetchCost) + (e * CostFilter)
		rows := e // the rows the chain visits, for the explain report
		walkRows, presenceCount := 0.0, false
		if len(idx.Bounds) == 0 {
			// A presence scan walks every entry of the index, where a seek
			// lands inside its bounds.
			walkRows = e
			seekCost += walkRows * CostSeqRead
			// When only counting and the filter is nothing but {$exists:true}
			// on the index's fields, the index's documents ARE the answer: no
			// fetch, no filter.
			presenceCount = params.CountOnly && presenceCoversFilter(idx, params.Filter)
			if presenceCount {
				seekCost = (nSeeks * CostIndexSeek) + (walkRows * CostSeqRead)
			}
		}

		// Covering count: when only counting and this index covers the filter with
		// equality bounds, no document fetch or filter evaluation is needed.
		// Cost is just the index traversal (sequential reads through the index).
		isCovering := params.CountOnly && idx.PointLookup && indexCoversFilter(idx, params.Filter)
		if isCovering {
			seekCost = (nSeeks * CostIndexSeek) + (e * CostSeqRead)
		}

		// With a LIMIT the chain stops early: an unsorted seek, or one whose
		// index provides the order, fetches limit/scanSel rows for the
		// LimitIter to see limit matches (the credit FullScan gets through
		// fullScanEffective, the logic Plan C applies), after the stretch an
		// ordered candidate walks before its first possible match
		// (orderedLeadIn). An index that orders part of the sort stops as
		// well, at the end of the group that holds the last of those rows
		// (groupScan).
		grouped := needSort && idx.sortGroupFields() > 0
		group := 0.0
		if params.Limit > 0 && (!needSort || idx.ExactSort || grouped) && !isCovering && !presenceCount {
			scanSel := pTotal / idxSel
			if scanSel > 1.0 {
				scanSel = 1.0
			}
			if scanSel <= 0 {
				scanSel = 0.0001
			}
			// An ordered candidate walks its lead-in first: the limit's last
			// row lies that much further into the scan. A group-wise scan
			// has both read on the index tree.
			s := float64(params.Limit+params.Offset) / scanSel
			if grouped {
				s, group = groupScan(params, idx, s, e, 1)
			} else if s += orderedLeadIn(params, idx); s > e {
				s = e
			}
			if s < 1 {
				s = 1
			}
			seekCost = (nSeeks * CostIndexSeek) + (s * fetchCost) + (s * CostFilter)
			rows, walkRows = s, 0
		}

		seekSortCost := 0.0
		if needSort && !idx.ExactSort && !presenceCount {
			seekSortCost = boundedSortCost(filteredYield, topK)
			if grouped {
				// The fetched rows that pass the filter reach the sort, one
				// group at a time.
				if group == 0 {
					_, group = groupScan(params, idx, 0, e, 1)
				}
				pass := filteredYield / e
				seekSortCost = min(seekSortCost, groupSortCost(rows*pass, group*pass, topK))
			}
			seekCost += seekSortCost
		}
		// No sort cost if the index also covers the sort

		// Apply index hint boost (negative cost adjustment)
		if boost, ok := hintBoosts[idx.Info.Name]; ok {
			seekCost -= float64(boost)
		}

		if collectExplain {
			seekNS, seekE, seekFetchCost, seekSC, seekWalk := nSeeks, rows, fetchCost, seekSortCost, walkRows
			candidates = append(candidates, CandidatePlan{
				Name:    idx.candidateName("IndexSeek"),
				Cost:    seekCost,
				EstRows: rows,
				details: func() string { return formatSeekDetails(seekNS, seekE, seekFetchCost, seekSC, seekWalk) },
			})
		}

		isBetter := seekCost < bestCost
		if !isBetter && seekCost == bestCost {
			// Tie-breaking: prefer index seek over full scan, unique over
			// non-unique, then the lower index name. The name rung is what makes
			// the choice independent of the order params.Indexes arrives in: a
			// live collection lists its indexes in creation order while a reopened
			// one reads them back from the catalog in name order, so without it an
			// exact cost tie resolves differently before and after a restart.
			// Names are unique within a collection, so this is a total order —
			// an exact tie resolves identically in every session.
			//
			// This rung covers exact ties ONLY. Index order still reaches the plan
			// through calculateSelectivity, which prices each filter field by
			// whichever index claims it first, so two sessions can compute
			// different costs and never reach a tie at all.
			switch {
			case bestPlanName == "FullScan":
				isBetter = true
			case bestPlanName == "IndexSeek" && bestIndex != nil:
				if idx.Info.Unique != bestIndex.Info.Unique {
					isBetter = idx.Info.Unique
				} else {
					isBetter = idx.Info.Name < bestIndex.Info.Name
				}
			}
		}
		if isBetter {
			bestCost = seekCost
			bestPlanName = "IndexSeek"
			bestIndex = idx
		}
	}

	// ---- Plan C: Index Scan (Sorting Priority) ----
	// Consider when an index covers the sort order, with or without LIMIT,
	// or orders its leading fields: the scan then feeds a group-wise sort.
	if needSort {
		for i := range params.Indexes {
			idx := &params.Indexes[i]
			grouped := idx.sortGroupFields() > 0
			if !idx.ExactSort && !grouped {
				continue
			}
			// Same sparse-completeness gate as Plan B: a sparse index that omits
			// some matching document must not drive the scan even when it covers
			// the sort order (e.g. Sort(a) over an unconstrained sparse index on a
			// would drop every document missing a).
			if !sparseIndexComplete(idx, params.Filter) {
				continue
			}

			fetchCost := indexFetchCost(totalDocs)

			// When the index has bounds (e.g. compound index with equality prefix),
			// the scan only visits entries matching those bounds. The selectivity
			// of the remaining filter within the bounded range is higher.
			idxSel := selectivityForIndex(idx, totalDocs)
			// Effective selectivity within the index range
			scanSel := pTotal / idxSel
			if scanSel > 1.0 {
				scanSel = 1.0
			}
			if scanSel <= 0 {
				scanSel = 0.0001
			}
			// Population to scan: bounded by index selectivity
			scanPopulation := totalDocs * idxSel
			if scanPopulation < 1 {
				scanPopulation = 1
			}
			scanPopulation, entriesPerDoc := scanFanOut(idx, totalDocs, scanPopulation)

			// Check if non-bound index fields cover filter conditions.
			// When they do, IndexFilterIter can check values from the key tuple
			// and only fetch documents for matching entries.
			coverFilters := coveringFilterFields(idx, params.FieldBounds)
			coverSel := coveringFilterSelectivity(coverFilters, idx, fieldSelectivity)

			var scanCost float64
			var scanRows float64
			group := 0.0
			if params.Limit > 0 {
				// With LIMIT: expected rows to scan = LIMIT / scanSel entries per
				// matching document, after an ordered candidate's lead-in,
				// capped at scanPopulation. A group-wise sort reads on to the
				// end of the group that holds the last of them.
				s := float64(params.Limit+params.Offset) / scanSel * entriesPerDoc
				if grouped {
					s, group = groupScan(params, idx, s, scanPopulation, entriesPerDoc)
				} else if s += orderedLeadIn(params, idx); s > scanPopulation {
					s = scanPopulation
				}
				if s < 1 {
					s = 1
				}
				scanRows = s
				if len(coverFilters) > 0 {
					// Covering filter: sequential index reads + fetch only matching docs
					scanCost = (s * CostSeqRead) + (s * coverSel * fetchCost) + (s * CostFilter)
				} else {
					scanCost = (s * CostIndexSeek) + (s * fetchCost) + (s * CostFilter)
				}
			} else {
				// Without LIMIT: scan all docs in the index range (no sort penalty)
				scanRows = scanPopulation
				if grouped {
					_, group = groupScan(params, idx, 0, scanPopulation, entriesPerDoc)
				}
				if len(coverFilters) > 0 {
					// Covering filter: sequential index reads + fetch only matching docs
					scanCost = (scanPopulation * CostSeqRead) + (scanPopulation * coverSel * fetchCost) + (scanPopulation * CostFilter)
				} else {
					scanCost = (scanPopulation * CostIndexSeek) + (scanPopulation * fetchCost) + (scanPopulation * CostFilter)
				}
			}
			// The scan seeks each of its bounds, as the seek plan is
			// charged for them: the points of a long $in the index holds
			// nothing of are sought all the same.
			scanCost += float64(max(len(idx.Bounds)-1, 0)) * CostIndexSeek
			// No sort penalty when the index provides the whole order; the
			// sort of the groups otherwise, over the scanned entries that
			// reach it as documents.
			scanSortCost := 0.0
			if grouped {
				pass := scanSel / entriesPerDoc
				scanSortCost = groupSortCost(scanRows*pass, group*pass, topK)
				scanCost += scanSortCost
			}

			// Apply index hint boost
			if boost, ok := hintBoosts[idx.Info.Name]; ok {
				scanCost -= float64(boost)
			}

			if collectExplain {
				scanSR, scanFC, scanHL, scanSC := scanRows, fetchCost, params.Limit > 0, scanSortCost
				covered, scanCS := len(coverFilters) > 0, coverSel
				candidates = append(candidates, CandidatePlan{
					Name:    idx.candidateName("IndexScan"),
					Cost:    scanCost,
					EstRows: scanRows,
					details: func() string { return formatScanSortDetails(scanSR, scanFC, scanHL, scanSC, covered, scanCS) },
				})
			}

			isBetter := scanCost < bestCost
			if !isBetter && scanCost == bestCost &&
				bestPlanName == "IndexScan" && bestIndex != nil {
				// Same index-order independence as Plan B. A tie against a
				// FullScan or IndexSeek incumbent keeps the existing preference;
				// only scan-vs-scan was decided by slice position.
				isBetter = idx.Info.Name < bestIndex.Info.Name
			}
			if isBetter {
				bestCost = scanCost
				bestPlanName = "IndexScan"
				bestIndex = idx
			}
		}
	}

	// Build the iterator chain for the chosen plan
	var root Iterator
	indexName := ""

	switch bestPlanName {
	case "IndexSeek":
		root = buildIndexSeekChain(params, bestIndex, needFilter, needSort)
		indexName = bestIndex.Info.Name
	case "IndexScan":
		root = buildIndexScanChain(params, bestIndex, needFilter)
		indexName = bestIndex.Info.Name
	default: // "FullScan"
		root = buildFullScanChain(params, needFilter, needSort)
	}

	// Apply limit/offset
	if params.Limit > 0 || params.Offset > 0 {
		offset := params.Offset
		if fsi, ok := root.(*FullScanIter); ok && fsi.Offset > 0 {
			offset = 0 // FullScanIter handles offset via cursor-level batch skip
		}
		root = &LimitIter{
			Source: root,
			Limit:  params.Limit,
			Offset: offset,
		}
	}

	// Sort candidates by cost ascending (skip when not collecting explain)
	if collectExplain {
		slices.SortFunc(candidates, compareCandidates)
	}

	plan := &Plan{
		Root:      root,
		Name:      bestPlanName,
		Cost:      bestCost,
		IndexName: indexName,
		Ordered:   bestIndex != nil && indexName != "" && bestIndex.Ordered,
		Explain: ExplainInfo{
			TotalDocs:   params.TotalDocs,
			Selectivity: pTotal,
			Candidates:  candidates,
			ChosenIndex: indexName,
		},
	}

	// Wire plan reference into FilterIter/FetchIter instances for doc value caching
	setPlanRef(root, plan)

	return plan
}

// buildVectorPlan builds the iterator chain for a $knn query:
//
//	VectorIter(ef) -> [FilterIter(residual)] -> LimitIter{Limit:K} -> [SortIter] -> [LimitIter{Offset,Limit}]
//
// The ANN search is the only source. The semantics are filter → cut-to-k →
// sort → page: the residual filter (everything except the $knn clause —
// including any _distance threshold and additional field predicates) runs over
// the _distance-decorated candidates in the source's (distance, docId) order,
// the k-cut then bounds the denoted set to the K nearest survivors, and only
// that set is sorted and paginated. The k-cut sits BEFORE the user sort by
// design — "k selects, Sort orders, Limit paginates" — so the same K documents
// are denoted regardless of presentation order, on every verb.
//
// (LimitIter is not an offsetSkipper, so no pushed-down skip can corrupt the
// k-cut; Count's LimitIter.CountDistinct fast path computes correctly over the
// stacked shape.)
func buildVectorPlan(params *PlanParams) *Plan {
	dataCS := &CursorSource{Ctx: params.Ctx, Tx: params.Tx, Ns: params.DataNs}
	source := &VectorIter{
		Spec: params.Vector,
		Data: dataCS,
		Buf:  params.Buf,
	}
	return buildSearchPlan(params, dataCS, source, params.Vector.K, "KnnSearch", params.Vector.IndexName)
}

// buildFtsPlan builds the iterator chain for a full-text query:
//
//	FtsIter -> [FilterIter(residual)] -> [SortIter] -> [LimitIter]
//
// The BM25 search is the only source. The residual filter (everything except the
// $text clause) and the sort run as ordinary downstream stages over the
// _score-decorated candidate documents. With no sort (or a relevance/textScore
// sort, which the caller maps to nil), the FtsIter's Ordered score-descending
// stream flows straight to LimitIter — no SortIter. An explicit sort on a real
// field inserts a SortIter that re-orders the candidates.
func buildFtsPlan(params *PlanParams) *Plan {
	dataCS := &CursorSource{Ctx: params.Ctx, Tx: params.Tx, Ns: params.DataNs}
	source := &FtsIter{
		Spec:     params.Fts,
		Data:     dataCS,
		Buf:      params.Buf,
		IDBounds: params.IDBounds,
	}
	return buildSearchPlan(params, dataCS, source, 0, "FtsSearch", params.Fts.IndexName)
}

// buildSearchPlan assembles the shared downstream chain of the search-source
// plans (vector/fts):
//
//	source -> [FilterIter(residual)] -> [LimitIter{Limit:kLimit}] -> [SortIter] -> [LimitIter{Offset,Limit}]
//
// kLimit > 0 inserts the vector k-cut between the residual filter and the user
// sort; fts passes 0 (no cut — FtsIter's stream is already score-ordered).
func buildSearchPlan(params *PlanParams, dataCS *CursorSource, source Iterator, kLimit int, name, indexName string) *Plan {
	root := source
	if params.Filter != nil && !isAllFilter(params.Filter) {
		root = &FilterIter{Source: root, Data: dataCS, Filter: params.Filter, Buf: params.Buf}
	}
	if kLimit > 0 {
		root = &LimitIter{Source: root, Limit: kLimit}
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

	plan := &Plan{Root: root, Name: name, IndexName: indexName}
	setPlanRef(root, plan)
	return plan
}

// computeFullScanCost computes the cost for a full collection scan.
// For collections above the sequential-read threshold, cursor reads are cheaper
// than random B-tree point lookups, so we use CostScanDoc instead of CostDocFetch.
// For small collections, B-tree depth is shallow and both access patterns
// have similar cost, so we use CostDocFetch.
// When idBoundsSeek is true, the scan does random point lookups (not sequential),
// so CostDocFetch is used regardless of collection size.
func computeFullScanCost(totalDocs, estimatedYield float64, needSort, idBoundsSeek bool, topK float64) float64 {
	perDocCost := CostDocFetch
	if totalDocs > 500 && !idBoundsSeek {
		perDocCost = CostScanDoc
	}
	cost := (totalDocs * perDocCost) + (totalDocs * CostFilter)
	if needSort {
		// A full-scan sort must materialize the filtered rows into a slice before
		// it can order them: a linear Go allocation/GC cost the n*log2(n) swap term
		// alone understates. Charging it here lets an order-providing index scan win
		// for selective or LIMIT-capped queries, while the index scan's own
		// per-row fetch cost still protects the poorly-selective case.
		cost += inMemorySortCost(estimatedYield, topK)
	}
	return cost
}

// indexFetchCost returns the per-doc cost for random B-tree point lookups.
// Random lookups cost more than sequential reads, but internal B-tree nodes
// are typically cached, so the penalty is moderate regardless of collection size.
func indexFetchCost(totalDocs float64) float64 {
	return CostDocFetch
}

// sortCost computes the sort cost using n*log2(n)*CostSortSwap.
func sortCost(n float64) float64 {
	if n <= 1 {
		return 0
	}
	return n * math.Log2(n) * CostSortSwap
}

// boundedSortCost prices an in-memory sort of n rows: n·log2(n) swaps, or
// n·log2(topK+1) when a LIMIT keeps only the top topK rows in a heap
// (SortIter's bounded heap, sortTopK) — each row then costs one insert into
// a heap that never grows past topK, a fraction of a fetch, where the full
// sort charged about a fetch per row.
func boundedSortCost(n, topK float64) float64 {
	if topK > 0 && topK < n {
		return n * math.Log2(topK+1) * CostSortSwap
	}
	return sortCost(n)
}

// sortKept is the number of rows an in-memory sort of n rows holds: all of
// them, or the heap's topK under a LIMIT.
func sortKept(n, topK float64) float64 {
	if topK > 0 && topK < n {
		return topK
	}
	return n
}

// inMemorySortCost is boundedSortCost plus the materialization of the rows
// the sort keeps (CostMaterialize).
func inMemorySortCost(n, topK float64) float64 {
	return boundedSortCost(n, topK) + sortKept(n, topK)*CostMaterialize
}

// groupSortCost prices the group-wise sort of n rows that reach it in groups
// of g: every group is an in-memory sort of its own, bounded by the LIMIT's
// heap as the whole sort is, and one group is held at a time.
func groupSortCost(n, g, topK float64) float64 {
	n = max(n, 1)
	g = min(max(g, 1), n)
	return n/g*boundedSortCost(g, topK) + sortKept(g, topK)*CostMaterialize
}

// dropCustomSortMatches clears every candidate's partial sort match under a
// sorter that is not a standard one (StandardSort): a custom sorter's key
// is its own, so its rows are sorted whole, as before. The query layer
// drops such a match when it builds the candidate; this covers candidates
// built elsewhere. An exact match is not this function's: it is read in
// index order, as it was.
func dropCustomSortMatches(params *PlanParams) {
	checked, standard := false, false
	for i := range params.Indexes {
		idx := &params.Indexes[i]
		if !idx.PartialSort {
			continue
		}
		if !checked {
			checked, standard = true, params.Sorter != nil && StandardSort(params.Sorter)
		}
		if !standard {
			idx.PartialSort, idx.SortMatched = false, 0
		}
	}
}

// groupScan estimates how the scan of a candidate that orders part of the
// sort runs under the group-wise sort above it. The scan covers pop entries.
// With need > 0 a LIMIT ends it: need is the entries it reads for the
// limit's rows, and rows the entries it has read when the groups it
// finished hold them, the first entry of the next group included: the scan
// ends there (GroupStop). With need <= 0 it reads all of pop. group is the
// entries in one of the groups it sorts, fan the entries the need counts
// per document.
//
// Group sizes come from what is known exactly (a unique full key is one
// entry, one point bound that pins the grouping fields one group), else
// from the sketch (GroupProfile), else from SQLite's defaults for an index
// without statistics (sqlite3DefaultRowEst: 10 rows for the first column,
// one fewer per column down to 5). A LIMIT reads the groups at the scan's
// entry side, not average ones: a field most documents lack sorts those
// documents first ascending, and the limit's rows then cost that whole
// group, while a few rare values before a heavy one cost it as well. So the
// entry that holds the limit's last row is located on the index tree, and
// the group it falls in is sized there (groupStat.read). A need the probe
// follows only part of the way, to entryWalk or the end of its budget, is
// located that far and the rest priced from the sketch: whole groups of the
// mean size without the fullest bucket, which the scan either has met or
// meets, if it lies anywhere among the other entries with equal chance,
// within the entries it still reads with probability rest-of-need / other
// entries. A need that runs into bounds the probe did not read prices the
// whole range.
func groupScan(params *PlanParams, idx *CBOIndex, need, pop, fan float64) (rows, group float64) {
	pop = max(pop, 1)
	groupEnd := idx.SortMatchStart + idx.sortGroupFields()
	whole := func(g float64) (float64, float64) {
		g = min(max(g, 1), pop)
		if need <= 0 {
			return pop, g
		}
		return min(math.Ceil(need/g)*g+1+orderedLeadIn(params, idx), pop), g
	}
	// A unique full key is one entry. The need counts rows, and a LIMIT's
	// are that many entries only where the index holds one per document: a
	// document's array is one row and an entry per element.
	unique := idx.Info.Unique && groupEnd >= len(idx.Info.FieldNames)
	unknown := max(float64(11-groupEnd), 5)
	if unique {
		unknown = 1
	}
	switch {
	case unique && (need <= 0 || idx.ScalarProven):
		return whole(1)
	case len(idx.Bounds) == 1 && idx.PointLookup && idx.BoundFields >= groupEnd:
		return whole(pop)
	case idx.Sketch == nil:
		return whole(unknown)
	}
	st := params.groupStat(idx, min(groupEnd, idx.Sketch.NumLevels())-1)
	if !st.profiled {
		return whole(unknown)
	}
	prof := &st.prof
	if need <= 0 {
		return whole(prof.Mean)
	}
	m := st.read(params, idx, groupEnd, need, fan)
	// The range holds what the probe met of it, whatever it was rated at.
	pop = max(pop, m.seen)
	switch {
	case !m.measured:
		return whole(prof.Mean)
	case m.ended:
		return min(m.entries, pop), min(max(m.group, 1), pop)
	case m.open:
		return pop, min(max(prof.Mean, 1), pop)
	case m.rest <= 0:
		// What was counted on the tree holds the need.
		return min(m.entries+1, pop), min(max(m.group, 1), pop)
	}
	// The scan may read on behind the located group: the sketch's upper
	// bound on that group does not show that it ends the scan. Whole mean
	// groups are then priced for what the need holds beyond the group at
	// its largest, and the fullest bucket by its chance over all of the
	// need that was not counted.
	mean := max(prof.RestMean, 1)
	rows = m.entries + math.Ceil(m.tail/mean)*mean + 1
	if others := prof.Entries - prof.Max; !m.fullest && others > 0 {
		// No group of the range is larger than the range.
		rows += min(m.rest/others, 1) * min(prof.Max, pop)
	}
	return min(rows, pop), min(max(m.group, mean), pop)
}

const (
	// entryWalk is the most entries a LIMIT's last row is located over, and
	// groupCount the most entries of a group that are counted.
	entryWalk  = 1024
	groupCount = 1024
	// probeBounds is the most bounds of a scan, in scan order, that are
	// read for it: a long $in costs that many descents at most.
	probeBounds = 8
	// probeLeaves is what one probe may read, in leaves: those its cursor
	// leaves and the keys it reads, a leaf per leafBytes of them. A key that
	// spills from its leaf is read with its overflow pages, so the keys
	// count by their length, and one longer than a leaf ends the probe.
	probeLeaves = 64
	leafBytes   = 4096
	// gallop is the first step of a probe's walk, and gallopGrow the factor
	// the next ones grow by: most bounds and groups end within a few entries.
	gallop     = 4
	gallopGrow = 4
	// stretchWalk is the most entries an ordered candidate's lead-in is
	// counted over, within the probe's budget.
	stretchWalk = 1 << 20
	// firstHead is what a probe keeps of the first key of its scan, to tell
	// whether the group it locates is the one the scan began with.
	firstHead = 4096
)

// probeBudget is the context of a probe's cursor. It ends the cursor once
// the probe has read what it may: the btree polls a cursor's context once
// per leaf it leaves, Err counts the polls, and the probe takes the keys it
// reads off the same count (groupProbe.key). The plan's context ends the
// cursor as it ends any other, and its error is kept: the plan ends with it
// (Plan.CtxErr).
type probeBudget struct {
	context.Context
	left  int   // bytes
	grace int   // leaves the cursor may leave once nothing is left
	ended error // the context's error, once met
}

var errProbeBudget = errors.New("qplanner: probe out of budget")

// ctxErr polls the plan's context.
func (b *probeBudget) ctxErr() error {
	if b.ended == nil {
		b.ended = b.Context.Err()
	}
	return b.ended
}

func (b *probeBudget) Err() error {
	if err := b.ctxErr(); err != nil {
		return err
	}
	if b.left <= 0 {
		if b.grace > 0 {
			b.grace--
			return nil
		}
		return errProbeBudget
	}
	b.left -= leafBytes
	return nil
}

// groupProbe reads an index tree for locateGroupEnd: one cursor within one
// budget. Every key it reads is taken off the budget, so a long one ends it.
// Out of budget it reads no more, and what it is asked for is answered from
// what it has seen. A seek's own comparisons are the btree's and are not
// counted: the probe seeks once per bound it enters and once per piece of a
// group that lies in another bound than the entry it locates, and a walk
// that runs past the tree's first or last entry seeks back onto it, once
// per step it halves there.
type groupProbe struct {
	src    CursorSource
	budget probeBudget
	cur    *btree.Cursor
	// Scratch for keys of the usual length, in the probe's one allocation:
	// the entry located, the span of its group, and the key a count walks
	// with.
	atBuf   [96]byte
	spanBuf [192]byte
	walkBuf [96]byte
	// cut says the key read last is the part of it its leaf holds.
	cut bool
}

func (p *groupProbe) spent() bool { return p.budget.left <= 0 }

// key reads the key the cursor stands on, off the budget. A key longer than
// a leaf takes all of it, and is read as far as its leaf holds it (cut): the
// rest lies in overflow pages, which every seek that compares the key reads.
func (p *groupProbe) key() ([]byte, error) {
	k, size, err := p.cur.KeyLocal()
	if err != nil {
		return nil, err
	}
	if p.cut = size > leafBytes; p.cut {
		p.budget.left = 0
		return k, nil
	}
	if p.budget.left -= size; len(k) < size {
		k, err = p.cur.Key()
	}
	return k, err
}

// enter stands the cursor on the first entry of the bound in scan order, of
// the whole tree for no bound, as IndexIter enters it, and returns that
// entry's key: nil when the bound holds no entry. A probe out of budget, or
// one whose context has ended, enters nothing. One that the key its seek
// lands on spends still takes the step onto the bound's entry.
func (p *groupProbe) enter(b query.Bounds, reverse bool) (k []byte, err error) {
	if err = p.budget.ctxErr(); err != nil {
		return nil, err
	}
	if p.spent() {
		return nil, errProbeBudget
	}
	p.budget.grace = 1
	defer func() { p.budget.grace = 0 }()
	var lo, hi []byte
	loIncl, hiIncl := true, true
	if len(b) > 0 {
		lo, loIncl, hi, hiIncl = b[0].Start, b[0].StartInclude, b[0].End, b[0].EndInclude
	}
	switch {
	case reverse && len(hi) > 0:
		// Seek finds the first entry at or behind the end: the bound's last
		// entry is that one, or the one before it.
		if err = p.cur.Seek(hi); err != nil {
			return nil, err
		}
		if !p.cur.Valid() {
			err = p.cur.Last()
			break
		}
		if k, err = p.key(); err != nil {
			return nil, err
		}
		// A key read in part is longer than the end it was sought with
		// shows: it lies behind it.
		if c := bytes.Compare(k, hi); p.cut || c > 0 || (c == 0 && !hiIncl) {
			k, err = nil, p.cur.Previous()
		}
	case reverse:
		err = p.cur.Last()
	case len(lo) > 0:
		if err = p.cur.Seek(lo); err != nil || !p.cur.Valid() {
			return nil, err
		}
		if k, err = p.key(); err != nil {
			return nil, err
		}
		if !loIncl && bytes.Equal(k, lo) {
			k, err = nil, p.cur.Next()
		}
	default:
		err = p.cur.First()
	}
	if err != nil || !p.cur.Valid() {
		return nil, err
	}
	if k == nil {
		if k, err = p.key(); err != nil {
			return nil, err
		}
	}
	if len(b) > 0 && !p.within(b, k) {
		return nil, nil
	}
	return k, nil
}

// within reports whether the bounds hold the entry whose key the probe read
// last, k. Of a key read in part only its beginning is known: where that is
// the beginning of an edge as well, the key lies at that edge as far as the
// probe sees, and the entry is taken for held, as the seek that compared the
// whole key left the cursor on it.
func (p *groupProbe) within(b query.Bounds, k []byte) bool {
	if !p.cut {
		return b.Contains(k)
	}
	return cutWithin(b, k)
}

func cutWithin(b query.Bounds, k []byte) bool {
	for i := range b {
		if lo := b[i].Start; len(lo) > 0 && !bytes.HasPrefix(lo, k) && bytes.Compare(k, lo) < 0 {
			continue
		}
		if hi := b[i].End; len(hi) > 0 && !bytes.HasPrefix(hi, k) && bytes.Compare(k, hi) > 0 {
			continue
		}
		return true
	}
	return false
}

// advance moves the cursor on from the entry it stands on, whose key is
// start, by up to n entries, back against the key order, while the entries
// lie inside. It returns how many entries it moved, the key of the entry
// that far on, copied into buf, and ended: no entry inside follows that
// one. inside holds for a run of entries from start and for none behind the
// run. pos is the offset from start the cursor is left on, -1 when it left
// the tree or the move failed: after moved == n it stands on that entry.
//
// The cursor skips ahead a leaf at a time and reads the key it lands on,
// in steps that grow from gallop; the step that leaves the run is halved
// until the run's last entry is found. A probe out of budget stops at the
// furthest entry it has seen inside: moved < n and ended is false.
func (p *groupProbe) advance(start []byte, n int, back bool, inside func([]byte) bool, buf []byte) (moved int, key []byte, ended bool, pos int, err error) {
	key = append(buf[:0], start...)
	lo, hi := 0, -1 // the furthest offset seen inside; the nearest seen outside, once one is
	for lo < n && hi != lo+1 {
		if p.spent() {
			err = errProbeBudget
			break
		}
		target := lo + (hi-lo)/2
		if hi < 0 {
			target = min(n, max(gallopGrow*lo, gallop))
		}
		if pos < 0 {
			// Back onto the entry at lo: keys are distinct.
			if err = p.cur.Seek(key); err != nil {
				break
			}
			pos = lo
		}
		if d := target - pos; (d > 0) != back {
			err = p.cur.Skip(max(d, -d))
		} else {
			err = p.cur.SkipBackward(max(d, -d))
		}
		if err != nil {
			break
		}
		pos = -1
		in := false
		if p.cur.Valid() {
			var k []byte
			if k, err = p.key(); err != nil {
				break
			}
			if pos, in = target, inside(k); in {
				key = append(key[:0], k...)
			}
		}
		if in {
			lo = target
		} else {
			hi = target
		}
	}
	if errors.Is(err, errProbeBudget) {
		return lo, key, false, -1, nil
	}
	if err != nil {
		return 0, nil, false, -1, err
	}
	return lo, key, hi == lo+1, pos, nil
}

// rewind puts the cursor back on the entry an advance started from, whose
// key is start: pos entries against that advance's direction, or by a seek
// when it left the tree.
func (p *groupProbe) rewind(start []byte, pos int, back bool) error {
	switch {
	case pos < 0:
		return p.cur.Seek(start)
	case pos == 0:
		return nil
	case back:
		return p.cur.Skip(pos)
	}
	return p.cur.SkipBackward(pos)
}

// spanCount counts the entries of the tree between lo and hi, each edge
// included as told, up to groupCount. more says the span holds more than
// were counted: it is longer, or the probe is out of budget.
func (p *groupProbe) spanCount(lo []byte, loIncl bool, hi []byte, hiIncl bool) (n int, more bool, err error) {
	if p.spent() {
		return 0, true, nil
	}
	inside := func(k []byte) bool {
		c := bytes.Compare(k, hi)
		return c < 0 || (c == 0 && hiIncl)
	}
	var k []byte
	if err = p.cur.Seek(lo); err == nil && p.cur.Valid() {
		if k, err = p.key(); err == nil && !loIncl && bytes.Equal(k, lo) {
			k = nil
			if err = p.cur.Next(); err == nil && p.cur.Valid() {
				k, err = p.key()
			}
		}
	}
	switch {
	case errors.Is(err, errProbeBudget):
		return 0, true, nil
	case err != nil || k == nil || !inside(k):
		return 0, false, err
	case p.spent():
		return 1, true, nil
	}
	// One entry past groupCount tells a span of that many from a longer one.
	moved, _, ended, _, err := p.advance(k, groupCount, false, inside, p.walkBuf[:0])
	if err != nil {
		return 0, false, err
	}
	return min(moved+1, groupCount), !ended, nil
}

// groupStat is what groupScan reads for one candidate: the profile of the
// level its groups are counted at, and where its scan stops for a need.
// Memoized for the plan (PlanParams.groupStat): the seek, the scan and the
// $text probe scan of one index mostly ask for the same need.
type groupStat struct {
	idx       *CBOIndex
	profiled  bool // prof is set: the level has statistics
	prof      GroupProfile
	located   bool // loc answers need and fan
	need, fan float64
	loc       groupRead
}

// groupRead is where a group-wise scan stops for a LIMIT, as located on the
// index tree.
type groupRead struct {
	measured bool    // false without a read tx or the index's tree, and on a read error
	ended    bool    // the scan's range holds no more than entries
	open     bool    // the need runs on where the probe cannot follow it: bounds it did not read, rows that stopped coming
	fullest  bool    // the last group falls in the level's fullest bucket
	entries  float64 // read through the end of the group of the entry located, at the sketch's upper bound where the group was too long to count
	rest     float64 // of the need, what was not counted on the tree; none when <= 0
	tail     float64 // of the need, what lies behind that group at its smallest
	group    float64 // the entries of that group
	seen     float64 // entries of the scan's range the probe met: the range holds that many
}

// groupStat returns the candidate's memoized group statistics, reading the
// profile on first use.
func (p *PlanParams) groupStat(idx *CBOIndex, level int) *groupStat {
	for i := range p.groupStats {
		if p.groupStats[i].idx == idx {
			return &p.groupStats[i]
		}
	}
	p.groupStats = append(p.groupStats, groupStat{idx: idx})
	st := &p.groupStats[len(p.groupStats)-1]
	st.prof, st.profiled = idx.Sketch.GroupProfile(level)
	return st
}

// read locates where the candidate's scan stops for need, once per need.
func (st *groupStat) read(params *PlanParams, idx *CBOIndex, groupEnd int, need, fan float64) groupRead {
	if !st.located || st.need != need || st.fan != fan {
		st.located, st.need, st.fan = true, need, fan
		st.loc = locateGroupEnd(params, idx, &st.prof, groupEnd, need, fan)
	}
	return st.loc
}

// manyRows stands for a need past counting: no probe walks that far.
const manyRows = 1 << 30

// wholeRows rounds a need up to whole rows, less what a need picks up when
// it is scaled by a ratio and back.
func wholeRows(need float64) int {
	if !(need < manyRows) {
		return manyRows
	}
	return max(int(math.Ceil(need-need*1e-9)), 1)
}

// arrayKey reports whether the key's first value is an array: a whole
// array's entry, or that of an element that is an array itself.
func arrayKey(key []byte) bool {
	return len(key) > 0 && (key[0] == byte(anyenc.TypeArray) || key[0] == ^byte(anyenc.TypeArray))
}

// elementKey reports whether an entry whose value is an array is surely an
// element's, not a whole array's: its first element sorts before the array
// itself in the scan's direction. Were the entry a whole array's, that
// element's own entry would lie before it, and the scan would have met the
// document there. An array's first element sorts before the array when it is
// null, a number, a string or a boolean, or an empty array, and behind it
// when it is of a type behind arrays; when it is an array itself, as its own
// first element does.
func elementKey(key []byte, reverse bool) bool {
	if len(key) < 2 {
		return false
	}
	inverted := key[0] == ^byte(anyenc.TypeArray)
	tag := byte(anyenc.TypeArray)
	for _, b := range key[1:] {
		if inverted {
			b = ^b
		}
		if tag = b; tag != byte(anyenc.TypeArray) {
			break
		}
	}
	if reverse == inverted {
		return tag < byte(anyenc.TypeArray)
	}
	return tag > byte(anyenc.TypeArray) && tag <= byte(anyenc.TypeDateTime)
}

// probeRows tells the rows among the index entries a probe walks, as the
// scan's dedup does: an entry of a document that holds several is a row only
// when it is the first of its document. On a single-field index
// (CanonicalKeyDedupIter) the first of its elements' entries is, so an entry
// whose value is an array is a row only where it is surely an element's
// (elementKey): otherwise it may be a whole array's, for which an element's
// stands. Document ids are told apart by a hash: two that collide count
// once.
type probeRows struct {
	want int // the rows looked for: the table starts at twice as many slots
	seed maphash.Seed
	seen []uint64 // open addressing, at most half full; a zero slot is free
	ids  int
}

func (r *probeRows) row(key []byte, fields int, multiKey, reverse bool) bool {
	if !multiKey {
		return true
	}
	if fields == 1 && arrayKey(key) && !elementKey(key, reverse) {
		return false
	}
	if r.seen == nil {
		r.seed, r.seen = maphash.MakeSeed(), make([]uint64, 2<<bits.Len(uint(min(max(r.want, 1), entryWalk)-1)))
	}
	if !r.add(maphash.Bytes(r.seed, extractDocId(key, fields)) | 1) {
		return false
	}
	// A walk meets more documents than the rows it looks for where they
	// count for part of a row: the table grows with them.
	if r.ids++; 2*r.ids > len(r.seen) {
		old := r.seen
		r.seen = make([]uint64, 2*len(old))
		for _, h := range old {
			if h != 0 {
				r.add(h)
			}
		}
	}
	return true
}

// add keeps the id's hash, and reports whether it is new.
func (r *probeRows) add(h uint64) bool {
	for i := h; ; i++ {
		switch slot := &r.seen[i&uint64(len(r.seen)-1)]; *slot {
		case 0:
			*slot = h
			return true
		case h:
			return false
		}
	}
}

// probeBoundsOf returns the bounds of a scan of the candidate as its chain
// walks them (buildIndexScanChain pads them for the key suffix and the tail
// field's direction), on a copy: the candidate keeps its own until it is
// chosen. Of more than probeBounds bounds the first in scan order are
// returned.
func probeBoundsOf(idx *CBOIndex, of query.Bounds, reverse bool) query.Bounds {
	if len(of) > probeBounds {
		if reverse {
			of = of[len(of)-probeBounds:]
		} else {
			of = of[:probeBounds]
		}
	}
	return scanBoundsOf(idx, of)
}

// scanBoundsOf pads a copy of the bounds as a chain of the candidate pads
// the bounds it walks.
func scanBoundsOf(idx *CBOIndex, of query.Bounds) query.Bounds {
	if len(of) == 0 {
		return nil
	}
	probe := *idx
	probe.Bounds = make(query.Bounds, len(of))
	for i, b := range of {
		// Clipped, not copied: a pad then reallocates the endpoint it
		// extends, the ends of a list of points into one buffer
		// (PadInclusiveEnds), and writes into none the candidate holds.
		b.Start, b.End = b.Start[:len(b.Start):len(b.Start)], b.End[:len(b.End):len(b.End)]
		// An endpoint longer than a leaf is left as it is, marked as an
		// edge the pads pass over: a pad would copy it whole, and the keys
		// at it are longer than a leaf too, read in part and compared by
		// their beginning (cutWithin).
		if len(b.Start) > leafBytes {
			b.StartInclude = true
			b = b.WithTypeEdges(true, b.EndIsTypeEdge())
		}
		if len(b.End) > leafBytes {
			b.EndInclude = false
			b = b.WithTypeEdges(b.StartIsTypeEdge(), true)
		}
		probe.Bounds[i] = b
	}
	probe.Bounds = AdjustBoundsForNonUnique(probe.Bounds)
	finalizeIndexBounds(&probe)
	return probe.Bounds
}

// leadInMatch returns, for an ordered candidate, the bounds that hold the
// entries of its filter's conjuncts on the field together (the tight
// channel), as a scan meets them. A scalar entry outside them fails a
// conjunct, so none the scan reads before the first of them is a row
// (orderedLeadIn), and a document with an entry inside them passes every
// one. ok is false for a primary candidate.
func leadInMatch(params *PlanParams, idx *CBOIndex) (match query.Bounds, ok bool) {
	if !idx.Ordered || params.FieldBounds == nil || len(idx.Info.FieldNames) == 0 {
		return nil, false
	}
	m := params.leadIn(idx)
	if !m.matched {
		m.matched = true
		if own, _, found := params.FieldBounds.LookupTight(idx.Info.FieldNames[0]); found && len(own) > 0 {
			single := *idx
			single.BoundFields = 1
			// Sorted, for a search of a long list of points.
			m.match = MergeOverlappingBounds(scanBoundsOf(&single, ComputeSingleFieldBounds(idx.Info, own)))
		}
	}
	return m.match, len(m.match) > 0
}

// leadIn is what a plan has read of an ordered candidate's lead-in, once:
// its rate (orderedLeadIn) and the bounds its rows lie in (leadInMatch).
// Both read the field's seek pick, which a long $in makes long.
type leadIn struct {
	idx     *CBOIndex
	rated   bool
	rate    float64
	matched bool
	match   query.Bounds
}

func (p *PlanParams) leadIn(idx *CBOIndex) *leadIn {
	for i := range p.leadIns {
		if p.leadIns[i].idx == idx {
			return &p.leadIns[i]
		}
	}
	p.leadIns = append(p.leadIns, leadIn{idx: idx})
	return &p.leadIns[len(p.leadIns)-1]
}

// pickedRows scales the rows an ordered candidate's scan needs, counted over
// its whole range, to the rows its filter's own bounds on the field hold:
// the probe tells those apart (leadInMatch), and the rest of the filter
// passes of them what it passes of the rows the primary candidate seeks.
// The bounds are rated as the plan's selectivity rates them: the primary's
// seek, or the conjuncts together where they were measured. outside is
// what a document of the range counts for on that scale where the probe
// cannot tell, the share of the range's documents the bounds hold: a scan
// that meets only such documents is then located where it is without the
// bounds.
func pickedRows(params *PlanParams, idx *CBOIndex, rows float64) (picked, outside float64) {
	total := float64(max(params.TotalDocs, 1))
	own := selectivityForIndex(idx, total)
	for i := range params.Indexes {
		primary := &params.Indexes[i]
		if primary.Info != idx.Info || primary.Ordered {
			continue
		}
		sel := selectivityForIndex(primary, total)
		if !primary.PointLookup && primary.BoundFields == 1 && primary.rangeSelTight > 0 {
			sel = min(sel, max(rangeDocs(primary, primary.rangeSelTight, total)/total, 0.0001))
		}
		if sel < own {
			return max(rows*sel/own, float64(params.Limit+params.Offset)), sel / own
		}
		break
	}
	return rows, 1
}

// leadInEdge returns the bound of a scan of one bound, or of none, from the
// first entry the match can hold: the scan's own bound, entered at the
// match's near edge. ok is false when the match is open on that side.
func leadInEdge(scan, match query.Bounds, reverse bool) (from query.Bounds, ok bool) {
	if len(scan) > 1 || len(match) == 0 {
		return nil, false
	}
	var b query.Bound
	if len(scan) == 1 {
		b = scan[0]
	}
	edge := match[0]
	for _, m := range match[1:] {
		if (reverse && bytes.Compare(m.End, edge.End) > 0) || (!reverse && bytes.Compare(m.Start, edge.Start) < 0) {
			edge = m
		}
	}
	if reverse {
		if len(edge.End) == 0 {
			return nil, false
		}
		b.End, b.EndInclude = edge.End, edge.EndInclude
	} else {
		if len(edge.Start) == 0 {
			return nil, false
		}
		b.Start, b.StartInclude = edge.Start, edge.StartInclude
	}
	return query.Bounds{b}, true
}

// locateGroupEnd finds, on the index tree, the entries a group-wise scan of
// the candidate reads for need: all of them through the end of the group
// that holds the need-th. groupEnd is the leading index fields that make a
// group, fan the entries the need counts per document.
//
// The scan is replayed over the bounds its chain walks (probeBoundsOf): the
// first probeBounds of them in scan order, a need capped at entryWalk, and
// within the probe's budget (probeBudget).
//
// Over an index proven to hold one entry per document the need-th entry is
// the need-th row: from a bound's first entry the cursor skips to it
// (advance), and a bound that holds fewer is counted and the next one
// entered, as the scan enters it. Otherwise the entries are read one by one
// and the rows among them counted (probeRows), need/fan of them: a document
// with a long array fills the scan's first entries with one row. An ordered
// candidate walks a stretch before the first entry its filter's own bounds
// hold (orderedLeadIn): no scalar entry of it is a row, and a walk that
// ends inside it starts again at that entry, behind the stretch as counted
// back from there. A walk that reaches entryWalk short of its rows prices the rest
// at the entries a row took, over the whole walk or over its later half,
// whichever took more, and as the whole range when it met no row, or none
// in its later half.
//
// The group of the entry found there is read to its end: its entries
// continue the leading fields with a type tag or a docId byte (0x01..0xFE),
// so the fields followed by 0x01 and by 0xFF enclose them, and a string
// that continues the last field with a NUL lies outside. What that span
// holds on either side of the entry, within its bound, is counted from the
// entry itself; in the bounds after it and before it while they cut the
// same group, by a seek each (spanCount). A piece too long to count is
// sized by the sketch: the count of the bucket its prefix falls in is its
// entries and those of the values that share the bucket, so it bounds the
// piece from above, whatever the keys weigh in the tree. The prefix is the
// bound's own where the bounds are points that pin fields behind the
// group's (the group then holds entries they exclude), the group's
// otherwise. Where the probe could not count the group's entries before the
// one located, it knows them between none and all the scan read: the group
// is sized with the former, and the need behind it with the latter.
//
// A walk that ends short of the need, at entryWalk or out of budget, is
// located where it ended, and the rest of the need is left to the sketch
// (groupScan).
func locateGroupEnd(params *PlanParams, idx *CBOIndex, prof *GroupProfile, groupEnd int, need, fan float64) groupRead {
	if params.Tx == nil || idx.Ns == nil || params.ctxErr != nil {
		return groupRead{}
	}
	reverse := shouldReverse(params.sortFields(), idx)
	bounds := probeBoundsOf(idx, idx.Bounds, reverse)
	n := max(len(bounds), 1)
	// The scan's range ends with the bounds read only when they are all of
	// its bounds.
	all := len(idx.Bounds) <= probeBounds
	// The i-th bound in scan order; nil when the scan has none.
	scanBound := func(i int) query.Bounds {
		if len(bounds) == 0 {
			return nil
		}
		if reverse {
			i = len(bounds) - 1 - i
		}
		return bounds[i : i+1]
	}

	ctx := params.Ctx
	if ctx == nil {
		ctx = context.Background()
	}
	p := &groupProbe{budget: probeBudget{Context: ctx, left: probeLeaves * leafBytes}}
	p.src = CursorSource{Ctx: &p.budget, Tx: params.Tx, Ns: idx.Ns}
	p.cur = p.src.NewCursor()
	defer func() {
		p.cur.Close()
		if p.budget.ended != nil {
			params.ctxErr = p.budget.ended
		}
	}()

	var firstBuf [96]byte
	var key, first []byte   // the entry located, and the head of the scan's first
	found := -1             // the bound, in scan order, that holds key
	walked, inBound := 0, 0 // entries the scan reads up to key, itself included: in all, and in that bound
	skipped, met := 0.0, 0  // entries the scan reads before the walk's first: at their estimate, and those the probe met
	short := 0.0            // entries of the need behind key
	onKey := false          // the cursor stands on key
	var fail error
	if idx.ScalarProven && !idx.Ordered {
		left := min(wholeRows(need), entryWalk) // entries up to the one looked for, itself included
		var last []byte                         // the last entry of the bound read last, when it held fewer than were left
		lastBound, lastIn := -1, 0
		for i := 0; i < n && found < 0 && fail == nil; i++ {
			b := scanBound(i)
			k, err := p.enter(b, reverse)
			if err != nil || k == nil {
				fail = err
				continue
			}
			if first == nil {
				first = append(firstBuf[:0], k[:min(len(k), firstHead)]...)
			}
			if p.spent() {
				// Located here: the cursor moves no further, so the key
				// stays its own.
				key, found, inBound = k, i, 1
				walked++
				break
			}
			inside := func(k []byte) bool { return len(b) == 0 || p.within(b, k) }
			moved, at, ended, _, err := p.advance(k, left-1, reverse, inside, p.atBuf[:0])
			switch {
			case err != nil:
				fail = err
			case ended && moved < left-1:
				// The bound holds fewer entries than are left: the scan
				// reads them all and goes on.
				walked += moved + 1
				left -= moved + 1
				last, lastBound, lastIn = at, i, moved+1
			default:
				// The entry looked for, or the furthest the budget reads.
				key, found, inBound = at, i, moved+1
				walked += moved + 1
				onKey = moved == left-1
			}
		}
		if key == nil && last != nil && errors.Is(fail, errProbeBudget) {
			// Out of budget between two bounds: located at the last entry
			// of the one before.
			key, found, inBound = last, lastBound, lastIn
		}
		short = float64(wholeRows(need) - walked)
	} else {
		// Rows are counted over the entries of the bounds read, in scan
		// order. An ordered candidate's are told by its filter's own bounds
		// on the field (leadInMatch). A scalar entry outside them, before
		// their first entry or between two of their points, is no row. A
		// document of several entries met outside them may pass through
		// another of its entries, which the key does not show: it counts
		// for the share of the range's documents the filter holds, as the
		// need counts every document of the range without the probe.
		want := wholeRows(need / max(fan, 1))
		match, lead := leadInMatch(params, idx)
		picked, inMatch, outside := lead, match.Contains, 1.0
		if picked {
			var rows float64
			rows, outside = pickedRows(params, idx, need/max(fan, 1))
			want = wholeRows(rows)
			if match.SortedDisjoint() {
				inMatch = match.ContainsSorted
			}
		}
		fields := len(idx.Info.FieldNames)
		rows := probeRows{want: min(want, entryWalk)}
		var marks [12]float64 // the rows met when the walk had read 1, 2, 4, ... entries
		got := 0.0
		// count takes the entry the cursor stands on, whose key is k, for a
		// row, for part of one, or for none. A key read in part shows no
		// document id: its entry is a row unless an array's.
		count := func(k []byte) error {
			in := !picked || (!p.cut && inMatch(k)) || (p.cut && cutWithin(match, k))
			lead = lead && !in
			if p.cut {
				if in && !arrayKey(k) {
					got++
				}
				return nil
			}
			val, err := p.cur.Value()
			if err != nil {
				return err
			}
			switch mk := EntryValueIsMultiKey(val); {
			case in:
				if rows.row(k, fields, mk, reverse) {
					got++
				}
			case mk:
				if rows.row(k, fields, mk, reverse) {
					got += outside
				}
			}
			return nil
		}
		// walk reads the bounds from their first entry, or from at when the
		// cursor already stands on the first one's.
		walk := func(at []byte) {
			for i := 0; i < n && fail == nil; i++ {
				b := scanBound(i)
				k, err := at, error(nil)
				if at = nil; k == nil {
					k, err = p.enter(b, reverse)
				}
				in := 0
				for err == nil && k != nil {
					walked++
					in++
					if first == nil {
						first = append(firstBuf[:0], k[:min(len(k), firstHead)]...)
					}
					if err = count(k); err != nil {
						break
					}
					if walked&(walked-1) == 0 {
						marks[bits.TrailingZeros(uint(walked))] = got
					}
					if p.spent() {
						// The cursor moves no further: the key stays its own.
						key, found, inBound = k, i, in
						return
					}
					if walked >= entryWalk || got >= float64(want) {
						key, found, inBound, onKey = append(p.atBuf[:0], k...), i, in, true
						return
					}
					if reverse {
						err = p.cur.Previous()
					} else {
						err = p.cur.Next()
					}
					if k = nil; err == nil && p.cur.Valid() {
						if k, err = p.key(); err == nil && len(b) > 0 && !p.within(b, k) {
							k = nil
						}
					}
				}
				if fail = err; errors.Is(err, errProbeBudget) && in > 0 && p.cur.Valid() {
					// The move failed on the entry read last: located there.
					if k, kerr := p.key(); kerr == nil {
						key, found, inBound = append(p.atBuf[:0], k...), i, in
					}
				}
			}
		}
		walk(nil)
		if lead && key != nil && fail == nil && got < float64(want) {
			// The walk ended in the stretch before the first entry the
			// filter's own bounds hold. Its rows begin at that entry: the
			// scan is entered there, and the stretch counted back from it,
			// or rated where it is too long to count.
			if from, ok := leadInEdge(bounds, match, reverse); ok && !p.spent() {
				scan := bounds
				skipped, met = max(float64(walked), orderedLeadIn(params, idx)), walked
				bounds, lead = from, false
				key, first, found, walked, inBound, onKey = nil, nil, -1, 0, 0, false
				marks = [12]float64{}
				k, err := p.enter(scanBound(0), reverse)
				if fail = err; err == nil && k != nil {
					at, atHeld := append(p.atBuf[:0], k...), (!p.cut && inMatch(k)) || (p.cut && cutWithin(match, k))
					stretch := func(k []byte) bool {
						if p.cut {
							return (len(scan) == 0 || cutWithin(scan, k)) && !cutWithin(match, k)
						}
						return (len(scan) == 0 || scan.Contains(k)) && !inMatch(k)
					}
					moved, _, ended, pos, err := p.advance(at, stretchWalk, !reverse, stretch, p.walkBuf[:0])
					if skipped = float64(moved); !ended {
						skipped = max(skipped, orderedLeadIn(params, idx))
					}
					if err == nil && !p.spent() {
						if err = p.rewind(at, pos, !reverse); err == nil {
							k, err = p.key()
						}
					}
					switch {
					case err != nil && !errors.Is(err, errProbeBudget):
						fail = err
					case err != nil || p.spent():
						// Located on that entry: a row when the pick holds
						// it, unless an array's.
						if key, found, inBound, walked = at, 0, 1, 1; atHeld && !arrayKey(at) {
							got++
						}
					default:
						walk(k)
					}
				}
			}
		}
		switch rest := float64(want) - got; {
		case rest <= 0 || key == nil || (fail != nil && !errors.Is(fail, errProbeBudget)):
		case lead:
			// Still in that stretch: the rest of it, as estimated, then
			// the rows.
			short = max(orderedLeadIn(params, idx)-float64(walked), 0) + rest*max(fan, 1)
		default:
			// The entries a row took: over the walk, and over its later
			// half, where the rows of documents met early no longer come.
			// A walk that met no row, or none in its later half, does not
			// tell where the next one lies.
			half := 1 << max(bits.Len(uint(walked))-2, 0)
			later := got - marks[bits.TrailingZeros(uint(half))]
			if got <= 0 || (later <= 0 && walked >= 2*gallop) {
				return groupRead{measured: true, open: true, seen: float64(met + walked)}
			}
			rate := float64(walked) / got
			if later > 0 {
				rate = max(rate, float64(walked-half)/later)
			}
			short = rest * rate
		}
	}
	switch {
	case errors.Is(fail, errProbeBudget):
		// Out of budget: located at the last entry read, when one was.
		if key == nil {
			return groupRead{measured: true, open: true, seen: float64(met + walked)}
		}
	case fail != nil:
		return groupRead{}
	case key == nil:
		// The bounds read hold fewer entries than the need.
		return groupRead{
			measured: true,
			ended:    all,
			open:     !all,
			entries:  skipped + float64(walked),
			group:    min(prof.Mean, float64(walked)),
			seen:     float64(met + walked),
		}
	}

	// holds says the leading fields of the key end at off inside what was
	// read of it: a key read in part may end within them.
	holds := func(k []byte, off int, err error) bool {
		return err == nil && off > 0 && (!p.cut || off < len(k))
	}
	off, err := anyenc.Tuple(key).OffsetAfter(groupEnd)
	if !holds(key, off, err) {
		return groupRead{}
	}
	// The sketch level a piece too long to count is sized at, and whether
	// that is the bounds' own prefix: one bucket per piece then, one for
	// the whole group otherwise.
	level, perPiece := prof.level, false
	if deep := min(idx.BoundFields, idx.Sketch.NumLevels()) - 1; idx.PointLookup && deep > level {
		level, perPiece = deep, true
	}
	bucket := func(prefixOf []byte) (float64, bool) {
		at, err := anyenc.Tuple(prefixOf).OffsetAfter(level + 1)
		if !holds(prefixOf, at, err) {
			return 0, false
		}
		return float64(idx.Sketch.Estimate(level, prefixOf[:at])), true
	}
	fullest := false
	if at, err := anyenc.Tuple(key).OffsetAfter(prof.level + 1); holds(key, at, err) {
		fullest = idx.Sketch.InFullest(prof, key[:at])
	}

	// The group's entries the scan reads before the one located, in the
	// bound that holds it (head) and in the bounds before (prior): all it
	// read when it began with that group, as the head kept of its first key
	// shows. Otherwise they are counted on the tree, and where the budget
	// ends the count they lie between what was counted and what the scan
	// read.
	headLo, headHi := 0, inBound-1
	priorLo, priorHi := 0, walked-inBound
	counted := len(first) > off && bytes.Equal(first[:off], key[:off]) && first[off] != 0x00 && first[off] != 0xff
	if counted {
		headLo, priorLo = headHi, priorHi
	}
	if p.spent() && !perPiece {
		// Nothing more is read: the group's bucket sizes it.
		est, ok := bucket(key)
		if !ok {
			return groupRead{}
		}
		after := max(est-float64(headLo+priorLo)-1, 0)
		return groupRead{
			measured: true,
			fullest:  fullest,
			entries:  skipped + float64(walked) + after,
			rest:     short,
			tail:     max(short-max(est-float64(headHi+priorHi)-1, 0), 0),
			group:    float64(headLo+priorLo) + 1 + after,
			seen:     float64(met + walked),
		}
	}

	span := p.spanBuf[:0]
	if 2*(off+1) > len(p.spanBuf) {
		span = make([]byte, 0, 2*(off+1))
	}
	span = append(append(span, key[:off]...), 0x01)
	groupLo := span[: off+1 : off+1]
	groupHi := append(append(span[off+1:off+1], key[:off]...), 0xff)
	// piece is the group's span within the i-th bound in scan order; cut
	// says the bound ends before the group does, in scan order.
	piece := func(i int) (lo []byte, loIncl bool, hi []byte, hiIncl bool, cut bool) {
		lo, loIncl, hi, hiIncl = groupLo, true, groupHi, false
		if b := scanBound(i); len(b) > 0 {
			if len(b[0].Start) > 0 && bytes.Compare(b[0].Start, lo) > 0 {
				lo, loIncl, cut = b[0].Start, b[0].StartInclude, reverse
			}
			if len(b[0].End) > 0 && bytes.Compare(b[0].End, hi) < 0 {
				hi, hiIncl, cut = b[0].End, b[0].EndInclude, cut || !reverse
			}
		}
		return lo, loIncl, hi, hiIncl, cut
	}

	// The piece that holds the entry is read from the entry: on along the
	// scan first, as the scan reads it.
	pLo, pLoIncl, pHi, pHiIncl, _ := piece(found)
	within := func(k []byte) bool {
		if c := bytes.Compare(k, pLo); c < 0 || (c == 0 && !pLoIncl) {
			return false
		}
		c := bytes.Compare(k, pHi)
		return c < 0 || (c == 0 && pHiIncl)
	}
	behind, behindMore := 0, true
	if !p.spent() {
		if !onKey {
			if err := p.cur.Seek(key); err != nil {
				return groupRead{}
			}
		}
		// One entry past groupCount tells that many from more.
		moved, _, ended, pos, err := p.advance(key, groupCount+1, reverse, within, p.walkBuf[:0])
		if err != nil {
			return groupRead{}
		}
		behind, behindMore = min(moved, groupCount), !ended
		if !counted && !p.spent() {
			// Back onto the entry, then against the scan to the piece's
			// first: the cursor is at hand, and no seek is paid.
			if err = p.rewind(key, pos, reverse); err == nil {
				if moved, _, ended, _, err = p.advance(key, entryWalk, !reverse, within, p.walkBuf[:0]); err == nil {
					if headLo = moved; ended {
						headHi = moved
					}
				}
			}
			if err != nil && !errors.Is(err, errProbeBudget) {
				return groupRead{}
			}
		}
	}
	// priorOf counts the group's pieces in the bounds before the entry's.
	priorOf := func() error {
		if counted {
			return nil
		}
		counted = true
		for i := found - 1; i >= 0; i-- {
			lo, loIncl, hi, hiIncl, _ := piece(i)
			if bytes.Compare(lo, hi) > 0 {
				break // the bound lies before the group
			}
			c, more, err := p.spanCount(lo, loIncl, hi, hiIncl)
			if priorLo += c; err != nil || more {
				return err
			}
		}
		priorHi = priorLo
		return nil
	}

	tree, after, least := 0, 0.0, 0.0 // behind the entry: counted on the tree, with what the sketch adds at most, and at least
	at, whole := found, false
	for ; at < n && !whole; at++ {
		lo, loIncl, hi, hiIncl, cut := piece(at)
		c, more := behind, behindMore
		if at != found {
			if bytes.Compare(lo, hi) > 0 {
				break // the bound lies past the group
			}
			var err error
			if c, more, err = p.spanCount(lo, loIncl, hi, hiIncl); err != nil {
				return groupRead{}
			}
		}
		tree += c
		most, size := float64(c), float64(c)
		if more {
			// Too long to count: the bucket of the piece, or of the whole
			// group, which then stands for every piece after this one too.
			of := key
			if perPiece && at != found {
				of = scanBound(at)[0].Start
			}
			est, ok := bucket(of)
			if !ok {
				return groupRead{}
			}
			var beforeLo, beforeHi float64 // the bucket's entries before the piece's count: at least, and at most
			if at == found || !perPiece {
				beforeLo, beforeHi = float64(headLo)+1, float64(headHi)+1
			}
			if !perPiece {
				if err := priorOf(); err != nil {
					return groupRead{}
				}
				beforeLo, beforeHi = beforeLo+float64(priorLo)+after, beforeHi+float64(priorHi)+after
			}
			most, size, whole = max(most, est-beforeLo), max(size, est-beforeHi), !perPiece
		}
		after, least = after+most, least+size
		if !cut {
			break
		}
	}
	if err := priorOf(); err != nil {
		return groupRead{}
	}
	// The cut pieces ran through the last bound read: nothing follows the
	// group when that is the scan's last, and bounds that were not read may
	// hold more of it otherwise, which its bucket covers.
	through := at == n && !whole
	if through && !all {
		level, perPiece = prof.level, false
		if est, ok := bucket(key); ok {
			after = max(after, est-float64(headLo+priorLo)-1)
			least = max(least, est-float64(headHi+priorHi)-1)
		}
	}
	return groupRead{
		measured: true,
		ended:    through && all,
		fullest:  fullest,
		entries:  skipped + float64(walked) + after,
		rest:     short - float64(tree),
		tail:     max(short-least, 0),
		group:    float64(headLo+priorLo) + 1 + after,
		seen:     float64(met + walked + tree),
	}
}

// scanFanOut returns what a scan of the candidate walks where its range
// holds docs documents: the entries, and the entries per document. idxSel
// counts documents; the walk is over ENTRIES, each fetched on a single-field
// chain (see estimateIndexDocsWithFieldSel), so a fan-out index scans more
// rows than documents, and a LIMIT needs proportionally more of them.
func scanFanOut(idx *CBOIndex, totalDocs, docs float64) (entries, perDoc float64) {
	entries = docs
	if len(idx.Bounds) == 0 {
		entries = indexEntries(idx, totalDocs)
	} else if idx.rangeSel > 0 {
		entries = idx.rangeSel * indexEntries(idx, totalDocs)
	}
	if entries > docs {
		return entries, entries / docs
	}
	return docs, 1
}

// sortTopK returns the bounded heap size for an in-memory SortIter.
//
// The bounded max-heap optimization (keep only the smallest Limit+Offset rows)
// is sound ONLY when a finite Limit caps the result window. With Limit == 0 the
// caller wants the full result tail past Offset, so the heap must be unbounded
// (TopK == 0 → full sort): a heap sized to just Offset would retain exactly the
// rows the subsequent LimitIter then skips, yielding zero results. See the
// offset-without-limit regression in offset/limit tests.
func sortTopK(params *PlanParams) int {
	if params.Limit > 0 {
		return params.Limit + params.Offset
	}
	return 0
}

// calculateSelectivity computes the combined selectivity for all filter predicates.
func calculateSelectivity(filter query.Filter, indexes []CBOIndex, totalDocs float64, br *BoundsResult) float64 {
	return selectivityExcept(filter, indexes, totalDocs, br, "")
}

// onlyField reports whether every condition of the filter is on field: a key
// on it, or a conjunction of such keys.
func onlyField(filter query.Filter, field string) bool {
	switch ft := filter.(type) {
	case query.Key:
		return ft.PathIs(field)
	case *query.Key:
		return ft.PathIs(field)
	case query.And:
		return len(ft) > 0 && !slices.ContainsFunc(ft, func(f query.Filter) bool { return !onlyField(f, field) })
	case *query.And:
		return len(*ft) > 0 && !slices.ContainsFunc(*ft, func(f query.Filter) bool { return !onlyField(f, field) })
	}
	return false
}

// selectivityExcept is calculateSelectivity with the conditions on the field
// skip left out, the primary key's where its bounds are rated on their own:
// the rate at which the rest of the filter passes. Where no index rates
// anything else the default stands, as it does for a filter without the
// key's conditions: what else the filter holds is not looked into, and an
// index plan priced by it keeps that margin beside the scan inside the
// bounds, which reads no more than they hold.
func selectivityExcept(filter query.Filter, indexes []CBOIndex, totalDocs float64, br *BoundsResult, skip string) float64 {
	if filter == nil || isAllFilter(filter) {
		return 1.0
	}

	pTotal := 1.0
	// Use a small inline slice to track used fields (avoids map allocation for typical queries)
	var usedFields [8]string
	nUsed := 0

	// For each index, check if any of its fields have bounds in the filter.
	// Two passes: single-field UNIQUE (non-sparse) indexes claim their fields
	// first — their equality bounds price a field at len(bounds)/N exactly (see
	// uniqueFullKeyDocs), and each field is priced by whichever index claims it
	// first, so letting a compound index (or a shared sketch bucket) claim the
	// same field would re-inflate pTotal and misprice a LIMIT-capped FullScan
	// (fullScanEffective = limit/pTotal).
	for pass := 0; pass < 2; pass++ {
		for i := range indexes {
			idx := &indexes[i]
			uniqueSingle := idx.Info.Unique && !idx.Info.Sparse && len(idx.Info.FieldNames) == 1
			if (pass == 0) != uniqueSingle {
				continue
			}
			for fi, fieldName := range idx.Info.FieldNames {
				if fieldName == skip {
					continue
				}
				// Check if field already processed (linear scan is faster than map for ≤8 fields)
				alreadyUsed := false
				for j := 0; j < nUsed; j++ {
					if usedFields[j] == fieldName {
						alreadyUsed = true
						break
					}
				}
				if alreadyUsed {
					continue
				}
				var bounds query.Bounds
				var isEquality bool
				if br != nil {
					var fixed, found bool
					bounds, fixed, found = br.Lookup(fieldName)
					if !found || len(bounds) == 0 {
						continue
					}
					isEquality = fixed
				} else {
					bounds = filter.IndexBounds(fieldName, nil)
					if len(bounds) == 0 {
						continue
					}
					isEquality = AllBoundsFixed(bounds)
				}
				if nUsed < len(usedFields) {
					usedFields[nUsed] = fieldName
					nUsed++
				}

				if isEquality && uniqueSingle {
					// Equality on a single-field UNIQUE index: each bound matches at
					// most one document (see uniqueFullKeyDocs) — bypass the sketch,
					// whose shared-bucket floor would otherwise understate the
					// selectivity and make a LIMIT-capped FullScan look cheap.
					// Sparse uniques never take this branch (pass-0 filter above):
					// a sparse index drops docs missing the field, so eq-null bounds
					// can match far more documents than the index has entries.
					p := float64(len(bounds)) / totalDocs
					if p > 1.0 {
						p = 1.0
					}
					pTotal *= p
				} else if isEquality && idx.Sketch != nil && fi == 0 {
					// Equality on the index's leading field: the level-0 sketch holds
					// the count for that field's value alone (the prefix), so this is
					// accurate for both single-field and compound indexes. The sketch
					// is keyed by STORED bytes — inverted on a reverse field — and a
					// multi-point set ($in) matches the sum of its points, as the
					// seek estimate counts them (estimateIndexDocsWithFieldSel).
					var est float64
					for _, b := range ComputeSingleFieldBounds(idx.Info, bounds) {
						est += float64(idx.Sketch.Estimate(0, b.Start))
					}
					p := est / totalDocs
					if p > 1.0 {
						p = 1.0
					}
					if p <= 0 {
						p = 0.0001
					}
					pTotal *= p
				} else if isEquality {
					// Equality on a non-leading compound field: no sketch level
					// holds its count alone, so it is priced like an unmeasured
					// range.
					pTotal *= DefaultRangeSelectivity
				} else {
					// Range predicate: the interpolated fraction of THIS field's
					// own bound chain (BoundFields==1 means the chain is exactly
					// this leading field) converted to documents (rangeDocs);
					// the flat default only when nothing was measured.
					p := DefaultRangeSelectivity
					if fi == 0 && idx.BoundFields == 1 && idx.rangeSelTight > 0 {
						p = max(rangeDocs(idx, idx.rangeSelTight, totalDocs)/totalDocs, 0.0001)
					}
					pTotal *= p
				}
			}
		}
	}

	// A predicate that only guarantees presence ({$exists:true}) has no
	// bounds to price. A sparse index complete for the filter holds the
	// documents carrying its fields, so its population is that predicate's
	// match count. Applied only to fields nothing above priced: a range or
	// equality on a sparse index already includes the cut. Among indexes
	// sharing a field the smallest population claims it (name breaks a tie),
	// so the result does not depend on the order the indexes arrive in. With
	// usedFields full, "unclaimed" cannot be proven and the cut is left out.
	for nUsed < len(usedFields) {
		best := -1
		bestPop := 0.0
		for i := range indexes {
			idx := &indexes[i]
			if !PresenceScan(idx, filter) {
				continue
			}
			claimed := false
			for _, fieldName := range idx.Info.FieldNames {
				if slices.Contains(usedFields[:nUsed], fieldName) {
					claimed = true
					break
				}
			}
			if claimed {
				continue
			}
			pop := indexPopulation(idx, totalDocs)
			if best < 0 || pop < bestPop ||
				(pop == bestPop && idx.Info.Name < indexes[best].Info.Name) {
				best, bestPop = i, pop
			}
		}
		if best < 0 {
			break
		}
		for _, fieldName := range indexes[best].Info.FieldNames {
			if nUsed < len(usedFields) {
				usedFields[nUsed] = fieldName
				nUsed++
			}
		}
		pTotal *= bestPop / totalDocs
	}

	// If no index fields matched the filter, it might have predicates on non-indexed fields
	// Still use default range selectivity for those
	if nUsed == 0 && !isAllFilter(filter) {
		pTotal = DefaultRangeSelectivity
	}

	// Clamp
	if pTotal <= 0 {
		pTotal = 0.0001
	}
	if pTotal > 1.0 {
		pTotal = 1.0
	}

	return pTotal
}

// indexEntries returns the live entry count of this index at the deepest
// bound level — the population an interpolated range fraction applies to. For
// a SPARSE index this count is far below the collection size and is itself a
// selectivity cut, so a range fallback measured against it (rather than
// totalDocs) lets a sparse index win natively — e.g. {a:{$ne:""}} on an index
// where only a few percent of docs have `a` touches only those entries. A
// multikey/array index reports more entries than documents (one per element;
// the sketch dedups a document's entries at the prefix levels above the
// fan-out, so a chain bound on a scalar leading field counts documents while
// one bound on the array field counts elements), and a single-field chain
// fetches once per in-range entry, so the count is NOT capped at the
// collection here. Falls back to totalDocs when the sketch is absent.
func indexEntries(idx *CBOIndex, totalDocs float64) float64 {
	if idx.Sketch == nil {
		return totalDocs
	}
	level := max(idx.BoundFields-1, 0)
	level = min(level, idx.Sketch.NumLevels()-1)
	n := float64(idx.Sketch.EntryCount(level))
	if n <= 0 {
		return totalDocs
	}
	return n
}

// FanOut reports whether the index holds more entries than the collection has
// documents — array elements fanned out into entries of their own. The tight
// channel's intersection then describes no document set (a document can
// satisfy each conjunct through a different element), so such an index is
// rated on its wide seek bounds, which bound its matches from above.
func FanOut(sk *IndexSketch, totalDocs int) bool {
	return sk != nil && sk.EntryCount(0) > uint64(max(totalDocs, 0))
}

// indexPopulation returns the number of documents reachable through this
// index: indexEntries capped at the collection, since matching DOCUMENTS can
// never exceed it however many entries a fan-out index holds.
func indexPopulation(idx *CBOIndex, totalDocs float64) float64 {
	return min(indexEntries(idx, totalDocs), totalDocs)
}

// rangeDocs estimates the documents a range chain matches: the interpolated
// entry fraction f of the chain level's live entries, capped at the
// collection — the in-range entries of one fan-out document collapse to it.
func rangeDocs(idx *CBOIndex, f, totalDocs float64) float64 {
	return min(f*indexEntries(idx, totalDocs), totalDocs)
}

// measureRanges estimates range selectivity via B-tree page interpolation. A
// range predicate ($gt/$lt/$ne/...) has no point estimate — the hash sketch is
// unordered — so for each non-equality index it interpolates the fraction of
// index entries the bounds cover directly from the live index B-tree (one
// descent per endpoint). This is what lets a selective range on a dense index
// beat a full scan; for a sparse index it composes with the EntryCount bound
// as e = rangeSel·EntryCount. Runs BEFORE calculateSelectivity so pTotal's
// range terms can adopt the interpolated fraction. Interpolation ranks the
// tight-channel bounds (EstBounds) so a two-sided range is rated (lo,hi), not
// (lo,+inf).
//
// The fraction counts index ENTRIES, and entries are what a seek pays for: a
// multikey index holds one entry per array element, a single-field chain
// fetches a document once per in-range entry (the canonical dedup runs on the
// fetched document) and a compound chain dedups by document first, so entries
// bound its fetches from above. rangeSel·EntryCount therefore prices the seek
// on a fan-out index, and the matched documents are at most that many
// (rangeDocs caps at the collection). A flat default there would send every
// selective range over an array field to a full scan.
func measureRanges(params *PlanParams) {
	if params.Tx == nil {
		return
	}
	for i := range params.Indexes {
		idx := &params.Indexes[i]
		if idx.PointLookup || idx.Ns == nil || len(idx.Bounds) == 0 {
			continue
		}
		// rangeSel prices the SCAN (the bounds the chain seeks with);
		// rangeSelTight rates the MATCH fraction (tight channel). They
		// differ only for unproven indexes carrying EstBounds.
		idx.rangeSel, idx.rangeSelTight = interpolateRangeSels(params.Tx, idx)
	}
}

// orderedLeadIn estimates the entries an ordered candidate's LIMIT walk
// passes before the first row can match. The candidate seeks its
// order-keeping conjunct, while the field's seek pick (the wide channel) cuts
// the sort side, and every row satisfies both: on scalar entries no match
// lies between the scan's entry side and the pick's cut, so the walk pays
// that stretch — measured by interpolation like any range — before the
// limit/scanSel rows the uniform-spread pricing charges. Zero for a primary
// candidate, without a read tx, or when the pick is open on that side.
func orderedLeadIn(params *PlanParams, idx *CBOIndex) float64 {
	if !idx.Ordered || params.Tx == nil || idx.Ns == nil || params.FieldBounds == nil ||
		len(idx.Info.FieldNames) == 0 || params.ctxErr != nil {
		return 0
	}
	m := params.leadIn(idx)
	if !m.rated {
		m.rate, m.rated = rateLeadIn(params, idx), true
	}
	return m.rate
}

func rateLeadIn(params *PlanParams, idx *CBOIndex) float64 {
	pick, _, found := params.FieldBounds.Lookup(idx.Info.FieldNames[0])
	if !found || len(pick) == 0 {
		return 0
	}
	// A point of the pick matches the level-0 sketch's count for it less the
	// bucket's shared floor (entries/Size: every bucket carries about that
	// much of other values, and a LIMIT of a few rows must not be "met" by
	// it); a range piece is not estimated here, and the walk is charged up
	// to it.
	est := func(b query.Bound) (float64, bool) {
		sk := idx.Sketch
		if sk == nil || !allBoundsFixedNonEmpty(query.Bounds{b}) {
			return 0, false
		}
		n := float64(sk.Estimate(0, b.Start)) - float64(sk.EntryCount(0))/float64(max(sk.Size, 1))
		return max(n, 0), true
	}
	single, reverse := ComputeSingleFieldBounds(idx.Info, pick), shouldReverse(params.sortFields(), idx)
	gap, ok := leadInBound(idx.Bounds, single, reverse, fieldReverse(idx.Info.Reverse, 0), float64(params.Limit+params.Offset), est)
	if !ok {
		return 0
	}
	// The stretch ends where the scan meets that bound's first entry: at
	// the bound's edge as the scan has it, padded for the key suffix and the
	// field's direction. A descending field's entries of a string's NUL
	// continuations lie between the string's bare edge and its own entries.
	cut := gap.End
	if reverse {
		cut = gap.Start
	}
	for _, b := range single {
		if (reverse && bytes.Equal(b.End, cut)) || (!reverse && bytes.Equal(b.Start, cut)) {
			one := *idx
			one.BoundFields = 1
			if padded := scanBoundsOf(&one, query.Bounds{b}); len(padded) == 1 {
				if reverse {
					gap.Start = padded[0].End
				} else {
					gap.End = padded[0].Start
				}
			}
			break
		}
	}
	cur := params.Tx.NewCursor(idx.Ns)
	f, err := cur.RangeFraction(gap.Start, gap.End)
	cur.Close()
	if err != nil || f <= 0 {
		return 0
	}
	return f * indexEntries(idx, float64(max(params.TotalDocs, 1)))
}

// leadInBound is the stretch of an ordered candidate's scan range the walk
// crosses before it can have met need rows of the field's seek pick: from
// the scan's entry side (above for a reverse scan, below for a forward one)
// to the near edge of the pick bound at which the pick's accumulated
// estimate reaches need — the bounds visited in scan order, the gaps between
// them crossed too, and a bound est cannot rate ending the walk there. Both
// bound sets are in stored key space, inverted when the field is. ok=false
// when the pick is open on the entry side (nothing to skip).
func leadInBound(scan, pick query.Bounds, reverse, inverted bool, need float64, est func(query.Bound) (float64, bool)) (query.Bound, bool) {
	if len(scan) == 0 || len(pick) == 0 {
		return query.Bound{}, false
	}
	edge := func(b query.Bound) []byte {
		if reverse {
			return b.End
		}
		return b.Start
	}
	for _, b := range pick {
		if len(edge(b)) == 0 {
			return query.Bound{}, false
		}
	}
	var cut []byte
	cum := 0.0
	// visit takes the next bound in scan order, and tells whether the walk
	// ends at it.
	visit := func(b query.Bound) bool {
		cut = edge(b)
		n, ok := est(b)
		cum += n
		return !ok || cum >= need
	}
	// Scan order is the order of the bounds' entries (entryOrder), or its
	// reverse: the bounds come in it, so a long list of points is read once,
	// and one that does not is put in it first.
	bracket := func(b query.Bound) bool {
		if reverse {
			return b.EndIsTypeEdge()
		}
		return b.StartIsTypeEdge()
	}
	inOrder := func(a, b query.Bound) int {
		return entryOrder(edge(a), edge(b), inverted, bracket(a), bracket(b))
	}
	if !slices.IsSortedFunc(pick, inOrder) {
		pick = slices.Clone(pick)
		slices.SortFunc(pick, inOrder)
	}
	for i := range pick {
		if reverse {
			i = len(pick) - 1 - i
		}
		if visit(pick[i]) {
			break
		}
	}
	if reverse {
		return query.Bound{Start: cut, End: scan[len(scan)-1].End, StartInclude: true, EndInclude: true}, true
	}
	return query.Bound{Start: scan[0].Start, End: cut, StartInclude: true}, true
}

// entryOrder compares two bound edges of a field as an index orders the
// entries behind them: bytewise, but for a value stored inverted and its NUL
// continuation. A value's entries go on behind it with a type tag or a docId
// byte (0x01..0xFE). Stored plain, a continuation goes on with 0xFF, behind
// them, as its bytes compare. Stored inverted, the value ends in 0xFF and its
// continuation goes on with 0x00, before them. An edge that is no whole
// value, a type bracket's (aEdge, bEdge), begins every key behind it.
func entryOrder(a, b []byte, inverted, aEdge, bEdge bool) int {
	c := bytes.Compare(a, b)
	n := min(len(a), len(b))
	if !inverted || n == 0 || len(a) == len(b) || !bytes.Equal(a[:n], b[:n]) {
		return c
	}
	short, long, bracket := a, b, aEdge
	if len(a) > len(b) {
		short, long, bracket = b, a, bEdge
	}
	if !bracket && short[n-1] == 0xff && long[n] == 0x00 {
		return -c
	}
	return c
}

// interpolateRangeSel estimates the fraction of this index's entries that its
// range bounds cover, by interpolating positions in the live index B-tree. The
// bounds of a $ne are a two-piece union ((-inf,v) ∪ (v,+inf)), so the per-bound
// fractions are summed. Returns 0 (→ caller falls back to DefaultRangeSelectivity)
// on any read error, leaving the planner's degraded behavior unchanged.
// interpolateRangeSels rates the scan bounds and, when they differ, the
// estimation bounds (EstBounds) with one cursor.
func interpolateRangeSels(tx *btree.ReadTx, idx *CBOIndex) (sel, tight float64) {
	cur := tx.NewCursor(idx.Ns)
	defer cur.Close()
	sel = rangeFraction(cur, idx.Bounds)
	tight = sel
	if idx.EstBounds != nil {
		tight = rangeFraction(cur, idx.EstBounds)
	}
	return sel, tight
}

// minRangeFraction is the smallest MEASURED fraction. A range the index holds
// nothing of (both endpoints rank past the same key — {$gt: max}) is a
// measurement of a near-empty range, not a missing one, so it prices as a
// handful of entries instead of the unmeasured default. Zero stays reserved
// for "not measured" (read error, no read tx).
const minRangeFraction = 1e-6

func rangeFraction(cur *btree.Cursor, bounds query.Bounds) float64 {
	var f float64
	for _, b := range bounds {
		bf, err := cur.RangeFraction(b.Start, b.End)
		if err != nil {
			return 0
		}
		f += bf
	}
	return min(max(f, minRangeFraction), 1)
}

// compareCandidates orders explain candidates by cost, then by name. The name
// key keeps the listing identical across sessions: per-index candidates are
// appended in index order — creation order on a live collection, name order on
// a reopened one — and slices.SortFunc is not stable.
func compareCandidates(a, b CandidatePlan) int {
	if c := cmp.Compare(a.Cost, b.Cost); c != 0 {
		return c
	}
	return cmp.Compare(a.Name, b.Name)
}

// sparseIndexComplete reports whether idx can represent every document matching
// filter. A non-sparse index always can: a missing field is encoded as null
// (anyenc marshals a nil value to TypeNull), so every document gets a key. A
// SPARSE index instead drops a document missing any of its fields, so it is
// complete only when the query guarantees all of its fields exist. Without this
// gate the cost model would happily pick a sparse index for a query that leaves
// one of its fields unconstrained (or constrains it with $exists:false) and
// silently drop the rows that index never stored.
func sparseIndexComplete(idx *CBOIndex, filter query.Filter) bool {
	if !idx.Info.Sparse {
		return true
	}
	if !idx.sparseCompleteKnown {
		idx.sparseCompleteKnown = true
		idx.sparseComplete = true
		for _, field := range idx.Info.FieldNames {
			if !query.GuaranteesPresence(filter, field) {
				idx.sparseComplete = false
				break
			}
		}
	}
	return idx.sparseComplete
}

// presenceCoversFilter reports whether filter is nothing but {$exists:true}
// on fields of the bound-less sparse index idx. PresenceScan has the filter
// guarantee every field of idx, so index membership is then the match set,
// document for document.
func presenceCoversFilter(idx *CBOIndex, filter query.Filter) bool {
	return PresenceScan(idx, filter) && existsOnFields(filter, idx.Info.FieldPaths)
}

// existsOnFields reports whether f is a conjunction of {$exists:true}
// predicates on the given field paths only.
func existsOnFields(f query.Filter, fields [][]string) bool {
	switch ft := f.(type) {
	case query.Key:
		switch ft.Filter.(type) {
		case query.Exists, *query.Exists:
		default:
			return false
		}
		for _, path := range fields {
			if slices.Equal(ft.Path, path) {
				return true
			}
		}
		return false
	case query.And:
		for _, sub := range ft {
			if !existsOnFields(sub, fields) {
				return false
			}
		}
		return len(ft) > 0
	case *query.And:
		return existsOnFields(*ft, fields)
	}
	return false
}

// PresenceScan reports whether idx is a sparse index with no bounds that is
// complete for filter. Its entries then cover the documents carrying every
// indexed field, a superset of the matching set that is smaller
// than the collection by the index's presence cut, so scanning it whole is a
// costed alternative to a full scan ({$exists:true} is the plain case). The
// query layer calls it to tell whether a $text query has a probe candidate.
func PresenceScan(idx *CBOIndex, filter query.Filter) bool {
	return idx.Info.Sparse && len(idx.Bounds) == 0 && filter != nil &&
		sparseIndexComplete(idx, filter)
}

// uniqueFullKeyDocs returns the exact row bound for a full-key equality lookup
// on a UNIQUE index: every bound's key matches at most one entry, hence at most
// one document, regardless of what the sketch says. The sketch is a shared-
// bucket frequency estimate whose floor grows with the collection (~N/Size for
// distinct values), so past ~150k docs it inflates a unique point lookup enough
// to flip LIMIT-capped plans to FullScan. SQLite prices a fully-bound unique
// index at one row without consulting stats (whereLoopAddBtreeIndex,
// WHERE_ONEROW); this is the same rule. Partial prefixes are excluded —
// uniqueness of (a,b) bounds nothing for a=x alone. Multikey/sparse entries
// don't break the rule: unique enforcement is per entry, and a concrete
// full-key value still maps to at most one entry.
func uniqueFullKeyDocs(idx *CBOIndex) (float64, bool) {
	if idx.Info.Unique && idx.PointLookup &&
		idx.BoundFields == len(idx.Info.FieldNames) && len(idx.Bounds) > 0 {
		return float64(len(idx.Bounds)), true
	}
	return 0, false
}

// selectivityForIndex returns the selectivity contribution of a specific index.
func selectivityForIndex(idx *CBOIndex, totalDocs float64) float64 {
	if len(idx.Bounds) == 0 {
		if idx.Info.Sparse {
			// The presence cut: a whole-index scan reaches only the documents
			// the sparse index holds. Meaningful only for an index complete
			// for the filter (sparseIndexComplete), which every caller gates on.
			return indexPopulation(idx, totalDocs) / totalDocs
		}
		return 1.0
	}

	if docs, ok := uniqueFullKeyDocs(idx); ok {
		p := docs / totalDocs
		if p > 1.0 {
			p = 1.0
		}
		return p
	}

	// Use the sketch for any equality prefix: the level-(BoundFields-1) row holds
	// the joint count for the first BoundFields fields, so a partial prefix on a
	// compound index (e.g. a=x on (a,b)) gets a real estimate instead of the
	// DefaultRangeSelectivity fallback. A bound's Start is the encoded prefix
	// of exactly those fields, and a set of points ($in) matches the sum of
	// its points, as the seek estimate counts them
	// (estimateIndexDocsWithFieldSel): rated by its first point alone, a set
	// whose first value is rare made the whole range look that small.
	if idx.PointLookup && idx.Sketch != nil && idx.BoundFields >= 1 &&
		idx.BoundFields <= idx.Sketch.NumLevels() {
		var est uint64
		for _, b := range idx.Bounds {
			est += idx.Sketch.Estimate(idx.BoundFields-1, b.Start)
		}
		p := float64(est) / totalDocs
		if p <= 0 {
			p = 0.0001
		}
		if p > 1.0 {
			p = 1.0
		}
		return p
	}

	// Range / non-equality: the interpolated fraction of the index's entries,
	// converted to documents (rangeDocs). A measured broad range is priced as
	// broad; the CostScanDoc break-even, not a cap on the estimate, is what
	// keeps a selective range on the index. Without a measurement the default
	// applies to the index's own population, so a sparse index (EntryCount <<
	// totalDocs) is credited its presence cut instead of being charged the
	// full collection.
	if idx.rangeSel > 0 {
		return rangeDocs(idx, idx.rangeSel, totalDocs) / totalDocs
	}
	return DefaultRangeSelectivity * indexPopulation(idx, totalDocs) / totalDocs
}

// estimateIndexDocsWithFieldSel estimates the rows an index seek fetches — the
// in-range ENTRIES of a range chain, which exceed the documents on a fan-out
// index — using per-field selectivity from single-field indexes for compound
// indexes with partial bounds.
func estimateIndexDocsWithFieldSel(idx *CBOIndex, totalDocs float64, fieldSel []fieldSelEntry) float64 {
	if len(idx.Bounds) == 0 {
		if idx.Info.Sparse {
			// A presence scan walks and fetches every entry of the index.
			return indexEntries(idx, totalDocs)
		}
		return totalDocs
	}

	if docs, ok := uniqueFullKeyDocs(idx); ok {
		return docs
	}

	// Equality prefix: the level-(BoundFields-1) sketch row gives the joint count
	// for the bound prefix directly — exact for the full key and accurate for a
	// partial prefix on a compound index alike.
	if idx.PointLookup && idx.Sketch != nil && idx.BoundFields >= 1 &&
		idx.BoundFields <= idx.Sketch.NumLevels() {
		var total float64
		for _, b := range idx.Bounds {
			total += float64(idx.Sketch.Estimate(idx.BoundFields-1, b.Start))
		}
		return total
	}

	// Range bounds: the interpolated within-index fraction (a real ordered
	// B-tree estimate). rangeSel already spans the whole bound union (e.g.
	// both halves of a $ne), so it is applied directly to the population
	// rather than multiplied per field. The population is ENTRIES, uncapped:
	// on a multikey index the seek fetches a document once per in-range
	// element (dedup follows the fetch), so entries, not documents, are what
	// it pays for.
	if idx.rangeSel > 0 {
		return idx.rangeSel * indexEntries(idx, totalDocs)
	}

	// Fallback for partial bounds: use per-field selectivity from single-field indexes
	if idx.BoundFields > 0 && len(fieldSel) > 0 {
		sel := 1.0
		hasFieldSel := false
		for fi := range idx.BoundFields {
			if fi < len(idx.Info.FieldNames) {
				fname := idx.Info.FieldNames[fi]
				found := false
				for j := range fieldSel {
					if fieldSel[j].field == fname {
						sel *= fieldSel[j].sel
						hasFieldSel = true
						found = true
						break
					}
				}
				if !found {
					sel *= DefaultRangeSelectivity
				}
			}
		}
		if hasFieldSel {
			return indexPopulation(idx, totalDocs) * sel
		}
	}

	// Fallback: multiply DefaultRangeSelectivity per bound field, against the
	// index's own population so a sparse index is credited its presence cut.
	sel := 1.0
	for range idx.BoundFields {
		sel *= DefaultRangeSelectivity
	}
	return indexPopulation(idx, totalDocs) * sel
}

// buildFullScanChain constructs the iterator chain for a full collection scan.
func buildFullScanChain(params *PlanParams, needFilter, needSort bool) Iterator {
	var root Iterator

	// A sort that starts with the primary key is the scan's own order: the
	// key is unique, so the fields after it never reorder the rows.
	idSorted := false
	if needSort {
		fields := params.sortFields()
		pk := params.PrimaryKey
		if pk == "" {
			pk = "id"
		}
		if len(fields) > 0 && sortsByPk(fields[0], pk) {
			idSorted = true
			fsi := &FullScanIter{
				Source: &CursorSource{
					Ctx: params.Ctx,
					Tx:  params.Tx,
					Ns:  params.DataNs,
				},
				Filter:   params.Filter,
				IDBounds: params.IDBounds,
				Buf:      params.Buf,
				Reverse:  fields[0].Reverse,
			}
			// Absorb offset into cursor-level batch skip when no filter.
			if !needFilter && params.Offset > 0 {
				fsi.Offset = params.Offset
			}
			root = fsi
		}
	}

	if root == nil {
		root = &FullScanIter{
			Source: &CursorSource{
				Ctx: params.Ctx,
				Tx:  params.Tx,
				Ns:  params.DataNs,
			},
			Filter:   params.Filter,
			IDBounds: params.IDBounds,
			Buf:      params.Buf,
		}
	}

	if needSort && !idSorted {
		// Filterless (nil/match-all) scan feeding a raw-capable sorter: the
		// installed match-all filter would force a full parse of every row
		// only to read the sort fields. Drop it and let the scan hand decoded
		// bytes to the SortIter (Plan.DocRaw), whose RawSort path seeks just
		// the sort fields. Rows are only ever accepted either way.
		if !needFilter {
			if fsi, isScan := root.(*FullScanIter); isScan {
				if _, isRaw := params.Sorter.(query.RawSort); isRaw {
					fsi.Filter = nil
					fsi.RawForSort = true
				}
			}
		}
		root = &SortIter{
			Source: root,
			Data: &CursorSource{
				Ctx: params.Ctx,
				Tx:  params.Tx,
				Ns:  params.DataNs,
			},
			Sorter: params.Sorter,
			Buf:    params.Buf,
			TopK:   sortTopK(params),
		}
	}

	return root
}

// coverBatch is a unique point lookup's CoverIter and its cursor source in
// one allocation, as seekBatch is for the seek chain.
type coverBatch struct {
	cs    CursorSource
	cover CoverIter
}

// seekBatch batches common iterator allocations for an index seek plan
// into a single heap allocation instead of 5 separate ones.
type seekBatch struct {
	indexCS    CursorSource
	dataCS     CursorSource
	indexIter  IndexIter
	fetchIter  FetchIter
	filterIter FilterIter
}

// buildIndexSeekChain constructs the iterator chain for an index seek plan.
func buildIndexSeekChain(params *PlanParams, idx *CBOIndex, needFilter, needSort bool) Iterator {
	// Adjust End bounds so IndexIter range scans capture all key suffixes.
	// EVERY index entry key is Tuple(fields..., docId) — unique and non-unique
	// alike (index.go insertKeys appends the docId unconditionally) — so a bare
	// inclusive End sorts strictly BEFORE every entry holding that value.
	// Unbound trailing fields of a compound index add further suffix bytes.
	// In all cases appending 0xff to an inclusive End covers all suffixes.
	if len(idx.Bounds) > 0 {
		idx.Bounds = AdjustBoundsForNonUnique(idx.Bounds)
	}

	// Determine reverse scan direction
	reverse := shouldReverse(params.sortFields(), idx)

	// Check for unique index point lookup (CoverIter shortcut).
	// Only safe when ALL index fields are covered by equality bounds;
	// a partial prefix (BoundFields < len(FieldNames)) can match multiple
	// entries with different trailing fields, so a range scan is needed.
	if idx.coverLookup() {
		cb := &coverBatch{cs: CursorSource{Ctx: params.Ctx, Tx: params.Tx, Ns: idx.Info.Ns}}
		cb.cover = CoverIter{
			Source:       &cb.cs,
			IdxInfo:      idx.Info,
			Bounds:       idx.Bounds,
			ScalarProven: idx.ScalarProven,
		}
		var root Iterator = &cb.cover

		// A unique index can still be multikey (each array element unique
		// across docs), so a multi-bound $in can hit the SAME doc through
		// several of its elements — CoverIter then tags entries multiKey (see
		// its probe). Dedup in-plan, below the Sort/Limit stages added around
		// this chain, for the same reason as the compound wrap below: raw
		// cross-bound repeats must not consume offset/limit/TopK slots.
		// Single-bound lookups can't straddle bounds and skip the wrap.
		if len(idx.Bounds) > 1 {
			root = &DocDedupIter{Source: root}
		}

		// Covering count over the unique point probes: when the bounds fully
		// and exactly represent the filter (indexCoversFilter — every field in
		// the bounded prefix, one predicate per field), the FilterIter
		// re-evaluation below is redundant and its per-row doc fetch+parse is
		// the entire cost of a counting $in/Eq over a unique index. Same
		// elision as the IndexIter covering path below; SQLite analog: WHERE
		// terms consumed by the index probe are marked TERM_CODED and never
		// re-evaluated (whereterm.c disableTerm via wherecode.c
		// codeAllEqualityTerms). Distinctness across bounds is preserved by
		// the DocDedupIter wrap above (multikey-tagged entries) and by
		// countPlanRoot's distinct consumers.
		if params.CountOnly && indexCoversFilter(idx, params.Filter) {
			return root
		}

		if needFilter {
			root = &FilterIter{
				Source: root,
				Data: &CursorSource{
					Ctx: params.Ctx,
					Tx:  params.Tx,
					Ns:  params.DataNs,
				},
				Filter: params.Filter,
				Buf:    params.Buf,
			}
		}

		if needSort {
			root = &SortIter{
				Source: root,
				Data: &CursorSource{
					Ctx: params.Ctx,
					Tx:  params.Tx,
					Ns:  params.DataNs,
				},
				Sorter: params.Sorter,
				Buf:    params.Buf,
				TopK:   sortTopK(params),
			}
		}

		return root
	}

	// IndexIter consumes range bounds over FULL keys (field values + docId
	// suffix), so make them escape-exact for a reverse tail field. Keep the
	// pre-pad bounds for CanonicalKeyDedupIter below: it tests BARE field
	// values, which the +0x01 Start pad would wrongly exclude. (CoverIter
	// above does not take padded bounds either — it seeks the raw prefix and
	// applies HasExactFieldPrefix instead.)
	dedupBounds := finalizeIndexBounds(idx)

	// Use batched allocation for the common case: IndexIter + FetchIter + FilterIter.
	// This replaces 5 separate heap allocations with 1.
	b := &seekBatch{}
	b.indexCS = CursorSource{Ctx: params.Ctx, Tx: params.Tx, Ns: idx.Info.Ns}
	b.indexIter = IndexIter{
		Source:       &b.indexCS,
		IdxInfo:      idx.Info,
		Bounds:       idx.Bounds,
		Reverse:      reverse,
		PointLookup:  idx.PointLookup,
		FullKeyBound: idx.fullKeyPointBound(),
		ScalarProven: idx.ScalarProven,
	}

	var root Iterator = &b.indexIter

	// Covering index count: when only counting and the index has exact equality
	// bounds (PointLookup) that cover all filter fields, skip FetchIter and
	// FilterIter and return the raw IndexIter. Count() short-circuits via
	// IndexIter.CountEntries.
	//
	// Multi-bound safety: IndexIter.CountEntries inspects each entry's
	// per-entry value byte (see qplanner.IndexEntryFlagMultiKey) and
	// applies a lazy seen-set only for multi-key (or legacy) entries.
	// Scalar entries stream-count without dedup overhead. So a multi-bound
	// $in over a multi-key array index is correctly deduped without a
	// Fetch/Filter wrap, and over a scalar field stays as fast as a
	// single-bound count.
	if params.CountOnly && idx.PointLookup && indexCoversFilter(idx, params.Filter) {
		return root
	}

	// Presence count: a bound-less sparse index holds the documents carrying
	// its fields, so when that is all the filter asks, counting its documents
	// (IndexIter.CountEntries over the whole index) is the answer.
	if params.CountOnly && len(idx.Bounds) == 0 && presenceCoversFilter(idx, params.Filter) {
		return root
	}

	// Index verification for count queries: instead of fetching documents to
	// check uncovered filter fields, verify each docId against single-field
	// indexes for those fields. This avoids expensive document fetches.
	//
	// Like the covering fast path above, this skips the residual FilterIter,
	// so the candidate's bounded fields must be EXACTLY represented by their
	// bounds: a field carrying more than one predicate can be PointLookup via
	// the tight channel ({$gte:5,$lte:5,$nin:[5]} collapses to [5,5]) while a
	// bound-LESS conjunct ($nin, $type, $not) still needs the filter — without
	// this gate that conjunct silently vanishes and Count over-counts vs Iter.
	// Mirrors indexCoversFilter condition 2.
	if params.CountOnly && idx.PointLookup && params.FieldBounds != nil &&
		boundedFieldsSinglePredicate(idx, params.Filter) {
		if verifyRoot := buildVerifyChain(params, idx, root); verifyRoot != nil {
			return verifyRoot
		}
	}

	// A group-wise sort under a LIMIT ends the scan with its last group:
	// the stop sees every entry the scan yields, so it goes right above it.
	var stop *GroupStop
	if fields := groupStopFields(params, idx); needSort && fields > 0 {
		stop = &GroupStop{Source: root, Fields: fields, Whole: fields == len(idx.Info.FieldNames)}
		root = stop
	}

	// Compound multikey dedup, BELOW the fetch and every Sort/Limit stage: a
	// doc with arrays in the indexed fields fans out into several entries, and
	// raw entries must not consume TopK/offset/limit slots or duplicate
	// fetches. Single-field indexes get CanonicalKeyDedupIter below instead.
	// See the DocDedupIter doc comment for the placement constraints.
	// A resolved scalar proof makes the stage a provable passthrough — skip
	// it; ScalarProven=false means unknown OR multikey, so the wrap stays.
	if len(idx.Info.FieldPaths) > 1 && !idx.ScalarProven {
		root = &DocDedupIter{Source: root}
	}

	// Fetch documents by docId — share CursorSource between FetchIter and FilterIter
	b.dataCS = CursorSource{Ctx: params.Ctx, Tx: params.Tx, Ns: params.DataNs}
	b.fetchIter = FetchIter{
		Source: root,
		Data:   &b.dataCS,
		Buf:    params.Buf,
	}
	root = &b.fetchIter

	if needFilter {
		b.filterIter = FilterIter{
			Source: root,
			Data:   &b.dataCS, // FilterIter uses Plan.DocParsed from upstream FetchIter
			Filter: params.Filter,
			Buf:    params.Buf,
		}
		root = &b.filterIter
	}

	// Dedup wrap for multi-key safety.
	//
	// Single-field indexes use canonical-key dedup (O(1) memory, streaming,
	// doc-driven — hence above FetchIter) to filter duplicates before the
	// sort/limit stages. Compound indexes were already deduped by the
	// DocDedupIter inserted below the fetch (canonical-key selection across
	// compound tuples is non-trivial, so they dedup by docId
	// in first-occurrence order instead). Exactly one of the two wraps is
	// present per chain; either way the stream reaching SortIter/LimitIter
	// and the consumers is unique-by-doc, and no per-query map is allocated
	// for fully-scalar streams.
	if len(idx.Info.FieldPaths) == 1 {
		root = &CanonicalKeyDedupIter{
			Source:       root,
			Bounds:       dedupBounds,
			FieldPath:    idx.Info.FieldPaths[0],
			Reverse:      reverse,
			FieldReverse: len(idx.Info.Reverse) > 0 && idx.Info.Reverse[0],
			Sparse:       idx.Info.Sparse,
		}
	}

	if needSort && !idx.ExactSort {
		sorter := &SortIter{
			Source: root,
			Data: &CursorSource{
				Ctx: params.Ctx,
				Tx:  params.Tx,
				Ns:  params.DataNs,
			},
			Sorter:      params.Sorter,
			Buf:         params.Buf,
			TopK:        sortTopK(params),
			GroupFields: idx.sortGroupFields(),
		}
		sorter.Stop = stop
		root = sorter
	}

	return root
}

// groupStopFields is the leading index fields a GroupStop above the
// candidate's scan groups by: the chain ends in a group-wise sort under a
// LIMIT, and the scan then ends with the group that fills it. 0 when the
// sort is not group-wise or has no limit: the chain runs the bare scan.
func groupStopFields(params *PlanParams, idx *CBOIndex) int {
	groupFields := idx.sortGroupFields()
	if idx.ExactSort || groupFields == 0 || sortTopK(params) == 0 {
		return 0
	}
	return idx.SortMatchStart + groupFields
}

// buildIndexScanChain constructs the iterator chain for an index scan plan:
// scan the index in sort order, filter, stop at limit. An index that orders
// the whole sort needs no in-memory sort; one that orders its leading fields
// feeds a group-wise sort.
func buildIndexScanChain(params *PlanParams, idx *CBOIndex, needFilter bool) Iterator {
	// Adjust bounds for the docId key suffix (deferred from buildCBOIndexesInto).
	// Applies to unique indexes too — see buildIndexSeekChain.
	if len(idx.Bounds) > 0 {
		idx.Bounds = AdjustBoundsForNonUnique(idx.Bounds)
	}
	// Pre-pad bounds for CanonicalKeyDedupIter (bare field values); padded
	// bounds for IndexIter (full keys) — see buildIndexSeekChain.
	dedupBounds := finalizeIndexBounds(idx)
	reverse := shouldReverse(params.sortFields(), idx)

	var root Iterator = &IndexIter{
		Source: &CursorSource{
			Ctx: params.Ctx,
			Tx:  params.Tx,
			Ns:  idx.Info.Ns,
		},
		IdxInfo:      idx.Info,
		Bounds:       idx.Bounds, // may be nil for full index scan
		Reverse:      reverse,
		PointLookup:  idx.PointLookup,
		FullKeyBound: idx.fullKeyPointBound(),
		ScalarProven: idx.ScalarProven,
	}
	// A group-wise sort under a LIMIT ends the scan with its last group:
	// the stop sees every entry the scan yields, so it goes right above it.
	var stop *GroupStop
	if fields := groupStopFields(params, idx); fields > 0 {
		stop = &GroupStop{Source: root, Fields: fields, Whole: fields == len(idx.Info.FieldNames)}
		root = stop
	}

	// Insert IndexFilterIter when compound index fields cover filter conditions.
	// This filters non-matching entries using the index key tuple before fetching docs.
	coverFilters := coveringFilterFields(idx, params.FieldBounds)
	if len(coverFilters) > 0 {
		root = &IndexFilterIter{
			Source:  root,
			Filters: coverFilters,
		}
	}

	// Compound multikey dedup — see buildIndexSeekChain. Must sit ABOVE
	// IndexFilterIter (per-entry cover verdicts differ across a doc's
	// entries) and below the fetch.
	if len(idx.Info.FieldPaths) > 1 && !idx.ScalarProven {
		root = &DocDedupIter{Source: root}
	}

	// Fetch documents by docId — share CursorSource between FetchIter and FilterIter
	scanDataSrc := &CursorSource{
		Ctx: params.Ctx,
		Tx:  params.Tx,
		Ns:  params.DataNs,
	}
	root = &FetchIter{
		Source: root,
		Data:   scanDataSrc,
		Buf:    params.Buf,
	}

	// Covering elision: when the index-side checks (bound prefix +
	// IndexFilterIter equality fields) fully and exactly represent the
	// filter, the FilterIter re-evaluation is redundant per accepted entry.
	// Same principle as the covering count elision in buildIndexSeekChain;
	// SQLite analog: index-consumed WHERE terms are TERM_CODED and never
	// re-evaluated.
	if needFilter && !indexScanCoversFilter(idx, coverFilters, params.Filter) {
		root = &FilterIter{
			Source: root,
			Data:   scanDataSrc,
			Filter: params.Filter,
			Buf:    params.Buf,
		}
	}

	// Dedup wrap — see buildIndexSeekChain for rationale. Single-field gets
	// the streaming canonical-key dedup here; compound multikey was already
	// deduped by the DocDedupIter below the fetch.
	if len(idx.Info.FieldPaths) == 1 {
		root = &CanonicalKeyDedupIter{
			Source:       root,
			Bounds:       dedupBounds,
			FieldPath:    idx.Info.FieldPaths[0],
			Reverse:      reverse,
			FieldReverse: len(idx.Info.Reverse) > 0 && idx.Info.Reverse[0],
			Sparse:       idx.Info.Sparse,
		}
	}

	// The index provides the whole order, or the order of the groups a
	// group-wise sort finishes.
	if groupFields := idx.sortGroupFields(); !idx.ExactSort && groupFields > 0 {
		sorter := &SortIter{
			Source:      root,
			Data:        scanDataSrc,
			Sorter:      params.Sorter,
			Buf:         params.Buf,
			TopK:        sortTopK(params),
			GroupFields: groupFields,
		}
		sorter.Stop = stop
		root = sorter
	}
	return root
}

// shouldReverse determines if an index scan should go in reverse direction
// based on the sort spec and the index's declared per-field direction.
//
// A forward index scan yields the index's declared per-field directions
// (reverse-flagged fields are stored bitwise-inverted; see index.go
// writeValues). So the scan is FORWARD iff the first matched sort field's
// direction equals the declared direction of the index field it aligns to, and
// REVERSE iff they are opposite. The first matched sort field is always
// fields[0] (IndexSortMatch aligns sortFields[si] → idx.FieldNames[matchStart+si],
// and the matched run is uniform), so reading idx.Reverse[SortMatchStart] is
// sufficient for the whole run. A run that starts at the primary-key column
// (SortMatchStart == len(FieldNames), every declared field pinned) reads past
// Reverse and gets the column's declared direction, ascending.
//
// Note: this is also called for index-SEEK plans whose index orders no part
// of the sort; there the output is re-sorted whole by a SortIter, so the scan
// direction is immaterial and a stale SortMatchStart (0) is harmless.
// Direction is load-bearing when the index provides the order — ExactSort,
// or PartialSort under a group-wise sort, whose plan-time measure of the
// scan's first groups reads it too — and then SortMatchStart is set
// correctly.
func shouldReverse(fields []query.SortField, idx *CBOIndex) bool {
	if len(fields) == 0 {
		return false
	}
	idxRev := false
	if idx != nil {
		ms := idx.SortMatchStart
		if ms >= 0 && ms < len(idx.Reverse) {
			idxRev = idx.Reverse[ms]
		}
	}
	return fields[0].Reverse != idxRev
}

// setPlanRef walks the iterator chain and sets the Plan reference on FilterIter/FetchIter/FullScanIter nodes.
// It stops at SortIter because SortIter collects all docs first, making cached values stale.
func setPlanRef(it Iterator, plan *Plan) {
	switch v := it.(type) {
	case *FilterIter:
		v.Plan = plan
		setPlanRef(v.Source, plan)
	case *FetchIter:
		v.Plan = plan
		setPlanRef(v.Source, plan)
	case *FullScanIter:
		v.Plan = plan
		// don't recurse — FullScanIter is a leaf
	case *SortIter:
		v.Plan = plan
		setPlanRef(v.Source, plan)
	case *IndexFilterIter:
		setPlanRef(v.Source, plan)
	case *LimitIter:
		setPlanRef(v.Source, plan)
	case *CanonicalKeyDedupIter:
		v.Plan = plan
		setPlanRef(v.Source, plan)
	case *DocDedupIter:
		setPlanRef(v.Source, plan) // no Plan field: dedups by docId alone
	case *VectorIter:
		v.Plan = plan
		// leaf — no upstream source
	case *FtsIter:
		v.Plan = plan
		// leaf — no upstream source
	case *FtsProbeIter:
		v.Plan = plan
		setPlanRef(v.Source, plan)
	case *ScoreInjectIter:
		v.Plan = plan
		setPlanRef(v.Source, plan)
	case *VectorScoreIter:
		v.Plan = plan
		setPlanRef(v.Source, plan)
	case *VerifyIter:
		setPlanRef(v.Source, plan)
	}
}

// idBoundsPreferred returns true when id bounds are specific enough that
// direct data-namespace lookups + in-memory sort is cheaper than a full index scan.
func idBoundsPreferred(idBounds query.Bounds) bool {
	if len(idBounds) == 0 {
		return false
	}
	return AllBoundsFixed(idBounds)
}

// AllBoundsFixed returns true if all bounds have Start == End (point lookups).
// A point needs both sides inclusive: Start == End with an exclusive side is
// an EMPTY range (a bracket edge inverted onto itself, e.g. {"$gt":null} on a
// descending index), which the point paths would read as an equality.
func AllBoundsFixed(bounds query.Bounds) bool {
	for _, b := range bounds {
		if len(b.Start) == 0 || !b.StartInclude || !b.EndInclude || !bytes.Equal(b.Start, b.End) {
			return false
		}
	}
	return true
}

// indexCoversFilter reports whether the CountOnly fast path — where index
// bounds alone determine the matching docs and no data fetch (FilterIter) is
// needed — is SOUND for this filter and index. Two conditions must hold:
//
//  1. Every field referenced by the filter is an index field
//     (filterFieldsCoveredBy). Complex nodes (Or/Not/Nor) where field
//     extraction isn't reliable are treated as not covered.
//
//  2. No covered field carries more than one predicate. And.IndexBounds returns
//     a SOUND OVER-APPROXIMATION (a superset of the matches) whenever a field
//     has multiple conjuncts: {a:{$in:[1,2]},$and:[{a:{$gte:5}}]} yields the
//     $in bounds, and a two-sided range {a:{$gte:2,$lte:3}} yields just
//     [2,+inf]. Counting those bounds directly would over-count — the FilterIter
//     the fast path skips is exactly what trims the superset to the real
//     matches (and for ARRAY fields the bounds MUST over-approximate; see
//     query/filter.go:And.IndexBounds). So reject multi-predicate fields here
//     and let the FilterIter path handle them.
//
// Zero-allocation: inline field matching, no maps or slices.
func indexCoversFilter(idx *CBOIndex, filter query.Filter) bool {
	if filter == nil || len(idx.Bounds) == 0 {
		return false
	}
	// Only fields pinned by the CONTIGUOUS bound prefix are actually constrained
	// by the index seek. A filter field that is an index field but lies BEYOND
	// the bound prefix (skip-middle, e.g. {a,c} on index (a,b,c) → BoundFields=1)
	// is NOT enforced by the bounds; counting entries in the bounded range would
	// silently ignore it and over-count. So gate coverage on the bounded prefix
	// only, mirroring buildVerifyChain's FieldNames[:idx.BoundFields].
	boundedFields := idx.Info.FieldNames
	if idx.BoundFields < len(boundedFields) {
		boundedFields = boundedFields[:idx.BoundFields]
	}
	// Condition 1: every filter field is within the bounded index prefix.
	// Returns false on any uncovered field or any complex node (Or/Not/Nor).
	hasFields := false
	if ok := filterFieldsCoveredBy(filter, boundedFields, idx.Info.Reverse, &hasFields); !ok || !hasFields {
		return false
	}
	// Condition 2: reject when any covered field carries >1 predicate, because
	// And.IndexBounds then over-approximates and the fast path skips the
	// FilterIter that would trim the result.
	for _, field := range boundedFields {
		if countFilterFieldPreds(filter, field) > 1 {
			return false
		}
	}
	return true
}

// indexScanCoversFilter reports whether an ordered-scan chain's index-side
// checks fully and exactly represent filter, making the post-fetch FilterIter
// redundant. Two enforcement channels cover a field: the contiguous bound
// prefix (enforced by IndexIter's Bounds, exactly like indexCoversFilter) and
// the IndexFilterIter equality fields (byte-equality on the stored key value;
// coveringFilterFields only emits a field when its bounds are a single fixed
// point, i.e. the predicate's exact image). Entry-level equality implies
// doc-level match under array-element semantics, and per-doc duplicates are
// handled by the dedup wraps that are present regardless of the FilterIter.
// The single-predicate condition rejects fields whose combined bounds
// over-approximate (see indexCoversFilter condition 2).
func indexScanCoversFilter(idx *CBOIndex, coverFilters []IndexFieldFilter, filter query.Filter) bool {
	if filter == nil || len(coverFilters) == 0 {
		return false
	}
	var fields []string
	var reverse []bool
	if len(idx.Bounds) > 0 {
		n := min(idx.BoundFields, len(idx.Info.FieldNames))
		fields = append(fields, idx.Info.FieldNames[:n]...)
		for i := range n {
			reverse = append(reverse, fieldReverse(idx.Info.Reverse, i))
		}
	}
	for _, f := range coverFilters {
		fields = append(fields, idx.Info.FieldNames[f.FieldIdx])
		reverse = append(reverse, fieldReverse(idx.Info.Reverse, f.FieldIdx))
	}
	hasFields := false
	if ok := filterFieldsCoveredBy(filter, fields, reverse, &hasFields); !ok || !hasFields {
		return false
	}
	for _, field := range fields {
		if countFilterFieldPreds(filter, field) > 1 {
			return false
		}
	}
	return true
}

// boundedFieldsSinglePredicate reports whether every field of idx's contiguous
// bound prefix carries at most one predicate in filter — the condition under
// which the bounds exactly represent those fields' constraints and a
// FilterIter-skipping count path (covering count, verify chain) is sound.
func boundedFieldsSinglePredicate(idx *CBOIndex, filter query.Filter) bool {
	boundedFields := idx.Info.FieldNames
	if idx.BoundFields < len(boundedFields) {
		boundedFields = boundedFields[:idx.BoundFields]
	}
	for _, field := range boundedFields {
		if countFilterFieldPreds(filter, field) > 1 {
			return false
		}
	}
	return true
}

// countFilterFieldPreds returns how many leaf predicates in f constrain the
// given field path. A field bound by more than one predicate — two same-field
// conjuncts ({a:{$in:[1,2]},$and:[{a:{$gte:5}}]}) or an inline multi-op
// ({a:{$in:[1,2],$gte:5}}, which parses to a Key wrapping an And) — is NOT
// exactly captured by And.IndexBounds' over-approximation, so indexCoversFilter
// uses this to gate the CountOnly fast path. Zero-allocation.
func countFilterFieldPreds(f query.Filter, field string) int {
	switch ft := f.(type) {
	case query.Key:
		if !ft.PathIs(field) {
			// An object-form $elemMatch on a prefix of the field constrains
			// it through its sub-field, as Key.IndexBounds reads it.
			if cond, sub, ok := ft.ElemMatchSubField(field); ok {
				return countFilterFieldPreds(cond, sub)
			}
			return 0
		}
		// One Key on this field; its inner filter is an And when the field
		// carries several ops inline (e.g. {$in,$gte}), so count those leaves.
		return countInnerPreds(ft.Filter)
	case query.And:
		n := 0
		for _, sub := range ft {
			n += countFilterFieldPreds(sub, field)
		}
		return n
	case *query.And:
		n := 0
		for _, sub := range *ft {
			n += countFilterFieldPreds(sub, field)
		}
		return n
	default:
		return 0
	}
}

// countInnerPreds counts the leaf predicates inside a Key's filter: a bare
// Comp/In is one; an inline And of ops ({a:{$in,$gte}}) is the sum of its
// leaves. The inner filter constrains a single field, so it contains no Keys.
func countInnerPreds(f query.Filter) int {
	switch ft := f.(type) {
	case query.And:
		n := 0
		for _, sub := range ft {
			n += countInnerPreds(sub)
		}
		return n
	case *query.And:
		n := 0
		for _, sub := range *ft {
			n += countInnerPreds(sub)
		}
		return n
	case query.Or:
		return mostInnerPreds(ft)
	case *query.Or:
		return mostInnerPreds(*ft)
	default:
		return 1
	}
}

// mostInnerPreds is the count of the branch of a disjunction that holds the
// most predicates: a branch is one alternative, and a conjunction inside it
// widens as any other.
func mostInnerPreds(branches []query.Filter) int {
	n := 1
	for _, sub := range branches {
		n = max(n, countInnerPreds(sub))
	}
	return n
}

// keyBoundsExact reports whether a Key's index bounds are the exact value
// image of its predicate on a field stored ascending, or inverted when
// reverse — the premise of every FilterIter-skipping path. The widening
// predicates are enumerated by query.IndexBoundsExact; such a Key always
// keeps its residual filter.
func keyBoundsExact(k query.Key, reverse bool) bool {
	return query.IndexBoundsExact(k.Filter, reverse)
}

// fieldReverse reports whether index field i is reverse-flagged; reverse is
// the index's per-field flags, which may be shorter than its field list.
func fieldReverse(reverse []bool, i int) bool {
	return i >= 0 && i < len(reverse) && reverse[i]
}

// filterFieldsCoveredBy walks the filter tree and checks that every referenced
// field name is present in idxFields, with bounds exact for the field's
// direction (reverse aligns with idxFields). Zero-allocation.
func filterFieldsCoveredBy(f query.Filter, idxFields []string, reverse []bool, hasFields *bool) bool {
	switch ft := f.(type) {
	case query.Key:
		name := strings.Join(ft.Path, ".")
		i := slices.Index(idxFields, name)
		if i < 0 || !keyBoundsExact(ft, fieldReverse(reverse, i)) {
			return false
		}
		*hasFields = true
		return true
	case query.And:
		for _, sub := range ft {
			if !filterFieldsCoveredBy(sub, idxFields, reverse, hasFields) {
				return false
			}
		}
		return true
	case *query.And:
		// Symmetric with collectUncoveredFilterFields's pointer arm.
		// query.MustParseCondition produces *query.And for `{"$and":[...]}`
		// (see query/cond_parse.go:103), so without this case the covering-
		// count fast path is silently disabled for $and-spelled filters.
		for _, sub := range *ft {
			if !filterFieldsCoveredBy(sub, idxFields, reverse, hasFields) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

// collectUncoveredFilterFields walks the filter tree and returns field names
// not present in coveredFields (reverse aligns with it). Returns nil if the
// filter contains complex nodes (Or, Not, Nor) that can't be reliably
// field-analyzed, or a covered field whose bounds are not exact.
func collectUncoveredFilterFields(f query.Filter, coveredFields []string, reverse []bool) []string {
	switch ft := f.(type) {
	case query.Key:
		name := strings.Join(ft.Path, ".")
		if i := slices.Index(coveredFields, name); i >= 0 {
			if !keyBoundsExact(ft, fieldReverse(reverse, i)) {
				return nil
			}
			return []string{} // covered
		}
		// An uncovered field is verified through its own index, whose
		// direction is unknown here: a predicate inexact either way
		// disables the chain.
		if !keyBoundsExact(ft, true) {
			return nil
		}
		return []string{name}
	case query.And:
		var result []string
		for _, sub := range ft {
			fields := collectUncoveredFilterFields(sub, coveredFields, reverse)
			if fields == nil {
				return nil
			}
			result = append(result, fields...)
		}
		return result
	case *query.And:
		var result []string
		for _, sub := range *ft {
			fields := collectUncoveredFilterFields(sub, coveredFields, reverse)
			if fields == nil {
				return nil
			}
			result = append(result, fields...)
		}
		return result
	default:
		return nil
	}
}

// buildVerifyChain constructs a chain of VerifyIter instances for count queries
// where the chosen index doesn't cover all filter fields. For each uncovered
// field with an equality bound, it finds a matching single-field non-unique
// index and verifies docIds against it instead of fetching full documents.
// Returns nil if verification is not possible.
func buildVerifyChain(params *PlanParams, idx *CBOIndex, root Iterator) Iterator {
	uncovered := collectUncoveredFilterFields(params.Filter, idx.Info.FieldNames[:idx.BoundFields], idx.Info.Reverse)
	if len(uncovered) == 0 {
		return nil
	}

	current := root
	for _, field := range uncovered {
		bounds, fixed, found := params.FieldBounds.Lookup(field)
		if !found || !fixed || len(bounds) != 1 {
			return nil
		}
		// The field's bounds are ONE of its conjuncts (And.IndexBounds, or
		// the planner's pick among them): verifying that point alone would
		// drop the other conjuncts from the count.
		if countFilterFieldPreds(params.Filter, field) > 1 {
			return nil
		}

		// Find a non-unique single-field index for this field. A sparse index
		// holds no entry for a document missing the field, so it can verify
		// only a predicate that rejects a missing field: probing it for
		// field == null would report "absent" for the documents that match.
		var verifyNs *btree.Namespace
		var verifyReverse bool
		for i := range params.Indexes {
			info := params.Indexes[i].Info
			if info.Unique || len(info.FieldNames) != 1 || info.FieldNames[0] != field {
				continue
			}
			if !info.Sparse || query.GuaranteesPresence(params.Filter, field) {
				verifyNs = info.Ns
				verifyReverse = len(info.Reverse) > 0 && info.Reverse[0]
				break
			}
		}
		if verifyNs == nil {
			return nil
		}

		// The verify index stores its field bitwise-inverted when reverse-declared,
		// so the equality prefix (computed in ascending space) must be inverted to
		// match the stored key bytes; otherwise VerifyIter never finds the entry.
		prefix := bounds[0].Start
		if verifyReverse {
			prefix = invertBytes(prefix)
		}

		current = &VerifyIter{
			Source:   current,
			Tx:       params.Tx,
			VerifyNs: verifyNs,
			Prefix:   prefix,
		}
	}

	return current
}

// isAllFilter returns true if the filter matches everything.
func isAllFilter(f query.Filter) bool {
	_, ok := f.(query.All)
	return ok
}

// BoundsResult stores IndexBounds results for all unique fields, computed once per query.
// All bounds live in one slice; FieldBounds entries point into it by index.
//
// Two channels per field: the WIDE bounds from IndexBounds (the
// sound over-approximation every seek may use) and the TIGHT bounds from
// query.TightIndexBounds (same-field conjuncts intersected — safe for cost
// estimation always, and for seeks only under a fan-out-free proof). For most
// filters the channels are identical and the tight storage stays empty.
type BoundsResult struct {
	Bounds      []query.Bound // flat slice of all WIDE bounds across all fields
	TightBounds []query.Bound // flat slice of tight bounds for fields where they differ
	Fields      []FieldBounds // per-field metadata pointing into Bounds
	// tightFields carries the tight-channel spans, indexed by
	// FieldBounds.TightIdx. Kept out of FieldBounds so the common no-tighten
	// query pays zero struct growth (BoundsResult escapes per query and
	// fieldsBuf is inline — every FieldBounds byte is multiplied by 8).
	tightFields []boundsSpan
	// orderedFields is the ORDERED channel: for a sort field several
	// conjuncts constrain, the lowest-rated conjunct whose bounds keep the
	// index order-providing (OrderKeeping) when that is not the wide pick.
	// The query layer builds a second candidate of the index from it, so the
	// cost model prices the ordered scan against the narrower seek plus an
	// in-memory sort. Indexed by FieldBounds.OrderedIdx; the bounds are the
	// conjunct's own fresh slice (query.ConjunctBounds), kept by header.
	orderedFields []orderedBounds
	boundsBuf     [8]query.Bound
	fieldsBuf     [8]FieldBounds
}

// FieldBounds holds pre-computed bounds for a single filter field.
type FieldBounds struct {
	Field string
	Start int  // start index into BoundsResult.Bounds
	Count int  // number of bounds for this field
	Fixed bool // all bounds are equality (Start == End)

	// TightIdx indexes BoundsResult.tightFields, or -1 when the tight channel
	// is identical to the wide one for this field (also when the tight
	// intersection came out empty: emptiness must NOT be treated as a
	// narrowing by estimation — it is not unsatisfiability under array
	// semantics; the pk-only unsat decision is made at the query layer).
	// int8 packs into Fixed's padding, keeping the struct at its pre-tight
	// size.
	TightIdx int8
	// OrderedIdx indexes BoundsResult.orderedFields, or -1 when no other
	// conjunct keeps the index order (also whenever Build ran without a
	// probe). Packs into the same padding as TightIdx.
	OrderedIdx int8
}

// boundsSpan is a tight-channel span into BoundsResult.TightBounds.
type boundsSpan struct {
	Start int
	Count int
	Fixed bool
}

// orderedBounds is one field's ordered-channel conjunct.
type orderedBounds struct {
	bounds query.Bounds
	fixed  bool
}

// BoundsProbe rates a field's candidate bounds: the index entries a seek over
// them fetches, from the same statistics the cost model prices the chosen
// candidate with (EstimateFieldEntries). ok=false means the statistics cannot
// rate these bounds; BuildWithProbe stops rating the field there and keeps
// the best conjunct so far.
type BoundsProbe func(field string, bs query.Bounds) (entries float64, ok bool)

// Build computes bounds for all unique fields across the given indexes,
// keeping And.IndexBounds' first contributing conjunct per field.
func (br *BoundsResult) Build(indexInfos []*IndexInfo, filter query.Filter) {
	br.BuildWithProbe(indexInfos, filter, nil, nil)
}

// BuildWithProbe is Build with a probe choosing, for a field that several
// same-field conjuncts constrain ({tags:{$all:[a,b]}}, {a:{$gt:1,$lt:9}}),
// the conjunct whose bounds the probe rates lowest as the field's WIDE
// bounds — the one the seek chains, the selectivity estimate and the sort
// gates then all read through Lookup. Each conjunct on its own is a sound
// seek range (query.ConjunctBounds), so the choice changes cost only, never
// rows, and the conjuncts are still never intersected outside the tight
// channel. SQLite builds one WhereLoop per usable WHERE term on a column and
// keeps the cheapest (where.c whereLoopAddBtreeIndex); for a fixed index the
// seek cost is monotone in the entries estimate, so rating the conjuncts
// once per field picks the same loop without a candidate per conjunct —
// except where the conjuncts differ in what the estimate cannot see, the
// index order: ordered (nil when the query has no sort) reports whether a
// field's bounds keep it, and the lowest-rated conjunct that does is kept
// beside the pick as the ORDERED channel (LookupOrdered) for a second
// candidate.
func (br *BoundsResult) BuildWithProbe(indexInfos []*IndexInfo, filter query.Filter, probe BoundsProbe, ordered func(field string, bs query.Bounds) bool) {
	br.Bounds = br.boundsBuf[:0]
	br.TightBounds = nil
	br.tightFields = nil
	br.orderedFields = nil
	br.Fields = br.fieldsBuf[:0]
	// Single-predicate filters can't tighten; skip the per-field tight walk.
	mayTighten := query.MayTighten(filter)
	var custom customBounds
	for _, info := range indexInfos {
		for _, field := range info.FieldNames {
			// Check if already computed
			found := false
			for j := range br.Fields {
				if br.Fields[j].Field == field {
					found = true
					break
				}
			}
			if found {
				continue
			}
			start := len(br.Bounds)
			// countFilterFieldPreds is a zero-alloc pre-check: tight bounds
			// can only differ from wide, and there can only be a conjunct
			// to choose, when THIS field carries more than one predicate —
			// MayTighten alone also fires for multi-FIELD conjunctions
			// ({a:1,b:2}), which would pay an allocating walk per field for
			// an always-equal result.
			multi := mayTighten && countFilterFieldPreds(filter, field) > 1
			var bs, orderedBs query.Bounds
			if multi && probe != nil {
				bs, orderedBs = selectConjuncts(filter, field, probe, ordered, &custom)
			} else {
				bs = custom.canonical(filter, filter.IndexBounds(field, nil))
			}
			br.Bounds = append(br.Bounds, bs...)
			count := len(bs)
			multi = multi && count > 0

			fb := FieldBounds{
				Field:      field,
				Start:      start,
				Count:      count,
				Fixed:      allBoundsFixedNonEmpty(br.Bounds[start:]),
				TightIdx:   -1,
				OrderedIdx: -1,
			}
			if orderedBs != nil && len(br.orderedFields) < 127 {
				fb.OrderedIdx = int8(len(br.orderedFields))
				br.orderedFields = append(br.orderedFields, orderedBounds{
					bounds: orderedBs,
					fixed:  allBoundsFixedNonEmpty(orderedBs),
				})
			}
			if multi && len(br.tightFields) < 127 {
				tight, tEmpty := query.TightIndexBounds(filter, field)
				tight = custom.canonical(filter, tight)
				if !tEmpty && !boundsEqual(tight, bs) {
					fb.TightIdx = int8(len(br.tightFields))
					br.tightFields = append(br.tightFields, boundsSpan{
						Start: len(br.TightBounds),
						Count: len(tight),
						Fixed: allBoundsFixedNonEmpty(tight),
					})
					br.TightBounds = append(br.TightBounds, tight...)
				}
			}
			br.Fields = append(br.Fields, fb)
		}
	}
}

// customBounds puts the bounds of a query that holds a filter of the
// caller's own in the form a plan can walk (query.CustomBounds): sorted and
// merged, clipped, no endpoint padded as a value that is none. The filters
// of the query package return theirs so. Whether the filter holds such a
// one is read once, for the first bounds it gives.
type customBounds struct{ known, holds bool }

func (c *customBounds) canonical(filter query.Filter, bs query.Bounds) query.Bounds {
	if len(bs) == 0 {
		return bs
	}
	if !c.known {
		c.known, c.holds = true, query.HasCustomFilter(filter)
	}
	if !c.holds {
		return bs
	}
	return query.CustomBounds(bs)
}

// selectConjuncts returns the bounds of the same-field conjunct probe rates
// lowest and, when ordered is set and a different conjunct keeps the index
// order, the lowest-rated of those (nil otherwise). The first conjunct is
// And.IndexBounds' pick and stays the answer on a tie, when a conjunct
// cannot be rated (the walk stops there, keeping the best so far) or when
// nothing rates lower — the plan is unchanged wherever the statistics do not
// tell the conjuncts apart. The walk computes each conjunct's bounds once,
// the first of them being the set the wide channel pays for anyway.
func selectConjuncts(filter query.Filter, field string, probe BoundsProbe, ordered func(string, query.Bounds) bool, custom *customBounds) (best, bestOrdered query.Bounds) {
	bestEst, rated := 0.0, false
	orderedEst, orderedRated := 0.0, false
	query.ConjunctBounds(filter, field, func(bs query.Bounds) bool {
		bs = custom.canonical(filter, bs)
		if best == nil {
			best = bs
		}
		est, ok := probe(field, bs)
		if !ok {
			return false
		}
		if !rated || est < bestEst {
			best, bestEst, rated = bs, est, true
		}
		if ordered != nil && (!orderedRated || est < orderedEst) && ordered(field, bs) {
			bestOrdered, orderedEst, orderedRated = bs, est, true
		}
		return true
	})
	if orderedRated && boundsEqual(bestOrdered, best) {
		bestOrdered = nil
	}
	return best, bestOrdered
}

// OrderKeeping reports whether bs lets a single-field index scan over
// possibly multikey data provide the field's sort order in the given
// direction: ascending needs no value cut below (a document surfaces at its
// global MIN element only if no lower cut can hide it), descending none
// above. A type-bracket edge is not a value cut — the query layer opens it
// (widenSortEdges). See sortRunNeedsScalarProof (query.go) for the argument.
//
// A bound reaching into the array bracket ({$type:"array"}, an array
// operand) never keeps the order: it selects whole-array entries, and a
// document matched through its whole-array entry surfaces there even when
// its extreme element lies outside the range — opening the sort-side edge
// cannot bring that element in, so such a bound is a value cut either way.
func OrderKeeping(bs query.Bounds, reverse bool) bool {
	for _, b := range bs {
		if coversArrayBracket(b) {
			return false
		}
		if !reverse && len(b.Start) > 0 && !b.StartIsTypeEdge() ||
			reverse && len(b.End) > 0 && !b.EndIsTypeEdge() {
			return false
		}
	}
	return true
}

// HoldsArrayKeys reports whether a bound of bs cuts the field's range and
// still selects whole-array keys: a document then surfaces at its whole-array
// entry where no element of it lies inside, whatever side the cut is on.
func HoldsArrayKeys(bs query.Bounds) bool {
	for _, b := range bs {
		if (len(b.Start) > 0 || len(b.End) > 0) && coversArrayBracket(b) {
			return true
		}
	}
	return false
}

// coversArrayBracket reports whether a bound in ascending value space selects
// whole-array keys: its range reaches the TypeArray tag from below or starts
// inside the bracket, and ends past the bracket's first key.
func coversArrayBracket(b query.Bound) bool {
	tag := byte(anyenc.TypeArray)
	if len(b.Start) > 0 && b.Start[0] > tag {
		return false
	}
	if len(b.End) == 0 {
		return true
	}
	switch {
	case b.End[0] > tag:
		return true
	case b.End[0] < tag:
		return false
	}
	return len(b.End) > 1 || b.EndInclude
}

// EstimateFieldEntries rates bs as a single-field chain of info: the index
// entries a seek over them fetches, priced as Plan B prices a chosen
// candidate. A unique non-sparse single-field index matches one entry per
// point (uniqueFullKeyDocs); point bounds sum the level-0 sketch counts;
// range bounds interpolate their fraction of the live index through cur, a
// cursor over the index namespace (rangeFraction, as measureRanges does),
// and apply it to the index's entry count — totalDocs when the sketch cannot
// say — or take DefaultRangeSelectivity of it without a cursor. bs is in
// ascending value space; a reverse leading field is transformed to stored
// space first, the space both the sketch keys and the B-tree live in.
// ok=false when the statistics cannot rate the bounds: points without a
// trusted sketch, ranges with neither a sketch nor a cursor.
func EstimateFieldEntries(cur *btree.Cursor, info *IndexInfo, sk *IndexSketch, totalDocs int, bs query.Bounds) (float64, bool) {
	if len(bs) == 0 {
		return 0, false
	}
	bs = ComputeSingleFieldBounds(info, bs)
	sketched := sk != nil
	if allBoundsFixedNonEmpty(bs) {
		if info.Unique && !info.Sparse && len(info.FieldNames) == 1 {
			return float64(len(bs)), true
		}
		if !sketched {
			return 0, false
		}
		var total float64
		for _, b := range bs {
			total += float64(sk.Estimate(0, b.Start))
		}
		return total, true
	}
	entries := float64(max(totalDocs, 1))
	if sketched {
		if n := float64(sk.EntryCount(0)); n > 0 {
			entries = n
		}
	}
	if cur != nil {
		if f := rangeFraction(cur, bs); f > 0 {
			return f * entries, true
		}
	}
	if !sketched {
		return 0, false
	}
	return DefaultRangeSelectivity * entries, true
}

// allBoundsFixedNonEmpty reports whether bs is non-empty and every bound is an
// equality point (Start == End). A field with zero bounds has no equality
// constraint and must not be reported as "fixed" (see AllFixed's godoc).
func allBoundsFixedNonEmpty(bs []query.Bound) bool {
	if len(bs) == 0 {
		return false
	}
	for _, b := range bs {
		if len(b.Start) == 0 || !b.StartInclude || !b.EndInclude || !bytes.Equal(b.Start, b.End) {
			return false
		}
	}
	return true
}

// boundsEqual reports whether two bound sets are identical (count, endpoint
// bytes, inclusivity) — the "tight ≠ wide" test gating tight-channel work.
func boundsEqual(a, b query.Bounds) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].StartInclude != b[i].StartInclude || a[i].EndInclude != b[i].EndInclude ||
			!bytes.Equal(a[i].Start, b[i].Start) || !bytes.Equal(a[i].End, b[i].End) {
			return false
		}
	}
	return true
}

// Lookup returns the WIDE bounds for a field name.
func (br *BoundsResult) Lookup(field string) (bounds query.Bounds, fixed bool, found bool) {
	for i := range br.Fields {
		if br.Fields[i].Field == field {
			s := br.Fields[i].Start
			return br.Bounds[s : s+br.Fields[i].Count], br.Fields[i].Fixed, true
		}
	}
	return nil, false, false
}

// LookupTight returns the TIGHT bounds for a field name, falling back to the
// wide bounds when the channels are identical. Callers own the soundness
// argument: estimation may always use these; seeks may not without a
// fan-out-free proof (see query.TightIndexBounds).
func (br *BoundsResult) LookupTight(field string) (bounds query.Bounds, fixed bool, found bool) {
	for i := range br.Fields {
		if br.Fields[i].Field == field {
			ti := br.Fields[i].TightIdx
			if ti < 0 {
				s := br.Fields[i].Start
				return br.Bounds[s : s+br.Fields[i].Count], br.Fields[i].Fixed, true
			}
			tf := br.tightFields[ti]
			return br.TightBounds[tf.Start : tf.Start+tf.Count], tf.Fixed, true
		}
	}
	return nil, false, false
}

// TightDiffers reports whether the tight channel differs from the wide one
// for any of the given fields.
func (br *BoundsResult) TightDiffers(fields []string) bool {
	if len(br.tightFields) == 0 {
		return false
	}
	for _, field := range fields {
		for i := range br.Fields {
			if br.Fields[i].Field == field {
				if br.Fields[i].TightIdx >= 0 {
					return true
				}
				break
			}
		}
	}
	return false
}

// LookupOrdered returns the ORDERED channel for a field — the lowest-rated
// conjunct keeping the index order (see BuildWithProbe) — falling back to the
// wide bounds when there is none.
func (br *BoundsResult) LookupOrdered(field string) (bounds query.Bounds, fixed bool, found bool) {
	for i := range br.Fields {
		if br.Fields[i].Field == field {
			oi := br.Fields[i].OrderedIdx
			if oi < 0 {
				s := br.Fields[i].Start
				return br.Bounds[s : s+br.Fields[i].Count], br.Fields[i].Fixed, true
			}
			of := br.orderedFields[oi]
			return of.bounds, of.fixed, true
		}
	}
	return nil, false, false
}

// OrderedDiffers reports whether the ordered channel differs from the wide
// one for any of the given fields.
func (br *BoundsResult) OrderedDiffers(fields []string) bool {
	if len(br.orderedFields) == 0 {
		return false
	}
	for _, field := range fields {
		for i := range br.Fields {
			if br.Fields[i].Field == field {
				if br.Fields[i].OrderedIdx >= 0 {
					return true
				}
				break
			}
		}
	}
	return false
}

// FieldCount returns the number of unique filter fields.
func (br *BoundsResult) FieldCount() int {
	return len(br.Fields)
}

// AllFixed returns true if all fields have equality (fixed point) bounds.
func (br *BoundsResult) AllFixed() bool {
	if len(br.Fields) == 0 {
		return false
	}
	for i := range br.Fields {
		if !br.Fields[i].Fixed {
			return false
		}
	}
	return true
}

// invertBytes returns a fresh bitwise-NOT of b (nil for empty input).
func invertBytes(b []byte) []byte {
	if len(b) == 0 {
		return nil
	}
	if len(b) == 1 {
		return invTag[b[0]]
	}
	out := make([]byte, len(b))
	for i, c := range b {
		out[i] = ^c
	}
	return out
}

// invTag[t] is the one-byte inverted form of tag t and succTag[t] its
// successor — the two shapes a bracket/type edge takes in stored space. Static
// so a descending-index plan does not allocate per edge; cap == len, so the
// pad appends downstream reallocate instead of writing into the table.
var invTag, succTag = func() (inv, succ [256][]byte) {
	for i := range inv {
		inv[i] = []byte{^byte(i)}
		succ[i] = []byte{byte(i) + 1}
	}
	return inv, succ
}()

// prefixSuccessor is query.PrefixSuccessor with the one-byte case served
// from succTag (an all-0xFF one-byte prefix has no successor, as there).
func prefixSuccessor(p []byte) []byte {
	if len(p) == 1 && p[0] != 0xff {
		return succTag[p[0]]
	}
	return query.PrefixSuccessor(p)
}

// transformReverseBounds maps per-field bounds from ascending value space into
// the inverted (stored) byte space used for a reverse-flagged index field.
// Inversion reverses byte order, so each bound's Start/End are inverted AND
// swapped, and the inclusivity flags swap with them. An open ascending end
// (empty End, +inf) becomes an open stored start (empty Start), and vice versa.
// Because the per-bound Start keys change, the result is re-sorted so
// IndexIter walks the bounds in cursor order (relevant for $in / $ne, which
// produce multiple bounds). A FRESH slice is always returned — the input
// (which aliases BoundsResult) is never mutated, so ascending-space readers
// such as calculateSelectivity remain correct.
//
// The sort key is compareInvertedStart, NOT plain bytes.Compare: anyenc
// encodings are prefix-free except across the NUL escape (enc(v) is a
// byte-prefix of enc(v+"\x00…")), and bitwise inversion preserves the prefix
// relation without reversing it. The v+"\x00…" continuation group lives at
// inv(enc(v))‖0x00…, BELOW every key of the v group (which continues with a
// byte >= 0x01) — so the bound with the LONGER inverted Start selects the
// SMALLER stored keys and must be walked first, the opposite of what a plain
// byte compare on bare Starts yields. The input arrives merged (ascending
// SortAndMerge upstream) and inversion preserves disjointness, so no merge
// pass is needed — and Bounds.SortAndMerge must not run here, since its
// bytes.Compare ordering is exactly the wrong order for prefix-related
// Starts.
func transformReverseBounds(bs query.Bounds) query.Bounds {
	if len(bs) == 0 {
		return bs
	}
	out := make(query.Bounds, 0, len(bs))
	for _, b := range bs {
		nb := query.Bound{
			Start:        invertBytes(b.End),
			End:          invertBytes(b.Start),
			StartInclude: b.EndInclude,
			EndInclude:   b.StartInclude,
		}
		// An inclusive ascending Start whose bytes are an INCOMPLETE value
		// encoding — a mid-value prefix, as emitted by TypeFilter (bare type
		// tag) and Regexp (tag + string prefix, no EOS) — does not survive
		// inversion as an inclusive End: inversion reverses divergent-byte
		// order but preserves the prefix-extension relation, so every key the
		// prefix is meant to admit sorts ABOVE inv(prefix). The downstream
		// inclusive-End pad (AdjustBoundsForNonUnique's 0xFF append) only
		// rescues continuations that can never be 0xFF — true at tuple
		// boundaries, where the next byte is a docId/next-field tag or a
		// 0x00 escape tail, but false mid-value, where the continuation is
		// inverted payload: a raw 0x00 payload byte (a 1970s ObjectID
		// timestamp, a float ≤ -~9e307, the EOS of an empty string) inverts
		// to 0xFF and the key escapes the padded End — silently dropping
		// rows. Map the prefix to its exact stored-space upper bound instead:
		// the successor of the inverted prefix, exclusive. Complete-value
		// Starts keep the plain inverted End: their continuations obey the
		// tuple-boundary invariant, and the 0xFF pad both admits them and
		// deliberately excludes ascending 0xFF escape tails.
		//
		// The transformed endpoints stay slightly OVER-approximate after the
		// downstream pads (padReverseBounds widens both the exclusive-Start
		// 0xFF pad and this exclusive End with 0x01): a handful of
		// adjacent-value keys can enter the scan and are rejected by the
		// residual FilterIter. Any future exactness-based residual elision
		// must therefore treat prefix-derived bounds as INEXACT.
		//
		// One prefix has no successor form: a whole value and the 0xFF that
		// continues it across a NUL (a $regex prefix that ends in one). Its
		// successor is inv(value)‖0x01, the least key of the value itself,
		// which the 0x01 pad then admits to the dedup's bounds while the scan
		// stops short of every entry of the value: a document elected on
		// that element was dropped. The keys from such a prefix on are the
		// keys past the value's own, so it is the exclusive Start at the
		// value, whose pad separates exactly those.
		startEdge, endEdge := false, false
		if b.StartInclude && len(b.Start) > 0 && anyenc.ValidateRaw(b.Start) != nil {
			if n := len(b.Start) - 1; b.Start[n] == 0xff && anyenc.ValidateRaw(b.Start[:n]) == nil {
				nb.End = nb.End[:n:n]
			} else {
				nb.End = prefixSuccessor(nb.End)
				endEdge = len(b.Start) == 1 // a bare tag's successor is exact as-is
			}
			nb.EndInclude = false
		}
		// The mirror image for an EXCLUSIVE ascending End that is a bare type
		// tag — a bracket edge (Comp.IndexBounds: $gt X ends at <next tag>) or
		// TypeFilter's upper edge. As an exclusive inverted Start the bare
		// inv(tag) admits every key extending it, i.e. the whole excluded
		// type; the exclusive-Start 0xFF pad narrows the SCAN back, but the
		// pre-pad bounds also feed CanonicalKeyDedupIter, which would then
		// elect an element of that type as a doc's canonical entry and wait
		// for a key the scan never yields — dropping the doc. The exact
		// stored-space form is the successor of the inverted tag, inclusive:
		// every key of the admitted types and nothing else. It is marked as a
		// type edge: padReverseBounds must not append its key-suffix pad
		// (a +0x01 would drop keys whose first inverted payload byte is 0x00,
		// including after tuple concatenation) and compareInvertedStart must
		// order it bytewise — it is a prefix of every key of the admitted
		// type, not of an escape-continuation group.
		if !b.EndInclude && len(b.End) == 1 {
			nb.Start = prefixSuccessor(nb.Start)
			nb.StartInclude = true
			startEdge = true
		}
		out = append(out, nb.WithTypeEdges(startEdge, endEdge))
	}
	slices.SortStableFunc(out, compareInvertedStart)
	return out
}

// compareInvertedStart orders inverted-space bound Starts in stored-key order.
// An empty Start is -inf. For prefix-related Starts the longer one selects the
// smaller stored keys (the escape-continuation group sorts below the base
// value's own entries in inverted space) and therefore comes first; diverging
// Starts compare bytewise as usual.
// A type-edge Start (the successor form transformReverseBounds emits) is a
// prefix of every key of the admitted type and sits at that region's
// beginning, so it compares bytewise like any other key.
func compareInvertedStart(ab, bb query.Bound) int {
	a, b := ab.Start, bb.Start
	switch {
	case len(a) == 0 && len(b) == 0:
		return 0
	case len(a) == 0:
		return -1
	case len(b) == 0:
		return 1
	}
	if len(a) != len(b) && !ab.StartIsTypeEdge() && !bb.StartIsTypeEdge() {
		if bytes.HasPrefix(b, a) {
			return 1 // a is the shorter prefix: its group starts above b's
		}
		if bytes.HasPrefix(a, b) {
			return -1
		}
	}
	return bytes.Compare(a, b)
}

// padReverseBounds makes inverted-space bounds exact in the presence of
// anyenc escape continuations. The anyenc encoding of value v is a byte
// prefix of the encoding of strings v+"\x00..." (see anyenc/escape.go); in
// inverted space those continuation keys read inv(enc(v)) followed by 0x00,
// while every key whose field value IS v continues with a byte >= 0x01 (a
// docId or next-field type tag, possibly inverted). Without padding, a
// closed stored-space Start at inv(enc(v)) wrongly admits the v+"\x00..."
// group (ascending values > v), and an open End at inv(enc(v)) wrongly
// rejects it:
//
//   - Start inclusive (asc Eq/Lte boundary): pad to inv(enc(v))+0x01 — keeps
//     the whole v group, drops the 0x00 continuations.
//   - Start exclusive (asc Lt boundary): pad to inv(enc(v))+0xFF inclusive —
//     drops the v group AND its 0x00 continuations (both are >= v), keeps
//     every smaller value (they diverge above inv(enc(v)) earlier).
//   - End exclusive (asc Gt boundary): pad to inv(enc(v))+0x01, still
//     exclusive — admits the 0x00 continuations (values > v), drops the
//     v group.
//   - End inclusive (asc Gte/Eq boundary): leave as is —
//     AdjustBoundsForNonUnique appends 0xFF, which already admits both.
//
// Only the LAST chained field of an index bound may be padded: earlier
// (fixed, equality) fields are used as exact byte prefixes that later field
// bounds are concatenated to.

// finalizeIndexBounds applies the bound-normalization sequence every scanning
// chain must share — seek and scan plans have to select identical rows for
// the same query, so this order lives in exactly one place:
//
//	pad the reverse tail (escape-exact full keys for IndexIter), then
//	coalesce overlapping compound tuples (MergeOverlappingBounds; only after
//	the pad is its plain byte sort stored-key order — a bare inverted Start
//	is a byte-prefix of its escape-continuation group and would sort wrongly).
//
// Returns the padded bounds, which CanonicalKeyDedupIter tests elements
// against as least keys (enc(elem)‖0x01) — the same key set IndexIter walks,
// so a canonical election is always an entry the scan emits.
func finalizeIndexBounds(idx *CBOIndex) (dedupBounds query.Bounds) {
	idx.Bounds = padBoundsForTail(idx)
	switch {
	case idx.BoundFields > 1:
		idx.Bounds = MergeOverlappingBounds(idx.Bounds)
	case keysOverlap(idx.Bounds):
		// One field's bounds are disjoint as values, and as keys where
		// each padded endpoint is a value. An inclusive End that is none,
		// the bare tag or the prefix a filter of the caller's own may
		// give, is padded over the keys that begin with it, the next
		// bound's among them. Merged on a copy: the list aliases the
		// plan's bounds.
		idx.Bounds = MergeOverlappingBounds(slices.Clone(idx.Bounds))
	}
	return idx.Bounds
}

// keysOverlap reports whether two neighbours of a list of key-space bounds
// overlap, or stand out of order: a scan that walks the list bound by bound
// would yield an entry twice.
func keysOverlap(bs query.Bounds) bool {
	for i := 1; i < len(bs); i++ {
		if bytes.Compare(bs[i-1].Start, bs[i].Start) > 0 || boundsOverlap(&bs[i-1], &bs[i]) {
			return true
		}
	}
	return false
}

// padBoundsForTail pads the bound chain's final field for exact full-key
// scans: padReverseBounds when that field is reverse-flagged, padForwardBounds
// otherwise. Call it only for the CHOSEN index, after AdjustBoundsForNonUnique
// and after PointLookup/sketch estimation (both read the raw bound bytes).
func padBoundsForTail(idx *CBOIndex) query.Bounds {
	n := idx.BoundFields
	if n == 0 || len(idx.Bounds) == 0 {
		return idx.Bounds
	}
	if n <= len(idx.Reverse) && idx.Reverse[n-1] {
		return padReverseBounds(idx.Bounds)
	}
	return padForwardBounds(idx.Bounds)
}

// padForwardBounds makes an ascending-space EXCLUSIVE Start exact on full
// keys. Every entry key is enc(v) followed by more bytes (next field or
// docId), so a bare exclusive Start at enc(v) admits the whole v group:
// IndexIter's seek lands on enc(v)‖suffix, which is not byte-equal to the
// bound and is never skipped. That is harmless under a residual FilterIter and
// WRONG where the residual is elided (indexScanCoversFilter): $gt v and $ne v
// returned the v rows. Pad to enc(v)‖0xFF inclusive: v's own entries continue
// with a type tag or docId byte (< 0xFF) and fall below the pad; the escape
// continuations enc(v)‖0xFF… (ascending values GREATER than v, see
// anyenc/escape.go) stay admitted; every other greater value diverges from
// enc(v) earlier. Mirrors padReverseBounds' exclusive-Start rule. Inclusive
// Starts and Ends are already exact (AdjustBoundsForNonUnique pads the
// inclusive End).
func padForwardBounds(bs query.Bounds) query.Bounds {
	padded := false
	for i := range bs {
		if len(bs[i].Start) > 0 && !bs[i].StartInclude {
			padded = true
			break
		}
	}
	if !padded {
		return bs
	}
	// Fresh Bound structs: callers keep the unpadded slice for consumers that
	// test bare field values (CanonicalKeyDedupIter). The append extends or
	// reallocates, never rewriting the original Start bytes.
	out := make(query.Bounds, len(bs))
	for i, b := range bs {
		if len(b.Start) > 0 && !b.StartInclude {
			b = b.PadExclusiveStart()
		}
		out[i] = b
	}
	return out
}

func padReverseBounds(bs query.Bounds) query.Bounds {
	// Fresh Bound structs: callers keep the unpadded slice for consumers that
	// test bare field values (CanonicalKeyDedupIter), so the originals must
	// not be mutated. The byte appends below leave the original Start/End
	// slices' contents untouched (they extend or reallocate).
	out := make(query.Bounds, len(bs))
	copy(out, bs)
	bs = out
	for i := range bs {
		b := &bs[i]
		// A type-edge endpoint (transformReverseBounds' successor form) is
		// exact as it stands: there is no escape continuation to separate
		// from, and a +0x01 pad would drop keys whose first inverted payload
		// byte is 0x00 — after tuple concatenation as much as on its own.
		if len(b.Start) > 0 && !b.StartIsTypeEdge() {
			if b.StartInclude {
				b.Start = append(b.Start, 0x01)
			} else {
				b.Start = append(b.Start, 0xff)
				b.StartInclude = true
			}
		}
		if len(b.End) > 0 && !b.EndInclude && !b.EndIsTypeEdge() {
			b.End = append(b.End, 0x01)
		}
	}
	return bs
}

// ComputeIndexBounds computes combined tuple bounds for an index
// using pre-computed per-field WIDE bounds from BoundsResult.
func ComputeIndexBounds(idx *IndexInfo, br *BoundsResult) (query.Bounds, int) {
	return computeIndexBounds(idx, br.Lookup, len(idx.FieldNames))
}

// ComputeIndexBoundsTight is the tight-channel variant, built from
// BoundsResult.LookupTight. Its result is for cost ESTIMATION only (CBOIndex
// EstBounds): feeding it to a seek requires the fan-out-free proof documented
// on query.TightIndexBounds.
func ComputeIndexBoundsTight(idx *IndexInfo, br *BoundsResult) (query.Bounds, int) {
	return computeIndexBounds(idx, br.LookupTight, len(idx.FieldNames))
}

// ComputeSingleFieldBounds is the single-field chain for explicit logical
// bounds: the stored-space transform when the field is reverse-declared, the
// bounds as given otherwise. The query layer's sort-edge widening feeds it an
// opened view of the sort field; the caller owns the soundness argument.
func ComputeSingleFieldBounds(idx *IndexInfo, bs query.Bounds) query.Bounds {
	if len(idx.Reverse) > 0 && idx.Reverse[0] {
		return transformReverseBounds(bs)
	}
	return bs
}

// BoundsLookup resolves a field's bounds in one BoundsResult channel
// (Lookup, LookupTight, LookupOrdered).
type BoundsLookup func(field string) (bounds query.Bounds, fixed bool, found bool)

// ComputeIndexBoundsFrom builds the chain over the first maxFields index
// fields from the given channel; the caller owns the channel's soundness
// argument.
func ComputeIndexBoundsFrom(idx *IndexInfo, lookup BoundsLookup, maxFields int) (query.Bounds, int) {
	return computeIndexBounds(idx, lookup, maxFields)
}

// compoundScratch holds a compound chain's tuple keys and the bound sets of
// its first two levels; the chain's result aliases it.
type compoundScratch struct {
	arena  [256]byte
	result [4]query.Bound
	ext    [4]query.Bound
}

func computeIndexBounds(idx *IndexInfo, lookup BoundsLookup, maxFields int) (query.Bounds, int) {
	type fieldBound struct {
		bounds query.Bounds
		fixed  bool
	}

	var chainBuf [4]fieldBound // stack-allocated for typical compound indexes
	chain := chainBuf[:0]
	if maxFields > len(idx.FieldNames) {
		maxFields = len(idx.FieldNames)
	}
	for _, field := range idx.FieldNames[:maxFields] {
		fb, fixed, found := lookup(field)
		if !found || len(fb) == 0 {
			break
		}
		if len(chain) < len(chainBuf) {
			chain = append(chain, fieldBound{bounds: fb, fixed: fixed})
		}
		if !fixed {
			break
		}
	}

	if len(chain) == 0 {
		return nil, 0
	}

	chainLen := len(chain)

	// Reverse-flagged fields are stored bitwise-inverted, so their per-field
	// bounds (computed in ascending value space by query/filter.go) must be
	// transformed into the inverted (stored) byte space before being used to
	// seek or concatenated into a compound tuple bound. transformReverseBounds
	// returns a FRESH slice, so the aliased BoundsResult (read by selectivity in
	// ascending space) is never mutated.
	for i := range chain {
		if i < len(idx.Reverse) && idx.Reverse[i] {
			chain[i].bounds = transformReverseBounds(chain[i].bounds)
		}
	}

	// Single-field index: return bounds directly (transformed above if reverse,
	// otherwise the cached ascending bounds — no copy needed).
	if len(chain) == 1 {
		return chain[0].bounds, chainLen
	}

	// Compound index: build combined tuple bounds using an arena to avoid
	// per-tuple heap allocs. Each sub-slice reserves 1 extra cap byte so
	// AdjustBoundsForNonUnique can append 0xff in-place. The result aliases
	// the scratch, so it lives on the heap: one allocation for the whole
	// two-field chain, a further one per field beyond.
	scratch := new(compoundScratch)
	arena := scratch.arena[:0]
	result := query.Bounds(scratch.result[:0])
	for _, b := range chain[0].bounds {
		result = append(result, b)
	}

	for i := 1; i < len(chain); i++ {
		if !chain[i-1].fixed {
			break
		}
		var extended query.Bounds
		if i == 1 {
			extended = scratch.ext[:0]
		} else {
			var extBuf [4]query.Bound
			extended = extBuf[:0]
		}
		for _, prev := range result {
			for _, cur := range chain[i].bounds {
				eb := query.Bound{
					StartInclude: cur.StartInclude,
					EndInclude:   cur.EndInclude,
				}
				if len(cur.Start) > 0 {
					off := len(arena)
					arena = append(arena, prev.Start...)
					arena = append(arena, cur.Start...)
					n := len(arena) - off
					arena = append(arena, 0)
					eb.Start = anyenc.Tuple(arena[off : off+n : off+n+1])
				} else {
					off := len(arena)
					arena = append(arena, prev.Start...)
					// A bare prev.Start ending in an INVERTED field encoding
					// admits that value's escape-continuation group, which
					// lives at inv(enc(v))‖0x00… — ascending values GREATER
					// than v that this tuple's range must not select. Append
					// 0x01 to start above the continuations while keeping the
					// whole v group (every v key continues with a byte >=
					// 0x01) — the same rule padReverseBounds applies to a
					// reverse tail and CoverIter applies to its seek prefix.
					if i-1 < len(idx.Reverse) && idx.Reverse[i-1] && len(prev.Start) > 0 {
						arena = append(arena, 0x01)
					}
					n := len(arena) - off
					arena = append(arena, 0)
					eb.Start = anyenc.Tuple(arena[off : off+n : off+n+1])
					eb.StartInclude = true
				}
				if len(cur.End) > 0 {
					off := len(arena)
					arena = append(arena, prev.End...)
					arena = append(arena, cur.End...)
					n := len(arena) - off
					arena = append(arena, 0)
					eb.End = anyenc.Tuple(arena[off : off+n : off+n+1])
					// The last field's edge marks are the tuple's: the pads and
					// the inverted-Start order key on them (see padReverseBounds).
					eb = eb.WithTypeEdges(len(cur.Start) > 0 && cur.StartIsTypeEdge(), cur.EndIsTypeEdge())
				} else {
					off := len(arena)
					arena = append(arena, prev.End...)
					arena = append(arena, 0xff)
					n := len(arena) - off
					arena = append(arena, 0)
					eb.End = anyenc.Tuple(arena[off : off+n : off+n+1])
					eb.EndInclude = true
				}
				extended = append(extended, eb)
			}
		}
		result = extended
	}

	return result, chainLen
}

// HasExactFieldPrefix reports whether the stored index key k begins with the
// encoded field prefix p as COMPLETE field values. bytes.HasPrefix alone is
// not enough: the anyenc encoding of value v is a byte prefix of the encoding
// of v+"\x00..." (escaped NUL, see anyenc/escape.go), and such a key continues
// with the escape tail — 0xFF after an ascending field, 0x00 after an
// inverted (descending) one — while every key whose value IS v continues with
// a docId/next-field type tag (0x01..0x0C or 0xF3..0xFE). lastFieldInverted
// is the direction of the final field covered by p.
func HasExactFieldPrefix(k, p []byte, lastFieldInverted bool) bool {
	if !bytes.HasPrefix(k, p) {
		return false
	}
	if len(k) == len(p) {
		return true
	}
	cont := byte(0xff)
	if lastFieldInverted {
		cont = 0x00
	}
	return k[len(p)] != cont
}

// AdjustBoundsForNonUnique adjusts End bounds in-place for non-unique indexes
// by appending 0xff to capture all docId suffixes.
func AdjustBoundsForNonUnique(bounds query.Bounds) query.Bounds {
	return bounds.PadInclusiveEnds()
}

// boundsOverlap reports whether b intersects a in key space, given that a
// sorts at or before b by Start. An empty End is +inf; an equal boundary key
// is shared only when both sides include it.
func boundsOverlap(a, b *query.Bound) bool {
	if len(a.End) == 0 {
		return true
	}
	switch c := bytes.Compare(b.Start, a.End); {
	case c < 0:
		return true
	case c == 0:
		return a.EndInclude && b.StartInclude
	default:
		return false
	}
}

// MergeOverlappingBounds sorts key-space bounds ascending by Start and
// coalesces every overlapping pair into its hull. IndexIter walks the bound
// list sequentially and requires it ordered and pairwise disjoint — bounds
// that are disjoint per FIELD can still overlap after compound-tuple
// concatenation, because anyenc string encodings are not prefix-free across
// the NUL escape (enc(v) is a byte-prefix of enc(v+"\x00…")): the 0xff pad
// after a shorter tuple then covers keys the next tuple's range also selects,
// and a shared entry is emitted twice (duplicate rows, double-applied
// modifiers, ErrDocNotFound on delete). Coalescing only ever WIDENS a bound —
// the residual filter rejects the extra keys; it can never drop one.
//
// Callers run this in place on compound chains (BoundFields > 1) only:
// single-field bound lists alias a shared window into BoundsResult.Bounds
// and must not be reordered or compacted in place. They are disjoint as a
// rule (one bound per family member, no concatenation) and are merged on a
// copy where they are not (finalizeIndexBounds).
//
// Deliberately NOT query.Bounds.SortAndMerge: that operates on ascending
// VALUE-space bounds and differs at shared boundaries (it keeps the first
// bound's EndInclude on equal Ends instead of OR-ing, and merges
// touching-adjacent bounds — which here would widen a half-open pair into
// covering a key neither side selects). This one runs on padded KEY-space
// tuples and coalesces only genuine overlaps.
func MergeOverlappingBounds(bounds query.Bounds) query.Bounds {
	if len(bounds) < 2 {
		return bounds
	}
	slices.SortStableFunc(bounds, func(a, b query.Bound) int {
		return bytes.Compare(a.Start, b.Start)
	})
	out := bounds[:1]
	for i := 1; i < len(bounds); i++ {
		cur := &out[len(out)-1]
		next := &bounds[i]
		if !boundsOverlap(cur, next) {
			out = append(out, *next)
			continue
		}
		// Hull: Start stays cur's (sorted first; on equal Starts the include
		// flags are OR-ed), End becomes the larger of the two.
		if bytes.Equal(cur.Start, next.Start) {
			cur.StartInclude = cur.StartInclude || next.StartInclude
		}
		switch {
		case len(cur.End) == 0:
			// already +inf
		case len(next.End) == 0:
			cur.End, cur.EndInclude = nil, false
		default:
			if c := bytes.Compare(next.End, cur.End); c > 0 {
				cur.End, cur.EndInclude = next.End, next.EndInclude
				*cur = cur.WithTypeEdges(cur.StartIsTypeEdge(), next.EndIsTypeEdge())
			} else if c == 0 {
				cur.EndInclude = cur.EndInclude || next.EndInclude
			}
		}
	}
	return out
}

// IndexSortMatch checks if an index covers the sort fields.
// equalityPrefix is the number of leading index fields pinned by equality filters;
// these can be skipped when matching sort fields since they're constant within a range.
//
// The index has one column more than it declares: every key ends with the
// document's primary key (index.go putEntries: Tuple(fields..., docId), the
// docId never inverted), so the primary key is matched as the column after
// FieldNames, declared ascending — SQLite's shape, where the rowid is the last
// column of every index (build.c, aiColumn[nKeyCol] = XN_ROWID). A forward
// scan yields it ascending within equal declared fields, a reverse scan
// descending, under the same uniformity rule as the declared fields. Once the
// sort reaches the primary key the rows are distinct from there, so the sort
// fields after it are satisfied whatever they are (SQLite's isOrderDistinct).
//
// matchStart is the index-field position where the matched sort run begins
// (0 for a prefix match, or equalityPrefix when the equality-pinned start wins;
// len(FieldNames) when every declared field is pinned and the sort starts at
// the primary key). shouldReverse uses it to read the declared direction of
// the first matched field (idx.Reverse[matchStart], ascending past the
// declared fields) and pick the scan direction. It defaults to 0, which is
// correct when no equality prefix shifts the match.
func IndexSortMatch(idx *IndexInfo, sortFields []query.SortField, equalityPrefix int) (exactSort, partialSort bool, matchStart int) {
	exactSort, partialSort, matchStart, _ = IndexSortMatchCount(idx, sortFields, equalityPrefix)
	return exactSort, partialSort, matchStart
}

// sortsByPk reports whether the sort field is the primary key: named as it
// and, when it carries a path, reading that one field.
func sortsByPk(sf query.SortField, pk string) bool {
	return sf.Field == pk && (len(sf.Path) == 0 || (len(sf.Path) == 1 && sf.Path[0] == pk))
}

// IndexSortMatchCount is IndexSortMatch with the length of the matched run:
// the number of leading sort fields a scan of the index yields in order.
// For a partial match these are the fields a group-wise sort groups by.
func IndexSortMatchCount(idx *IndexInfo, sortFields []query.SortField, equalityPrefix int) (exactSort, partialSort bool, matchStart, matched int) {
	if len(sortFields) == 0 || len(idx.FieldNames) == 0 {
		return false, false, 0, 0
	}
	pk := idx.PrimaryKey
	if pk == "" {
		pk = "id"
	}
	nCols := len(idx.FieldNames) + 1 // the declared fields, then the primary key
	matchAt := func(start int) int {
		if start < 0 || start >= nCols {
			return 0
		}
		match := 0
		modeSet := false
		sameMode := false // true: idx dir == sort dir, false: idx dir != sort dir
		for si, sf := range sortFields {
			ii := start + si
			if ii >= nCols {
				break
			}
			onPk := ii == len(idx.FieldNames)
			if onPk {
				if !sortsByPk(sf, pk) {
					break
				}
			} else if idx.FieldNames[ii] != sf.Field ||
				(len(sf.Path) > 0 && ii < len(idx.FieldPaths) && !slices.Equal(sf.Path, idx.FieldPaths[ii])) {
				// The sort reads the document along Path: a field named
				// alike that it reaches another way is not the index's. A
				// field that carries no path, as a custom sorter may
				// declare it, is matched by its name.
				break
			}
			// Reverse-flagged fields are stored bitwise-inverted (index.go
			// writeValues), so a forward index scan yields the index's declared
			// per-field directions. A sort field is "in the same direction" as a
			// forward scan iff the index's declared direction equals the sort's
			// direction. The whole matched run must be uniform under this
			// relation: an all-same run is served by a forward scan, an
			// all-opposite run by a reverse scan, and a run that is mixed
			// relative to the declared directions (e.g. Sort(a,b) on an (a,-b)
			// index) breaks here and falls back to an in-memory sort. The
			// primary-key column is never inverted: declared ascending.
			idxRev := false
			if !onPk && ii < len(idx.Reverse) {
				idxRev = idx.Reverse[ii]
			}
			curSame := idxRev == sf.Reverse
			if !modeSet {
				sameMode = curSame
				modeSet = true
			} else if curSame != sameMode {
				break
			}
			match++
			if onPk {
				// Distinct rows from here: the rest of the sort never reorders them.
				return len(sortFields)
			}
		}
		return match
	}

	bestMatch := matchAt(0)
	bestStart := 0
	if equalityPrefix > 0 && equalityPrefix < nCols {
		if m := matchAt(equalityPrefix); m > bestMatch {
			bestMatch = m
			bestStart = equalityPrefix
		}
	}

	if bestMatch == 0 {
		return false, false, 0, 0
	}
	if bestMatch == len(sortFields) {
		return true, false, bestStart, bestMatch
	}
	return false, true, bestStart, bestMatch
}

// coveringFilterFields identifies non-bound index fields that have equality
// filter conditions, allowing IndexFilterIter to check them from the key tuple.
func coveringFilterFields(idx *CBOIndex, fieldBounds *BoundsResult) []IndexFieldFilter {
	if fieldBounds == nil || len(idx.Info.FieldNames) <= idx.BoundFields {
		return nil
	}

	var filters []IndexFieldFilter
	end := len(idx.Info.FieldNames)
	if idx.UsableFields > 0 && idx.UsableFields < end {
		end = idx.UsableFields
	}
	for fi := idx.BoundFields; fi < end; fi++ {
		fieldName := idx.Info.FieldNames[fi]
		bounds, fixed, found := fieldBounds.Lookup(fieldName)
		if !found || !fixed || len(bounds) != 1 {
			continue
		}

		// Reverse-flagged fields are stored bitwise-inverted (index.go
		// writeValues), so IndexFilterIter compares key.FieldBytes(fi) (the
		// inverted stored bytes) against MatchValue. The equality value must
		// therefore be inverted to match. This is a pure equality check
		// (Start == End), so no Start/End swap is needed — only invert.
		matchValue := bounds[0].Start
		if fi < len(idx.Info.Reverse) && idx.Info.Reverse[fi] {
			inv := make([]byte, len(matchValue))
			for j, bb := range matchValue {
				inv[j] = ^bb
			}
			matchValue = inv
		}

		filters = append(filters, IndexFieldFilter{
			FieldIdx:   fi,
			MatchValue: matchValue,
		})
	}

	return filters
}

// coveringFilterSelectivity returns the combined selectivity of the fields
// that will be checked by IndexFilterIter. Used to adjust CBO cost: only
// entries passing the index-level filter need a document fetch.
func coveringFilterSelectivity(filters []IndexFieldFilter, idx *CBOIndex, fieldSel []fieldSelEntry) float64 {
	if len(filters) == 0 {
		return 1.0
	}
	sel := 1.0
	for _, f := range filters {
		fieldName := idx.Info.FieldNames[f.FieldIdx]
		found := false
		for j := range fieldSel {
			if fieldSel[j].field == fieldName {
				sel *= fieldSel[j].sel
				found = true
				break
			}
		}
		if !found {
			sel *= DefaultRangeSelectivity
		}
	}
	return sel
}
