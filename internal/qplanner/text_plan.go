package qplanner

import (
	"fmt"
	"slices"
)

// text_plan.go is the cost-based plan selection for $text queries. The $text
// predicate can be enforced two ways:
//
//   - DRIVER: FtsIter walks the posting lists and streams candidates in
//     relevance order; everything else is a residual filter. Cost is O(Σ df) —
//     the length of the involved posting lists — regardless of how selective
//     the rest of the query is.
//   - PROBE: another access path (fixed primary-key bounds, a bounded or
//     sort-covering secondary index, or a sparse index whose fields the
//     residual guarantees) enumerates candidates and each one is
//     verified against the text index individually (FtsProbeIter). Cost scales
//     with the candidate count, not the posting lists.
//
// The two forms select exactly the same documents (the prober is
// score-bit-identical to the driver by contract), so choosing between them is
// a pure cost decision fed by exact per-term document frequencies
// (FtsPlanStats) and the same sketch/interpolation estimates the ordinary CBO
// uses. No shape rules: a query where the restriction is broad prices the
// probe form out naturally.
//
// Ordering: when the query wants relevance order (no real-field sort) and the
// order is observable (Iter, or a bounded write selecting rows by it), a probe
// plan runs the FtsProbeIter in rank mode, reproducing the driver's exact
// (score desc, IntDocID asc) order — bounded writes then modify identical rows
// under either plan. When order is irrelevant (Count, unbounded writes) or an
// explicit sort reorders anyway, the probe streams.

// textCandidate is one enumerated $text plan alternative.
type textCandidate struct {
	name    string
	cost    float64
	estRows float64
	idx     *CBOIndex // nil for driver and pk-ids plans
	kind    textPlanKind
}

type textPlanKind int

const (
	textPlanDriver textPlanKind = iota
	textPlanProbeIds
	textPlanProbeSeek
	textPlanProbeScan
)

// buildTextPlan enumerates the legal $text plans, costs them, and builds the
// cheapest. With no usable probe form (no Probe func, no stats, no candidate
// access paths) it degenerates to the driver plan — the pre-CBO behavior.
func buildTextPlan(params *PlanParams) *Plan {
	spec := params.Fts
	totalDocs := float64(params.TotalDocs)
	if spec.Stats.CorpusDocs > totalDocs {
		totalDocs = spec.Stats.CorpusDocs
	}
	if totalDocs < 1 {
		totalDocs = 1
	}
	needSort := params.Sorter != nil
	needFilter := params.Filter != nil && !isAllFilter(params.Filter)

	canProbe := spec.Probe != nil && spec.Stats.Valid
	stats := spec.Stats

	// selText: fraction of the collection matching the $text predicate.
	selText := stats.EstMatches / totalDocs
	if selText <= 0 {
		selText = 0.0001
	}
	if selText > 1 {
		selText = 1
	}

	// Fixed primary-key bounds bound both the driver's gate and the pk probe.
	idFixed := len(params.IDBounds) > 0 && AllBoundsFixed(params.IDBounds)

	// idScope: fraction of the collection the pk bounds admit: fixed ids
	// counted, a range measured on the data tree (1 when it cannot be).
	idScope, idMeasured := 1.0, false
	switch {
	case idFixed:
		idScope, idMeasured = min(float64(len(params.IDBounds))/totalDocs, 1), true
	case len(params.IDBounds) > 0 && params.Tx != nil && params.DataNs != nil:
		cur := params.Tx.NewCursor(params.DataNs)
		f := rangeFraction(cur, params.IDBounds)
		cur.Close()
		if f > 0 {
			idScope, idMeasured = min(max(f, 1/totalDocs), 1), true
		}
	}
	// Two rates of the residual (non-text) predicates, from the estimator
	// the ordinary CBO uses, as buildPlan has them. pOther is the rate among
	// the candidates the pk bounds admit, the conditions on the key left
	// out where the bounds are rated on their own; pResidual is the share of
	// the whole collection that passes, for a plan that does not seek by
	// the bounds.
	skip := ""
	if idMeasured {
		if skip = params.PrimaryKey; skip == "" {
			skip = "id"
		}
	}
	pOther := selectivityExcept(params.Filter, params.Indexes, totalDocs, params.FieldBounds, skip)
	if skip != "" && onlyField(params.Filter, skip) {
		// A residual that is the key's conditions alone passes every
		// candidate the bounds admit: the driver's gate has already
		// applied it, and so has the pk probe.
		pOther = 1
	}
	if pOther > 1 {
		pOther = 1
	}
	if pOther <= 0 {
		pOther = 0.0001
	}
	pResidual := pOther * idScope

	limitN := float64(params.Limit + params.Offset)

	// Rank mode: relevance order must be reproduced by a probe plan — the
	// order is observable (public iterator, or a bounded write selecting rows
	// by it). Count and unbounded writes are set-invariant and stream, a
	// filter that reads the score included: it is given each row's.
	rankMode := params.Sorter == nil && !params.CountOnly &&
		(params.Limit > 0 || params.Offset > 0 || spec.Ranked)

	probeDocCost := CostFtsProbeDoc + stats.ProbeTerms*CostFtsProbeTerm

	var cands []textCandidate

	// ---- Driver plan (always legal) ------------------------------------
	{
		accCost := stats.SumDF * CostFtsPosting
		gated := stats.EstMatches * idScope // candidates surviving the id gate
		if gated < 1 {
			gated = 1
		}
		consumed := gated
		if params.Sorter == nil && !params.CountOnly && params.Limit > 0 {
			// Relevance order streams; the limit cuts materialization.
			if need := limitN / pOther; need < consumed {
				consumed = need
			}
		}
		cost := accCost + consumed*(CostDocFetch+CostFilter)
		if needSort {
			cost += inMemorySortCost(gated*pOther, float64(sortTopK(params)))
		}
		cands = append(cands, textCandidate{
			name: "FtsSearch", cost: cost, estRows: gated, kind: textPlanDriver,
		})
	}

	if canProbe {
		// probeCost returns the cost of probing e candidates and finishing
		// the query from the survivors. fetchAll forces charging a fetch for
		// every match (no limit cut available).
		finishCost := func(e float64, orderedOut bool) float64 {
			matches := e * selText
			if matches < 1 {
				matches = 1
			}
			fetchN := matches
			// A presence-covered Count fetches nothing either, yet keeps the
			// charge: it offsets the probe constants, and the modelled
			// driver/probe crossover then sits where the measured one does.
			if params.CountOnly && !needFilter {
				fetchN = 0
			} else if orderedOut && params.Limit > 0 {
				// Output already in final order: the limit stops the fetches.
				if need := limitN / pOther; need < fetchN {
					fetchN = need
				}
			}
			cost := e*probeDocCost + fetchN*(CostDocFetch+CostFilter)
			if needSort {
				cost += inMemorySortCost(matches*pOther, float64(sortTopK(params)))
			}
			return cost
		}

		// ---- Probe from fixed pk bounds --------------------------------
		if idFixed {
			e := float64(len(params.IDBounds))
			cands = append(cands, textCandidate{
				name: "FtsProbeIds", cost: finishCost(e, rankMode), estRows: e * selText,
				kind: textPlanProbeIds,
			})
		}

		// ---- Probe from secondary indexes (bounded, or a sparse presence scan)
		var fieldSelBuf [8]fieldSelEntry
		fieldSel := collectFieldSelectivity(params, totalDocs, fieldSelBuf[:0])
		for i := range params.Indexes {
			idx := &params.Indexes[i]
			// A bound-less sparse index complete for the residual is a
			// candidate too: its entries are the documents carrying its
			// fields, walked whole (the access term below prices the walk).
			if len(idx.Bounds) == 0 && !PresenceScan(idx, params.Filter) {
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
			access := nSeeks*CostIndexSeek + e*CostSeqRead
			// A cover lookup returns its point probes in bound order, never
			// in a reverse sort's (the chain keeps its SortIter below).
			orderedOut := rankMode || (needSort && idx.ExactSort && !idx.coverLookup())
			cands = append(cands, textCandidate{
				name: idx.candidateName("FtsProbeSeek"), idx: idx,
				cost:    access + finishCost(e, orderedOut),
				estRows: e * selText, kind: textPlanProbeSeek,
			})
		}

		// ---- Probe along a sort-covering index scan --------------------
		// The scan streams in final order, so with a LIMIT only
		// (L+O)/(pass rate) entries are visited and probed. An index that
		// orders the leading sort fields streams the groups a group-wise
		// sort finishes, and the scan reads on to the end of the last one.
		if needSort {
			for i := range params.Indexes {
				idx := &params.Indexes[i]
				// A cover lookup drains its point probes in bound order: it
				// is the seek candidate above, never an ordered scan.
				grouped := idx.sortGroupFields() > 0
				if !(idx.ExactSort || grouped) || idx.coverLookup() {
					continue
				}
				if !sparseIndexComplete(idx, params.Filter) {
					continue
				}
				idxSel := selectivityForIndex(idx, totalDocs)
				scanSel := pResidual / idxSel
				if scanSel > 1 {
					scanSel = 1
				}
				if scanSel <= 0 {
					scanSel = 0.0001
				}
				// Population to scan: idxSel is 1 for an unbounded index and
				// the presence cut for a bound-less sparse one.
				scanPop := totalDocs * idxSel
				if scanPop < 1 {
					scanPop = 1
				}
				// The scan walks entries, each probed: several per document
				// on a fan-out index, as in the ordinary index scan.
				scanPop, perDoc := scanFanOut(idx, totalDocs, scanPop)
				s := scanPop
				group := 0.0
				if params.Limit > 0 {
					s = limitN / (scanSel * selText) * perDoc
					if grouped {
						s, group = groupScan(params, idx, s, scanPop, perDoc)
					} else if s > scanPop {
						s = scanPop
					}
					if s < 1 {
						s = 1
					}
				} else if grouped {
					_, group = groupScan(params, idx, 0, scanPop, perDoc)
				}
				cost := s*(CostIndexSeek+probeDocCost) + s*selText*(CostDocFetch+CostFilter)
				// Each bound of the scan is sought, as in the ordinary scan.
				cost += float64(max(len(idx.Bounds)-1, 0)) * CostIndexSeek
				if grouped {
					// The entries that pass the probe and the residual
					// reach the sort.
					pass := selText * scanSel
					cost += groupSortCost(s*pass, group*pass, float64(sortTopK(params)))
				}
				cands = append(cands, textCandidate{
					name: idx.candidateName("FtsProbeScan"), idx: idx,
					cost: cost, estRows: s * selText * scanSel, kind: textPlanProbeScan,
				})
			}
		}
	}

	// Hint boosts, by index name: the fts index name boosts the driver, a
	// secondary index name its probe plans, and the primary-key field name
	// the pk probe plan.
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
			case c.kind == textPlanProbeIds:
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
		// Break an exact tie between two per-index probe candidates OF THE SAME
		// KIND on the index name: those are appended in index order, which differs
		// between a live and a reopened collection. Everything else was
		// already deterministic and keeps its existing preference — candidates
		// with no index sit at fixed positions, and the seek group is appended
		// before the scan group, so a seek still wins a cross-shape tie (the same
		// rule Plan C follows in planner.go).
		if c.cost == best.cost && c.kind == best.kind &&
			c.idx != nil && best.idx != nil &&
			c.idx.Info.Name < best.idx.Info.Name {
			best = c
		}
	}

	// ---- Build the chosen chain ----------------------------------------
	var plan *Plan
	switch best.kind {
	case textPlanDriver:
		plan = buildFtsPlan(params)
	default:
		plan = buildTextProbePlan(params, best, rankMode)
	}

	plan.Cost = best.cost
	if !params.CountOnly && !params.NoExplain {
		explainCands := make([]CandidatePlan, 0, len(cands))
		for ci := range cands {
			c := cands[ci]
			explainCands = append(explainCands, CandidatePlan{
				Name: c.name, Cost: c.cost, EstRows: c.estRows,
			})
		}
		slices.SortFunc(explainCands, compareCandidates)
		plan.Explain = ExplainInfo{
			TotalDocs:   int(totalDocs),
			Selectivity: selText * pResidual,
			Candidates:  explainCands,
			ChosenIndex: plan.IndexName,
		}
	}
	return plan
}

// collectFieldSelectivity mirrors BuildPlan's per-field selectivity pass
// (single-field point-lookup indexes with sketches).
func collectFieldSelectivity(params *PlanParams, totalDocs float64, buf []fieldSelEntry) []fieldSelEntry {
	for i := range params.Indexes {
		idx := &params.Indexes[i]
		if len(idx.Info.FieldNames) == 1 && idx.PointLookup && len(idx.Bounds) > 0 {
			var est float64
			if idx.Info.Unique && !idx.Info.Sparse {
				est = float64(len(idx.Bounds))
			} else if idx.Sketch != nil {
				est = float64(idx.Sketch.Estimate(0, idx.Bounds[0].Start))
			}
			if est > 0 && len(buf) < cap(buf) {
				buf = append(buf, fieldSelEntry{field: idx.Info.FieldNames[0], sel: est / totalDocs})
			}
		}
	}
	return buf
}

// buildTextProbePlan assembles the chosen probe chain:
//
//	rank:   driver -> FtsProbe(rank) -> Fetch -> ScoreInject -> [Filter] -> [Limit]
//	stream: driver -> [GroupStop] -> [dedup] -> FtsProbe -> Fetch -> ScoreInject
//	        -> [Filter] -> [CanonicalDedup] -> [Sort] -> [Limit]
//
// CountOnly with a driver-covered residual skips everything after the probe
// (no document is ever fetched).
func buildTextProbePlan(params *PlanParams, cand *textCandidate, rankMode bool) *Plan {
	needFilter := params.Filter != nil && !isAllFilter(params.Filter)
	needSort := params.Sorter != nil
	dataCS := &CursorSource{Ctx: params.Ctx, Tx: params.Tx, Ns: params.DataNs}

	var root Iterator
	var canonicalWrap func(Iterator) Iterator
	var stop *GroupStop
	indexName := params.Fts.IndexName

	countCovered := false

	switch cand.kind {
	case textPlanProbeIds:
		root = &IdBoundsIter{Bounds: params.IDBounds}
		// The pk bounds exactly represent a single-predicate pk-only residual;
		// then Count needs no fetch (mirrors indexCoversFilter's conditions).
		pk := params.PrimaryKey
		if pk == "" {
			pk = "id"
		}
		hasFields := false
		countCovered = !needFilter ||
			(filterFieldsCoveredBy(params.Filter, []string{pk}, nil, &hasFields) && hasFields &&
				countFilterFieldPreds(params.Filter, pk) <= 1)
	default:
		idx := cand.idx
		indexName = idx.Info.Name
		if len(idx.Bounds) > 0 {
			idx.Bounds = AdjustBoundsForNonUnique(idx.Bounds)
		}
		reverse := shouldReverse(params.sortFields(), idx)

		if idx.coverLookup() {
			// CoverIter must get the UN-finalized bounds: it seeks the raw
			// prefix and applies HasExactFieldPrefix itself, so the reverse-
			// tail pad would double-pad the seek, and MergeOverlappingBounds
			// would collapse distinct point probes (see buildIndexSeekChain).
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
			dedupB := finalizeIndexBounds(idx)
			root = &IndexIter{
				Source:       &CursorSource{Ctx: params.Ctx, Tx: params.Tx, Ns: idx.Info.Ns},
				IdxInfo:      idx.Info,
				Bounds:       idx.Bounds,
				Reverse:      reverse,
				PointLookup:  idx.PointLookup,
				FullKeyBound: idx.fullKeyPointBound(),
				ScalarProven: idx.ScalarProven,
			}
			// A group-wise sort under a LIMIT ends the scan with its last
			// group, as in the ordinary chains: the probe passes on the
			// entry it was handed, so the stop still sees the admitted row's.
			if fields := groupStopFields(params, idx); needSort && fields > 0 {
				stop = &GroupStop{Source: root, Fields: fields, Whole: fields == len(idx.Info.FieldNames)}
				root = stop
			}
			// Compound multikey dedup below the probe (same placement as the
			// ordinary chains); single-field dups keep their canonical dedup
			// above the filter in stream mode, and rank mode dedups
			// internally.
			if len(idx.Info.FieldPaths) > 1 && !idx.ScalarProven {
				root = &DocDedupIter{Source: root}
			}
			if len(idx.Info.FieldPaths) == 1 && !rankMode {
				fieldReverse := len(idx.Info.Reverse) > 0 && idx.Info.Reverse[0]
				canonicalWrap = func(it Iterator) Iterator {
					return &CanonicalKeyDedupIter{
						Source:       it,
						Bounds:       dedupB,
						FieldPath:    idx.Info.FieldPaths[0],
						Reverse:      reverse,
						FieldReverse: fieldReverse,
						Sparse:       idx.Info.Sparse,
					}
				}
			}
		}
		countCovered = !needFilter ||
			(idx.PointLookup && indexCoversFilter(idx, params.Filter)) ||
			(len(idx.Bounds) == 0 && presenceCoversFilter(idx, params.Filter))
	}

	probe := &FtsProbeIter{
		Spec:   params.Fts,
		Source: root,
		Tx:     params.Tx,
		Rank:   rankMode && !params.CountOnly,
	}
	// The rank materialization can be bounded by the result window (like
	// SortIter's heap) ONLY when no downstream stage rejects rows — a
	// residual filter after the probe would turn the bound into row loss.
	if !needFilter {
		probe.TopK = sortTopK(params)
	}
	root = probe

	if params.CountOnly && countCovered {
		// Count of the probed stream: distinct docIds, no fetches at all.
		// The Limit/Offset wrap below still applies — countPlanRoot's
		// LimitIter.CountDistinct is what windows the distinct count.
	} else {
		root = &FetchIter{Source: root, Data: dataCS, Buf: params.Buf}
		// _score decoration is only needed when someone reads it: the public
		// iterator (NeedScores) or a residual referencing the virtual field
		// (the query layer forces NeedScores on for that).
		if params.Fts.NeedScores {
			root = &ScoreInjectIter{Source: root}
		}
		if needFilter {
			root = &FilterIter{Source: root, Data: dataCS, Filter: params.Filter, Buf: params.Buf}
		}
		if canonicalWrap != nil {
			root = canonicalWrap(root)
		}
		// A cover lookup yields its point probes in bound order, so like the
		// ordinary seek chain it never stands in for the sort. An index that
		// orders the leading sort fields leaves the sort its groups.
		if needSort && (cand.idx == nil || !cand.idx.ExactSort || cand.idx.coverLookup()) {
			groupFields := 0
			if cand.idx != nil {
				groupFields = cand.idx.sortGroupFields()
			}
			root = &SortIter{
				Source:      root,
				Data:        dataCS,
				Sorter:      params.Sorter,
				Buf:         params.Buf,
				TopK:        sortTopK(params),
				GroupFields: groupFields,
				Stop:        stop,
			}
		}
	}
	if params.Limit > 0 || params.Offset > 0 {
		root = &LimitIter{Source: root, Limit: params.Limit, Offset: params.Offset}
	}

	plan := &Plan{Root: root, Name: cand.name, IndexName: indexName}
	setPlanRef(root, plan)
	return plan
}

// textPlanName is used by tests to assert plan choice via Plan.Name.
func (k textPlanKind) String() string {
	switch k {
	case textPlanDriver:
		return "FtsSearch"
	case textPlanProbeIds:
		return "FtsProbeIds"
	case textPlanProbeSeek:
		return "FtsProbeSeek"
	case textPlanProbeScan:
		return "FtsProbeScan"
	}
	return fmt.Sprintf("textPlanKind(%d)", int(k))
}
