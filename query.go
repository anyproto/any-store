package anystore

import (
	"context"
	"encoding/binary"
	"errors"
	"slices"
	"strings"

	"github.com/anyproto/any-store/v2/internal/btree"
	"github.com/anyproto/any-store/v2/internal/qplanner"
	"github.com/anyproto/any-store/v2/query"
	"github.com/anyproto/any-store/v2/syncpool"
)

// ModifyResult represents the result of a modification operation.
//
// A Query.Update or Query.Delete that returns an error reports Modified 0:
// a failure during the write rolls back every document it changed. Matched
// still counts the documents it matched before the failure. A failed commit
// reports 0 as well, although its outcome can be unknown: in multi-process
// mode a commit can fail after its commit frame reached the WAL (updating the
// wal-index can fail there), and the recovery the next opener runs keeps that
// frame. SQLite reports the same: a failed commit sets the statement's change
// count to 0 (sqlite3VdbeHalt, vdbeaux.c:3422-3426), and its WAL recovery
// keeps every commit frame it finds (wal.c:1509-1511).
type ModifyResult struct {
	// Matched is the number of documents matched by the query.
	Matched int

	// Modified is the number of documents that were actually modified.
	Modified int
}

// Query represents a query on a collection.
type Query interface {

	// Limit sets the maximum number of documents to return.
	Limit(limit uint) Query

	// Offset sets the number of documents to skip before starting to return results.
	Offset(offset uint) Query

	// Sort sets the sort order for the query results.
	Sort(sort ...any) Query

	// IndexHint adds or removes boost for some indexes
	IndexHint(hints ...IndexHint) Query

	// Iter executes the query and returns an Iterator for the results. See
	// Iterator for the mutation-while-iterating contract (undefined,
	// SQLite-style).
	Iter(ctx context.Context) (Iterator, error)

	// Count returns the number of documents matching the query.
	Count(ctx context.Context) (count int, err error)

	// Update modifies documents matching the query. A ctx that ends while it
	// runs fails it with the ctx's error and rolls its writes back: its own
	// transaction, or its savepoint inside the transaction ctx carries, which
	// stays open.
	Update(ctx context.Context, modifier any) (res ModifyResult, err error)

	// Delete removes documents matching the query. A ctx that ends while it
	// runs fails it and rolls its writes back, as Update's does.
	Delete(ctx context.Context) (res ModifyResult, err error)

	// Explain provides the query execution plan.
	Explain(ctx context.Context) (explain Explain, err error)
}

type Explain struct {
	Sql string

	// Rich explain output: multi-line plan with cost breakdown and candidates
	Plan string

	Indexes []IndexExplain
}

type IndexExplain struct {
	Name string
	Cost float64 // CBO computed cost
	Used bool
}

type IndexHint struct {
	IndexName string
	Boost     int
}

type collQuery struct {
	c *collection

	cond query.Filter
	sort query.Sort

	limit, offset uint

	indexHints []IndexHint

	// lookupSource: the query feeds an aggregation whose $lookup reads the
	// collection through the iterator's transaction (aggQuery.iterRest).
	// Its plan is built even for a filter that provably matches nothing,
	// so that the transaction knows the iterator (iterOpened) and refuses
	// to drop the collection under it (collection.droppable).
	lookupSource bool

	// srcValidatedFor memoizes validateSources for the schema version it
	// passed against: the verbs validate before their unsatisfiable()
	// short-circuit and compilePlan validates again — without the memo a $knn
	// query would pay the guard walks (and a throwaway detection) twice more
	// per verb. It is bound to the version, not a bool: the pre-transaction
	// pass may run against the cached head, and a verdict reached there must
	// not stand for the version the transaction resolves when a peer's DDL
	// sits between them (a vector index created there would let the legacy
	// clause through as a literal comparison). Only the VERDICT is cached,
	// never the detected spec: the spec's Search closure captures the resolved
	// index handle, and which one that is depends on the verb's transaction —
	// see detectKnnQuery. A collQuery is a single-use builder (never shared
	// across goroutines), so a plain field suffices.
	srcValidatedFor *collSchema

	err error
}

func (q *collQuery) Cond(filter any) Query {
	var err error
	if q.cond, err = query.ParseCondition(filter); err != nil {
		q.err = errors.Join(err)
	}
	return q
}

func (q *collQuery) Limit(limit uint) Query {
	q.limit = limit
	return q
}

func (q *collQuery) Offset(offset uint) Query {
	q.offset = offset
	return q
}

func (q *collQuery) IndexHint(hints ...IndexHint) Query {
	q.indexHints = hints
	return q
}

func (q *collQuery) Sort(sorts ...any) Query {
	var err error
	if q.sort, err = query.ParseSort(sorts...); err != nil {
		q.err = errors.Join(err)
	}
	return q
}

// plannableIndexes drops the indexes whose entries are of an outdated format
// (idx.outdated) from a version's set: those are not what the current code
// derives, so a seek over them can miss documents. Stats and Explain still
// report them.
func plannableIndexes(idxs []*index) []*index {
	for i, idx := range idxs {
		if !idx.outdated {
			continue
		}
		kept := make([]*index, 0, len(idxs)-1)
		kept = append(kept, idxs[:i]...)
		for _, idx := range idxs[i+1:] {
			if !idx.outdated {
				kept = append(kept, idx)
			}
		}
		return kept
	}
	return idxs
}

// planOpts are the only per-verb compilation knobs. Everything else about
// access-path selection is shared — a divergence here needs written rationale
// (the SQLite shape: one WHERE/ORDER BY code generator, verb-specific only at
// the row sink).
type planOpts struct {
	countOnly      bool // Count: PlanParams.CountOnly, Sorter forced nil (a count is order-invariant)
	forWrite       bool // Update/Delete: unbounded-sort elision
	needSidecars   bool // Iter only: keep the BM25/_distance sidecars for Iterator.Score()/Distance()
	exactTotalDocs bool // Explain only: docCountExact (human-facing TotalDocs)
	wantCandidates bool // Explain only: return the CBO candidate report even on fts/vector paths
}

// validateSources runs the source-detection guards against the schema
// version s: the legacy-clause rejection, the _distance placement rule, the
// $knn/$text exclusion, the full $knn detection walk (placement, argument
// validation, index resolution, dim check — detection is the ONLY validation
// programmatic consumers ever see), and the $text resolution (ftsSource:
// placement, the one full-text index, the $fields scope).
//
// The verbs call this BEFORE their unsatisfiable() short-circuit: an invalid
// source must error identically on every verb, not return 0/nil wherever an
// unrelated $in:[] or $all:[] happens to make the filter unsatisfiable.
// MongoDB has the same order for $text: the text index is looked up when
// $text is parsed, before the filter is normalized. The read verbs call it
// before their transaction (validateSourcesIn, confirmSources); Update and
// Delete in their write transaction, against the schema it resolves
// (bulkWrite).
func (q *collQuery) validateSources(s *collSchema) error {
	if q.srcValidatedFor == s {
		return nil
	}
	if err := rejectLegacyVectorClause(q.cond, s.vindexes); err != nil {
		return err
	}
	// One walk tells whether the filter has a source ($knn or $text) at all;
	// a filter with neither skips both resolutions (ftsSource finds no $text
	// and no misplaced one in such a tree).
	hasSrc := query.ContainsSourceFilter(q.cond)
	hasKnn := hasSrc && query.ContainsKnn(q.cond)
	// _distance is synthetic and only produced by a $knn search: referencing it
	// with no $knn (in filter or sort) is an error rather than a silent
	// match-everything / sort-on-nothing.
	if !hasKnn && (filterRefsField(q.cond, qplanner.DistanceField) || sortRefsField(q.sort, qplanner.DistanceField)) {
		return ErrDistanceWithoutVector
	}
	if hasKnn {
		if query.ContainsText(q.cond) {
			return ErrKnnWithText
		}
		if _, _, err := q.detectKnnQuery(s); err != nil {
			return err
		}
	} else if hasSrc {
		if _, _, err := q.ftsSource(s); err != nil {
			return err
		}
	}
	q.srcValidatedFor = s
	return nil
}

// validateSourcesIn is validateSources for a verb about to run in ctx, with
// the schema that verb will work with (collection.schemaFor). A source error
// ends the verb, so one that depends on the schema and was found against the
// unverified cached head is re-checked against the committed schema first: a
// peer's DDL — the index dropped and recreated in another mode, say — would
// otherwise keep the verb failing with the stale verdict (ErrNoVectorIndex,
// ErrVectorIndexUnsupported) until some other operation of this process
// happens to observe it. verified reports whether the pass was reached
// against a verified schema (see confirmSources).
func (q *collQuery) validateSourcesIn(ctx context.Context) (verified bool, err error) {
	s, verified, err := q.c.schemaFor(ctx)
	if err != nil {
		return false, err
	}
	err = q.validateSources(s)
	if err == nil || verified || !schemaDependent(err) {
		return verified, err
	}
	fresh, ferr := q.c.committedSchema(ctx)
	if ferr != nil {
		return false, ferr
	}
	if fresh == s {
		return true, err
	}
	return true, q.validateSources(fresh)
}

// confirmSources runs, for a read verb whose filter provably matches nothing,
// the source check its run would have made. A pass validateSourcesIn reached
// against the unverified cached head stands for a verb that runs, because
// compilePlan validates again against the schema its transaction resolves.
// The empty answer has no run, so a pass that depends on the schema — a $text
// or $knn source names an index — is confirmed against the committed schema
// first, through a short read: when a peer process has dropped the index, the
// verb returns the error it returns for a filter that matches something, and
// an $out after it does not replace its destination with nothing. MongoDB
// looks the text index up on the current catalog when it parses $text.
func (q *collQuery) confirmSources(ctx context.Context, verified bool) error {
	if verified || !(query.ContainsText(q.cond) || query.ContainsKnn(q.cond)) {
		return nil
	}
	fresh, err := q.c.committedSchema(ctx)
	if err != nil {
		return err
	}
	return q.validateSources(fresh)
}

// schemaDependent reports whether a source-validation error can change with
// the schema version — index resolution and the legacy-clause guard — as
// opposed to the shape of the query itself.
func schemaDependent(err error) bool {
	return errors.Is(err, ErrNoVectorIndex) || errors.Is(err, ErrAmbiguousVectorIndex) ||
		errors.Is(err, ErrVectorIndexUnsupported) || errors.Is(err, ErrLegacyVectorClause) ||
		errors.Is(err, ErrInvalidVectorQuery) || // the dim check reads the index
		errors.Is(err, ErrNoFulltextIndex) || errors.Is(err, ErrMultipleFulltextIndexes) ||
		errors.Is(err, ErrFulltextUnknownField) // $fields resolves against the index
}

// writeSorter applies the write-verb sorter rule: ordering decides WHICH
// documents a Limit/Offset window selects, so a BOUNDED write must plan with
// the sorter exactly like the equivalent read. Without a window the selected
// set is order-invariant, and the sorter would only add a full
// materialize-and-sort inside the write transaction — so it is elided.
// Trade-off (deliberate): the order an unbounded Update applies its modifier
// in is left to the plan, so transient unique-index collisions under e.g.
// {$inc} are not caller-controllable; a caller that needs a deterministic
// application order must bound the write.
func (q *collQuery) writeSorter(opts planOpts) query.Sort {
	if opts.countOnly || (opts.forWrite && q.limit == 0 && q.offset == 0) {
		return nil
	}
	return q.sort
}

// sortFields is the sort's field list, resolved once per planning pass:
// Sort.Fields allocates, and the candidates' sort flags, the ordered channel
// and the planner all read it.
func (q *collQuery) sortFields() []query.SortField {
	if q.sort == nil {
		return nil
	}
	return q.sort.Fields()
}

// compilePlan is the single query compiler shared by the verbs. It owns the
// source guards (validateSources), $text detection (detectFtsQuery +
// ftsSorter), $knn detection (detectKnnQuery), and CBO input assembly
// (buildBoundsResult, buildCBOIndexesInto, buildIndexHints,
// docCountForPlan/docCountExact) — so every verb selects the same documents
// for the same query by construction. A source not reachable from here is not
// reachable at all.
//
// btx MUST be the snapshot the plan executes on: the multikey-flag probe in
// buildCBOIndexesInto and the bounds interpolation read it. s is the schema
// version resolved for btx. The caller owns resolve()/unsatisfiable() gating,
// tx and buf lifetimes, and the sink. cbo is non-nil only when
// opts.wantCandidates (Explain's index report).
func (q *collQuery) compilePlan(ctx context.Context, btx *btree.ReadTx, s *collSchema, buf *syncpool.DocBuffer,
	idBounds query.Bounds, opts planOpts) (plan *qplanner.Plan, cbo []qplanner.CBOIndex, err error) {

	// The plan reads the indexes it prices. A context that ends one of those
	// reads ends the call: the plan is priced without the read, and is not
	// run.
	defer func() {
		if err == nil && plan != nil && plan.CtxErr != nil {
			err = plan.CtxErr
			plan.Close()
			plan, cbo = nil, nil
		}
	}()

	// The unconditional source guards. The verbs already ran these (before
	// their unsatisfiable() short-circuit); re-run here so compilePlan is safe
	// for any future caller — the guards are cheap tree walks.
	if err = q.validateSources(s); err != nil {
		return nil, nil, err
	}
	if err = q.c.refreshSketches(btx, s); err != nil {
		return nil, nil, err
	}

	// $text drives the query when present (CBO bypassed). The residual filter
	// runs as a downstream FilterIter; a relevance/textScore sort is the
	// FtsIter's intrinsic order, a real-field sort inserts a SortIter.
	ftsSpec, ftsResidual, err := q.detectFtsQuery(s)
	if err != nil {
		return nil, nil, err
	}
	if ftsSpec != nil {
		// Read-your-writes: inside an ambient write tx the pending full-text
		// postings buffer is flushed before the search, so a $text read sees
		// the tx's own uncommitted writes — the same view the savepoint path
		// gives the write verbs. One entry point, one visibility rule; a
		// rollback still discards everything (resetAllFtsPending).
		if err = q.c.db.flushAmbientFtsPending(ctx); err != nil {
			return nil, nil, err
		}
		// The score sidecar/decoration is needed by the public iterator, or by
		// a residual or a sort that reads the _score virtual field, or a path
		// under it, on any verb: every plan then reads the relevance there,
		// not what the document stores. The sort is the one the verb plans
		// with: a count, and a write without a window, order nothing.
		scoreRead := readsScore(ftsResidual, q.writeSorter(opts))
		ftsSpec.NeedScores = opts.needSidecars || scoreRead
		ftsSpec.Ranked = opts.needSidecars
		scoreKey := scoreRead && q.c.primaryKey == qplanner.ScoreField
		if scoreKey {
			// The primary key is the stored field: its bounds are not the
			// relevance's.
			idBounds = nil
		}
		// countOnly is sound without ordering: FtsIter emits one aggregate per
		// doc (duplicate-free), and the distinct count is order-invariant.
		sorter := ftsSorter(q.writeSorter(opts))
		// CBO inputs for the driver/probe cost decision: the residual's index
		// candidates and the exact per-term stats of the $text predicate.
		// Bounds are computed over q.cond — Text contributes none, so the
		// residual predicates' bounds come out identical. A query that can
		// have no probe candidate (no residual to bound an index, no fixed pk
		// restriction) skips all of it — the unrestricted hot shape pays
		// nothing over the pre-CBO driver path.
		params := &qplanner.PlanParams{
			Ctx:        ctx,
			Tx:         btx,
			DataNs:     s.ns,
			Filter:     ftsResidual,
			Sorter:     sorter,
			IDBounds:   idBounds,
			PrimaryKey: q.c.primaryKey,
			Limit:      int(q.limit),
			Offset:     int(q.offset),
			Buf:        buf,
			IndexHints: q.buildIndexHints(),
			CountOnly:  opts.countOnly,
			NoExplain:  !opts.wantCandidates,
			Fts:        ftsSpec,
		}
		probePossible, perr := q.fillProbeInputs(btx, s, ftsResidual, sorter != nil, opts, params, scoreRead, scoreKey)
		if perr != nil {
			return nil, nil, perr
		}
		// With no probe form the stats price nothing: compute them for
		// Explain only.
		if probePossible && ftsSpec.StatsFn != nil && (ftsSpec.Probe != nil || opts.wantCandidates) {
			// A stats failure only disables the probe form (Valid stays
			// false); the driver plan needs none of it.
			if st, serr := ftsSpec.StatsFn(btx); serr == nil {
				ftsSpec.Stats = st
			}
		}
		plan = qplanner.BuildPlan(params)
		if opts.wantCandidates {
			cbo = params.Indexes
		}
		return plan, cbo, nil
	}

	// $knn drives the query when present (CBO bypassed): the ANN search is the
	// sole source on EVERY verb — filter → cut-to-k → sort → page. The blast
	// radius of a write is k, a number the caller typed into the clause, so no
	// verb rejects $knn. No default distance SortIter: the source is
	// TotallyOrdered ((distance, docId) ascending), so with no explicit sort
	// the k-cut streams straight through.
	vspec, residual, err := q.detectKnnQuery(s)
	if err != nil {
		return nil, nil, err
	}
	if vspec != nil {
		vspec.NeedDistances = opts.needSidecars
		// CBO inputs for the ANN-driver / exact-probe cost decision — same
		// assembly and same no-candidate skip as the $text branch.
		params := &qplanner.PlanParams{
			Ctx:        ctx,
			Tx:         btx,
			DataNs:     s.ns,
			Filter:     residual,
			Sorter:     q.writeSorter(opts),
			IDBounds:   idBounds,
			PrimaryKey: q.c.primaryKey,
			Limit:      int(q.limit),
			Offset:     int(q.offset),
			Buf:        buf,
			IndexHints: q.buildIndexHints(),
			CountOnly:  opts.countOnly,
			NoExplain:  !opts.wantCandidates,
			Vector:     vspec,
		}
		if _, err = q.fillProbeInputs(btx, s, residual, false, opts, params, false, false); err != nil {
			return nil, nil, err
		}
		plan = qplanner.BuildPlan(params)
		if opts.wantCandidates {
			cbo = params.Indexes
		}
		return plan, cbo, nil
	}

	// CBO path. Bounds and candidates are built against btx: the
	// multikey-flag probe gating tight seek bounds must read the same
	// snapshot the scan executes on.
	sorter := q.writeSorter(opts)
	visible := s.indexes
	idxs := plannableIndexes(visible)
	// The estimate reads the candidates' sketches; with every range index
	// outdated it falls back to an outdated one's, advisory and better than
	// none.
	countIdxs := idxs
	if len(countIdxs) == 0 {
		countIdxs = visible
	}
	totalDocs, err := q.docCountForPlan(ctx, btx, s, countIdxs)
	if err != nil {
		return nil, nil, err
	}
	if opts.exactTotalDocs {
		if totalDocs, err = q.docCountExact(ctx, btx, s, countIdxs); err != nil {
			return nil, nil, err
		}
	}
	// sorter is q.sort or nil (writeSorter). A plan that sorts nothing has
	// no sort fields: its candidates carry no order to keep, and none has
	// its bounds opened for one (gateCandidate).
	var sortFields []query.SortField
	if sorter != nil {
		sortFields = q.sortFields()
	}
	br := q.buildBoundsResult(idxs, btx, totalDocs, sorter != nil, sortFields)
	cboIndexes := q.buildCBOIndexesInto(nil, &br, idxs, btx, opts.countOnly, totalDocs, sortFields)
	plan = qplanner.BuildPlan(&qplanner.PlanParams{
		Ctx:         ctx,
		Tx:          btx,
		DataNs:      s.ns,
		Filter:      q.cond,
		Sorter:      sorter,
		SortFields:  sortFields,
		IDBounds:    idBounds,
		PrimaryKey:  q.c.primaryKey,
		Limit:       int(q.limit),
		Offset:      int(q.offset),
		Buf:         buf,
		TotalDocs:   totalDocs,
		Indexes:     cboIndexes,
		IndexHints:  q.buildIndexHints(),
		CountOnly:   opts.countOnly,
		NoExplain:   !opts.wantCandidates,
		FieldBounds: &br,
	})
	if opts.wantCandidates {
		cbo = cboIndexes
	}
	return plan, cbo, nil
}

func (q *collQuery) Iter(ctx context.Context) (iter Iterator, err error) {
	if err = q.c.alive(); err != nil {
		return
	}
	if err = ctx.Err(); err != nil {
		return
	}
	qb, err := q.makeQuery()
	if err != nil {
		return
	}

	// Source validation precedes the unsatisfiable() short-circuit: an invalid
	// $knn/_distance/legacy clause must error here exactly as it would with a
	// satisfiable filter.
	verified, err := q.validateSourcesIn(ctx)
	if err != nil {
		qb.Close()
		return
	}

	// Fast path: filter provably matches no documents — return an empty
	// iterator, with no plan, once a $text or $knn source is confirmed
	// (confirmSources). Not for a $lookup's source: its reads go through a
	// transaction that must know the iterator (lookupSource).
	if q.unsatisfiable() && !q.lookupSource {
		qb.Close()
		if err = q.confirmSources(ctx, verified); err != nil {
			return nil, err
		}
		return &emptyIter{}, nil
	}

	// The iterator keeps tx beyond this call: the call ends with Iter, and
	// the iterator's methods begin their own (shared).
	tx, shared, err := q.c.db.enterCtxTx(ctx)
	if err != nil {
		qb.Close()
		return
	}
	if tx == nil {
		if tx, err = q.c.db.ReadTx(ctx); err != nil {
			qb.Close()
			return
		}
	} else {
		if shared != nil {
			defer shared.exit()
		}
		tx = noOpTx{ReadTx: tx}
	}

	// Resolved inside the tx scope, for its snapshot (collection.resolve).
	btx := tx.btreeReadTx()
	s, err := q.c.resolve(btx)
	if err != nil {
		_ = tx.Commit()
		qb.Close()
		return
	}

	buf := q.c.db.syncPool.GetDocBuf()

	plan, _, err := q.compilePlan(ctx, btx, s, buf, qb.idBounds, planOpts{needSidecars: true})
	if err != nil {
		q.c.db.syncPool.ReleaseDocBuf(buf)
		_ = tx.Commit()
		qb.Close()
		return nil, err
	}

	pi := &planIterator{
		plan:       plan,
		tx:         tx,
		shared:     shared,
		closeState: btx.CloseState(),
		s:          s,
		buf:        buf,
		qb:         qb,
		data:       qplanner.CursorSource{Tx: btx, Ns: s.ns},
	}
	if shared != nil {
		shared.iterOpened(pi)
	}
	return pi, nil
}

func (q *collQuery) Update(ctx context.Context, modifier any) (result ModifyResult, err error) {
	if err = q.c.alive(); err != nil {
		return
	}
	mod, err := query.ParseModifier(modifier)
	if err != nil {
		return
	}
	// The modifier is parsed above so a malformed one is surfaced even when
	// the filter is unsatisfiable.
	return q.bulkWrite(ctx, func(wtx WriteTx, btWtx *btree.WriteTx, s *collSchema, buf *syncpool.DocBuffer, ids [][]byte, result *ModifyResult) error {
		modBuf := q.c.db.syncPool.GetDocBuf()
		defer q.c.db.syncPool.ReleaseDocBuf(modBuf)

		for i, id := range ids {
			if i&(bulkCtxCheckEvery-1) == bulkCtxCheckEvery-1 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			var getErr error
			buf.DocBuf, getErr = btWtx.AppendValue(s.ns, id, buf.DocBuf[:0])
			if getErr != nil {
				return getErr
			}
			doc, parseErr := buf.Parser.ParseOwned(buf.DocBuf)
			if parseErr != nil {
				return parseErr
			}

			oldItem, itemErr := q.c.newItem(doc)
			if itemErr != nil {
				return itemErr
			}

			modBuf.Arena.Reset()
			modifiedVal, isModified, modErr := q.c.runModifier(wtx, mod, modBuf.Arena, copyItem(modBuf, oldItem).val)
			if modErr != nil {
				return modErr
			}

			result.Matched++
			if !isModified {
				continue
			}

			it, itemErr := q.c.newItem(modifiedVal)
			if itemErr != nil {
				return itemErr
			}
			if _, uErr := q.c.update(btWtx, s, it, oldItem); uErr != nil {
				return uErr
			}
			result.Modified++
		}
		return nil
	})
}

func (q *collQuery) Delete(ctx context.Context) (result ModifyResult, err error) {
	return q.bulkWrite(ctx, func(_ WriteTx, btWtx *btree.WriteTx, s *collSchema, buf *syncpool.DocBuffer, ids [][]byte, result *ModifyResult) error {
		for i, id := range ids {
			if i&(bulkCtxCheckEvery-1) == bulkCtxCheckEvery-1 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			if err := q.c.deleteItem(btWtx, s, buf, id); err != nil {
				return err
			}
			result.Matched++
			result.Modified++
		}
		return nil
	})
}

// bulkCtxCheckEvery is how many ids a loop of point operations — a bulk
// write's mutation loop, an id-only count, an aggregation sink — handles
// between two polls of its ctx. A power of two.
const bulkCtxCheckEvery = 1024

// bulkWrite is the shared scaffolding of the bulk mutators (Update/Delete):
// it compiles the query plan inside a write tx, materializes the distinct
// target ids, releases the plan's cursors and hands the ids to mutate, which
// applies the per-id mutation and accumulates result.
func (q *collQuery) bulkWrite(ctx context.Context, mutate func(wtx WriteTx, btWtx *btree.WriteTx, s *collSchema, buf *syncpool.DocBuffer, ids [][]byte, result *ModifyResult) error) (result ModifyResult, err error) {
	if err = q.c.alive(); err != nil {
		return
	}
	// A ctx that has ended begins nothing, as sqlite3_step checks
	// isInterrupted before the first opcode (vdbe.c:902). The scan polls it
	// once per leaf; the mutation loop once per bulkCtxCheckEvery ids.
	if err = ctx.Err(); err != nil {
		return
	}
	qb, err := q.makeQuery()
	if err != nil {
		return
	}
	defer qb.Close()

	// Reclaim tombstones this bulk write creates once it commits, mirroring the
	// single-doc mutators. Registered before the commit defer so it runs after
	// commit; no-ops inside a caller-managed tx (the guard in maybeAutoCompactVectors).
	// Gated on an explicit commit, not on err == nil: err is still nil while a
	// panic unwinds, and compaction opens its own write tx — it must never run
	// on a failed operation, let alone mid-panic.
	committed := false
	defer func() {
		if committed {
			q.c.maybeAutoCompactVectors(ctx)
		}
	}()

	// Another instance's transaction, or an ended one, is refused as such
	// (ErrTxOtherInstance, ErrTxIsUsed) before the write scope refuses a
	// read transaction as read-only.
	if err = q.c.db.ctxTxUsable(ctx); err != nil {
		return
	}
	tx, entered, err := q.c.db.enterWriteTx(ctx)
	if err != nil {
		return
	}
	// Registered first: the call ends after the commit or rollback below.
	if entered != nil {
		defer entered.exit()
	}
	defer func() {
		// A panic (a user modifier's or filter's bug) leaves err == nil, so keying
		// the commit on err alone would durably persist the documents mutated
		// before it — a torn bulk write. Roll back, then re-panic.
		if r := recover(); r != nil {
			_ = tx.Rollback()
			panic(r)
		}
		// A write that does not commit modified nothing: Modified counts the
		// documents the call wrote. Matched still reports the documents it
		// matched before the failure. A failed commit reports 0 too, though
		// recovery can still keep it (see ModifyResult).
		if err != nil {
			_ = tx.Rollback()
			result.Modified = 0
			return
		}
		if err = tx.Commit(); err == nil {
			committed = true
		} else {
			result.Modified = 0
		}
	}()

	// Inside the scope, as the single-document writes check it
	// (collection.writable).
	if err = q.c.writable(); err != nil {
		return
	}

	// Resolved inside the tx scope, for its view (collection.resolve) — the
	// entry check alone would let this bulk write proceed through a handle
	// another process's schema change retired.
	btWtx := tx.btreeWriteTx()
	btx := tx.btreeReadTx()
	s, err := q.c.resolve(btx)
	if err != nil {
		return
	}
	// Source validation precedes the unsatisfiable() short-circuit (see Iter),
	// and runs here, against the schema this write resolved: no read of its
	// own, so it takes no reader slot (with every slot held, maybe by the
	// caller, a write would otherwise wait for one), and the verdict is the
	// verified one (a check against the unverified cached head would let a
	// $text or $knn whose index a peer process dropped through as an empty
	// write). compilePlan's check is then a memo hit. A SQLite statement too
	// checks its schema cookie when it begins its transaction (OP_Transaction,
	// vdbe.c:4164-4166) and, on SQLITE_SCHEMA, is prepared again against the
	// schema it finds (sqlite3_step, vdbeapi.c:924-927).
	if err = q.validateSources(s); err != nil {
		return
	}

	// Fast path: the filter provably matches no documents, so there is
	// nothing to mutate; ModifyResult is the zero value (Matched=0,
	// Modified=0). It comes after the write transaction is entered: a write
	// in a read transaction is ErrTxIsReadOnly whatever its filter matches,
	// as SQLite's DELETE and UPDATE begin their write transaction
	// (sqlite3BeginWriteOperation, delete.c:422, update.c:598) before they
	// evaluate WHERE (sqlite3WhereBegin, delete.c:526, update.c:742).
	if q.unsatisfiable() {
		return
	}

	buf := q.c.db.syncPool.GetDocBuf()
	defer q.c.db.syncPool.ReleaseDocBuf(buf)

	// The shared compiler: a bounded write must select exactly the documents
	// the equivalent Iter returns — same sorter, same access-path detection
	// ($text AND vector; an invalid vector clause errors here like it does on
	// Iter instead of degrading to a literal filter).
	plan, _, ferr := q.compilePlan(ctx, btx, s, buf, qb.idBounds, planOpts{forWrite: true})
	if ferr != nil {
		err = ferr
		return
	}

	// Close-once: the plan must be closed before the mutation loop (see the
	// cursor-invalidation note), but a panic in a user Filter inside Next() would
	// skip that call and strand the cursors' pinned pages. The deferred call
	// covers the panic and error paths; Plan.Close is not idempotent, hence the
	// flag. Registered after the tx finalizer so LIFO releases the cursors while
	// the tx is still live.
	planClosed := false
	closePlan := func() {
		if !planClosed {
			planClosed = true
			plan.Close()
		}
	}
	defer closePlan()

	// Materialize the distinct target ids, then release the plan's cursors
	// BEFORE mutating ("can't modify while iterating"). Dedup ensures a doc
	// matched on multiple array values isn't mutated twice / counted twice.
	ids, err := collectDistinctIDs(plan.Root)
	if err != nil {
		return
	}
	closePlan()

	// A ctx that ended while the rows were read begins no change: a plan
	// that reads a few rows polls it nowhere after its start.
	if err = ctx.Err(); err != nil {
		return
	}
	if err = mutate(tx, btWtx, s, buf, ids, &result); err != nil {
		return
	}
	// And one that ended while the rows were changed keeps none of the
	// changes: the mutation loop polls it once per bulkCtxCheckEvery ids, a
	// modifier can end it at the last.
	if err = ctx.Err(); err != nil {
		return
	}
	if result.Modified > 0 {
		tx.SetModified()
	}
	return
}

func (q *collQuery) Count(ctx context.Context) (count int, err error) {
	if err = q.c.alive(); err != nil {
		return
	}
	if err = ctx.Err(); err != nil {
		return
	}
	// A parse error must be reported before anything else: Cond()/Sort() leave
	// q.cond nil when they fail, which is indistinguishable from "no filter" to
	// the fast path below — the fast path would otherwise count the WHOLE
	// collection with err=nil, while Iter/Update/Delete (which reach q.err via
	// makeQuery) correctly errored. Count is the only verb that skips makeQuery.
	if q.err != nil {
		return 0, q.err
	}

	// Fast path: no filter, no offset, no limit — use lightweight page-header count
	_, isAll := q.cond.(query.All)
	if (q.cond == nil || isAll) && q.offset == 0 && q.limit == 0 && q.sort == nil {
		return q.c.Count(ctx)
	}

	if q.cond == nil {
		q.cond = query.All{}
	}

	// Source validation precedes the unsatisfiable() short-circuit (see Iter).
	verified, err := q.validateSourcesIn(ctx)
	if err != nil {
		return 0, err
	}

	// Fast path: filter provably matches no documents (e.g. $in:[]). Skip
	// the planner and the index walk — the answer is zero once a $text or
	// $knn source is confirmed (confirmSources). See isUnsatisfiable.
	if q.unsatisfiable() {
		return 0, q.confirmSources(ctx, verified)
	}

	// Primary-key bounds (tight channel — sound for the pk, see pkBounds)
	idBounds := q.pkBounds()

	// Fast path: ID-only filter with fixed point lookups and no additional conditions.
	// Skip CBO/planner entirely — just check key existence in data namespace.
	if len(idBounds) > 0 && q.isIDOnlyFilter() && q.offset == 0 && q.limit == 0 {
		err = q.c.db.doReadTx(ctx, func(tx *btree.ReadTx) error {
			s, rerr := q.c.resolve(tx)
			if rerr != nil {
				return rerr
			}
			for i := range idBounds {
				if i&(bulkCtxCheckEvery-1) == bulkCtxCheckEvery-1 {
					if err := ctx.Err(); err != nil {
						return err
					}
				}
				found, gerr := tx.Has(s.ns, idBounds[i].Start)
				if gerr != nil {
					return gerr
				}
				if found {
					count++
				}
			}
			return nil
		})
		return
	}

	err = q.c.db.doReadTx(ctx, func(tx *btree.ReadTx) error {
		s, rerr := q.c.resolve(tx)
		if rerr != nil {
			return rerr
		}
		buf := q.c.db.syncPool.GetDocBuf()
		defer q.c.db.syncPool.ReleaseDocBuf(buf)

		// The shared compiler, in count mode: CountOnly enables the covering
		// fast paths, the sorter is dropped (a count is order-invariant), and
		// $text/vector queries count their native plans — the same document
		// set Iter yields, without the score sidecar or a public iterator.
		plan, _, perr := q.compilePlan(ctx, tx, s, buf, idBounds, planOpts{countOnly: true})
		if perr != nil {
			return perr
		}
		n, cerr := countPlanRoot(plan)
		if cerr != nil {
			return cerr
		}
		count = n
		return nil
	})
	return
}

// countPlanRoot consumes a CountOnly plan and returns the distinct-doc count,
// closing the plan. Dispatch order matters:
//
//  1. LimitIter first: the Limit/Offset cutoffs must apply to DISTINCT docs,
//     not raw entry rows — over a multi-key index LimitIter.Next skips/caps
//     entries that later collapse in dedup, diverging from Iter
//     CountDistinct deduplicates before the cutoff.
//  2. The covering batch count (IndexIter.CountEntries) handles multi-bound +
//     multi-key dedup internally via the per-entry value byte.
//  3. Otherwise the shared generic distinct loop.
func countPlanRoot(plan *qplanner.Plan) (int, error) {
	// Deferred: a panic in a user filter must not leave the cursors' pages
	// pinned on the transaction.
	defer plan.Close()
	if li, ok := plan.Root.(*qplanner.LimitIter); ok {
		return li.CountDistinct()
	}
	if ci, ok := plan.Root.(qplanner.CountableIterator); ok {
		return ci.CountEntries()
	}
	n := 0
	err := qplanner.ForEachDistinct(plan.Root, func([]byte) error {
		n++
		return nil
	})
	return n, err
}

// collectDistinctIDs materializes a plan's distinct docIds into slices backed
// by one contiguous arena: one allocation curve, and the ids stay valid after
// plan.Close — bulk writes must release the plan's cursors before mutating,
// and iterators reuse their docId buffers between rows.
//
// Each id is stored after its length as a uvarint, so the buffer is the only
// allocation curve and every offset is an int: the ids of one bulk write
// have no bound below the buffer's own.
func collectDistinctIDs(root qplanner.Iterator) ([][]byte, error) {
	var idBuf []byte // contiguous buffer: uvarint length, then the id, per id
	n := 0
	if err := qplanner.ForEachDistinct(root, func(docId []byte) error {
		idBuf = binary.AppendUvarint(idBuf, uint64(len(docId)))
		idBuf = append(idBuf, docId...)
		n++
		return nil
	}); err != nil {
		return nil, err
	}
	ids := make([][]byte, n)
	off := 0
	for i := range ids {
		l, k := binary.Uvarint(idBuf[off:])
		off += k
		end := off + int(l)
		ids[i] = idBuf[off:end:end]
		off = end
	}
	return ids, nil
}

func (q *collQuery) Explain(ctx context.Context) (explain Explain, err error) {
	if err = q.c.alive(); err != nil {
		return
	}
	if err = ctx.Err(); err != nil {
		return
	}
	qb, err := q.makeQuery()
	if err != nil {
		return
	}
	defer qb.Close()

	// Same ordering as the executing verbs: source validation first, then the
	// unsatisfiable short-circuit — Explain(Q) describes the plan producing
	// Rows(Q), and for an unsatisfiable filter that is the empty plan the other
	// verbs short-circuit to, not a plan that will never run.
	verified, err := q.validateSourcesIn(ctx)
	if err != nil {
		return
	}
	if q.unsatisfiable() {
		if err = q.confirmSources(ctx, verified); err != nil {
			return
		}
		explain.Sql = "EmptyResult"
		explain.Plan = "EmptyResult (filter is unsatisfiable)"
		return
	}

	buf := q.c.db.syncPool.GetDocBuf()
	defer q.c.db.syncPool.ReleaseDocBuf(buf)

	err = q.c.db.doReadTx(ctx, func(tx *btree.ReadTx) error {
		s, aErr := q.c.resolve(tx)
		if aErr != nil {
			return aErr
		}
		// The shared compiler, in report mode: exact TotalDocs (a human reads
		// it), and the CBO candidate list is returned even on the fts/vector
		// paths so the index report never silently shrinks. Vector queries
		// are honestly explained as their ANN plan now, exactly what Iter and
		// the write verbs execute.
		// needSidecars mirrors Iter so the described chain (rank vs stream
		// probe form) is exactly the one Rows(Q) executes.
		plan, cboIndexes, perr := q.compilePlan(ctx, tx, s, buf, qb.idBounds, planOpts{
			exactTotalDocs: true,
			wantCandidates: true,
			needSidecars:   true,
		})
		if perr != nil {
			return perr
		}
		explain.Sql = plan.String()
		explain.Plan = plan.ExplainString()

		// Report indexes with used index first. Vector and full-text indexes
		// are enumerated alongside the CBO candidates: Explain printing
		// "FullScan(filtered)" with no index report for a working ANN query is
		// how four verbs ignoring the vector clause went unnoticed. They are
		// NOT CBO candidates though — the optimizer never costed them — so
		// they carry a cost only when they actually drive the plan; a phantom
		// plan.Cost on an unconsidered index would read as a costed candidate.
		addIndex := func(name string, cost float64, used bool) {
			ie := IndexExplain{
				Name: name,
				Cost: cost,
				Used: used,
			}
			if used {
				explain.Indexes = append([]IndexExplain{ie}, explain.Indexes...)
			} else {
				explain.Indexes = append(explain.Indexes, ie)
			}
		}
		// An index with a second (ordered) candidate is listed once.
		for i, idx := range cboIndexes {
			listed := false
			for j := range i {
				if cboIndexes[j].Info.Name == idx.Info.Name {
					listed = true
					break
				}
			}
			if !listed {
				addIndex(idx.Info.Name, plan.Cost, idx.Info.Name == plan.IndexName)
			}
		}
		// An outdated index is never a candidate (plannableIndexes); listing
		// it unused, like the vector and full-text handles below, keeps the
		// report from silently shrinking.
		for _, idx := range s.indexes {
			if idx.outdated {
				addIndex(idx.info.Name, 0, false)
			}
		}
		sourceCost := func(name string) float64 {
			if name == plan.IndexName {
				return plan.Cost
			}
			return 0
		}
		for _, vi := range s.vindexes {
			// A probe plan enforces the $knn clause through this index's
			// distance kernel even when a range index drives the enumeration.
			used := vi.info.Name == plan.IndexName ||
				(strings.HasPrefix(plan.Name, "Knn") && q.knnIndexName(s) == vi.info.Name)
			addIndex(vi.info.Name, sourceCost(vi.info.Name), used)
		}
		for _, fx := range s.ftsIndexes {
			// Same rule: a $text probe plan verifies every row against this
			// index even when it does not drive.
			used := fx.info.Name == plan.IndexName ||
				(strings.HasPrefix(plan.Name, "Fts") && ftsIndexName(s) == fx.info.Name)
			addIndex(fx.info.Name, sourceCost(fx.info.Name), used)
		}
		return nil
	})
	return
}

// fillProbeInputs assembles the CBO inputs the $text/$knn driver-probe cost
// decision needs — index candidates, per-field bounds, doc count — into
// params, and reports whether ANY probe candidate can exist. A query with no
// residual to bound an index, no fixed pk restriction, and no sort to cover
// skips the whole assembly: the unrestricted hot shape pays nothing over the
// pre-CBO driver path. Explain (wantCandidates) always assembles, for its
// index report.
//
// scoreRead says a $text query's filter or sort reads _score: the relevance
// the plan computes for a document, not what the document stores. An index
// whose key holds the stored field then neither bounds that filter nor
// orders that sort, and is no candidate: one over _score or a path under it,
// and every index when the stored field is the primary key each key ends in
// (scoreKey).
func (q *collQuery) fillProbeInputs(btx *btree.ReadTx, s *collSchema, residual query.Filter, needSort bool, opts planOpts, params *qplanner.PlanParams, scoreRead, scoreKey bool) (probePossible bool, err error) {
	idFixed := len(params.IDBounds) > 0 && qplanner.AllBoundsFixed(params.IDBounds)
	hasResidual := residual != nil && !isAllQueryFilter(residual)
	if !idFixed && !hasResidual && !needSort && !opts.wantCandidates {
		return false, nil
	}
	idxs := plannableIndexes(s.indexes)
	probePossible = idFixed
	if params.TotalDocs, err = q.docCountForPlan(params.Ctx, btx, s, idxs); err != nil {
		return false, err
	}
	switch {
	case scoreKey:
		idxs = nil
	case scoreRead:
		idxs = withoutScoreIndexes(idxs)
	}
	if len(idxs) > 0 {
		// As in compilePlan: no sort fields for a plan that sorts nothing.
		var sortFields []query.SortField
		if needSort {
			sortFields = q.sortFields()
		}
		br := q.buildBoundsResult(idxs, btx, params.TotalDocs, needSort, sortFields)
		params.Indexes = q.buildCBOIndexesInto(nil, &br, idxs, btx, opts.countOnly, params.TotalDocs, sortFields)
		params.FieldBounds = &br
		for i := range params.Indexes {
			if len(params.Indexes[i].Bounds) > 0 ||
				(needSort && (params.Indexes[i].ExactSort || params.Indexes[i].PartialSort)) ||
				qplanner.PresenceScan(&params.Indexes[i], residual) {
				probePossible = true
				break
			}
		}
	}
	return probePossible, nil
}

// withoutScoreIndexes drops the indexes over the field _score or a path
// under it.
func withoutScoreIndexes(idxs []*index) []*index {
	overScore := func(idx *index) bool {
		for _, path := range idx.cboInfo.FieldPaths {
			if len(path) > 0 && path[0] == qplanner.ScoreField {
				return true
			}
		}
		return false
	}
	for i, idx := range idxs {
		if !overScore(idx) {
			continue
		}
		kept := make([]*index, 0, len(idxs)-1)
		kept = append(kept, idxs[:i]...)
		for _, idx := range idxs[i+1:] {
			if !overScore(idx) {
				kept = append(kept, idx)
			}
		}
		return kept
	}
	return idxs
}

// ftsIndexName returns the index a $text predicate resolves to (the first
// visible full-text index — detectFtsQuery's rule), or "".
func ftsIndexName(s *collSchema) string {
	if fxs := s.ftsIndexes; len(fxs) > 0 {
		return fxs[0].info.Name
	}
	return ""
}

// knnIndexName returns the vector index the query's $knn clause resolves to,
// or "" for a non-$knn query.
func (q *collQuery) knnIndexName(s *collSchema) string {
	spec, _, err := q.detectKnnQuery(s)
	if err != nil || spec == nil {
		return ""
	}
	return spec.IndexName
}

func (q *collQuery) makeQuery() (qb *queryBuilder, err error) {
	if q.err != nil {
		return nil, q.err
	}

	qb = newQueryBuilder()
	qb.coll = q.c
	qb.limit = int(q.limit)
	qb.offset = int(q.offset)

	if q.cond == nil {
		q.cond = query.All{}
	}

	// handle the primary-key field
	qb.idBounds = q.pkBounds()

	return
}

// pkBounds computes the primary-key seek bounds. The pk namespace is
// fan-out-free by construction (array pks are rejected on write,
// ErrArrayPrimaryKey), so the TIGHT channel is sound for the actual seek here
// — {id:{$gt:lo,$lt:hi}} seeks (lo,hi) instead of (lo,+inf). When the tight
// intersection is empty the verbs have already short-circuited via
// unsatisfiable(); Explain bypasses that and keeps the wide superset.
func (q *collQuery) pkBounds() query.Bounds {
	// A filter of the caller's own returns its bounds in any order and
	// form; the scan walks them in the key's (query.CustomBounds).
	canonical := func(bs query.Bounds) query.Bounds {
		if len(bs) > 0 && query.HasCustomFilter(q.cond) {
			return query.CustomBounds(bs)
		}
		return bs
	}
	idBounds := canonical(q.cond.IndexBounds(q.c.primaryKey, nil))
	if len(idBounds) == 0 || !query.MayTighten(q.cond) {
		return idBounds
	}
	if tight, empty := query.TightIndexBounds(q.cond, q.c.primaryKey); !empty && len(tight) != 0 {
		return canonical(tight)
	}
	return idBounds
}

// countTx is the read-tx capability docCount needs.
type countTx interface {
	CountContext(ctx context.Context, ns *btree.Namespace) (int, error)
}

// docCountForPlan returns TotalDocs for the planner's cost model: the first
// index sketch's DocCount, falling back to tx.Count() — a full namespace page
// walk — when no index has a published sketch yet.
//
// With no secondary indexes at all, FullScan is the planner's only candidate,
// so the count can shift cost numbers but never the outcome. Paying an
// O(namespace pages) walk before every query on exactly the collections that
// need no secondary index (pk-ordered schemas) is pure waste — return 0 and
// let BuildPlan clamp it. Explain uses docCountExact instead. idxs is the
// caller's plannable snapshot — the same one its CBO candidates are built
// from, so the count and the candidates can't disagree about the index set —
// or, when that is empty, its visible one.
func (q *collQuery) docCountForPlan(ctx context.Context, tx countTx, s *collSchema, idxs []*index) (int, error) {
	for _, idx := range idxs {
		if s := idx.loadPubSketch(); s != nil {
			return int(s.GetDocCount()), nil
		}
	}
	if len(idxs) == 0 {
		return 0, nil
	}
	return countForPlan(ctx, tx, s)
}

// countForPlan is the namespace walk behind the plan's document count. The
// walk's own error stays advisory — the plan falls back to a clamped count —
// while the ctx's ends the call: a plan for an ended ctx is not worth a wrong
// cost model.
func countForPlan(ctx context.Context, tx countTx, s *collSchema) (int, error) {
	count, err := tx.CountContext(ctx, s.ns)
	if err != nil {
		if cerr := ctx.Err(); cerr != nil {
			return 0, cerr
		}
		return 0, nil
	}
	return count, nil
}

// docCountExact is docCountForPlan without the no-indexes shortcut: Explain
// reports TotalDocs to humans, so it pays the walk for a real number.
func (q *collQuery) docCountExact(ctx context.Context, tx countTx, s *collSchema, idxs []*index) (int, error) {
	for _, idx := range idxs {
		if s := idx.loadPubSketch(); s != nil {
			return int(s.GetDocCount()), nil
		}
	}
	return countForPlan(ctx, tx, s)
}

// unsatisfiable reports whether this query's filter provably matches no
// documents: structurally (isUnsatisfiable), or via a contradictory
// primary-key constraint ({id:{$gt:5,$lt:3}}, {$and:[{id:1},{id:2}]}) whose
// tight bounds intersect to the empty set.
//
// The pk is the ONLY field this emptiness argument is sound for: pk values
// are scalars by construction (array pks rejected on write,
// ErrArrayPrimaryKey), so an empty value set really means no doc can match.
// For any other field — indexed or not — a contradictory-looking range can
// still match array values element-wise ({a:{$gt:5,$lt:3}} matches
// {a:[6,1]}), so tight-empty must NEVER short-circuit there. Contradictions
// inside $or branches cannot leak here: the tight channel delegates Or wide.
func (q *collQuery) unsatisfiable() bool {
	if isUnsatisfiable(q.cond) {
		return true
	}
	// MayTighten gates the walk: single-predicate filters (the hot id-lookup
	// shapes) can't intersect to empty, so they skip the extra tree walk.
	if q.cond != nil && query.MayTighten(q.cond) {
		if _, empty := query.TightIndexBounds(q.cond, q.c.primaryKey); empty {
			return true
		}
	}
	return false
}

// isUnsatisfiable reports whether the given filter provably matches no
// documents. Used to short-circuit Count/Iter/Update/Delete before they
// build a plan — the operation degenerates into "the answer is zero /
// empty".
//
// Currently detects:
//   - empty $in (query.In{Values: empty}) — never matches anything;
//   - the same propagated through a Key filter ({field: {$in:[]}});
//   - $and containing any unsatisfiable branch (short-circuit on first);
//   - $or whose every branch is unsatisfiable (must be unanimous).
//
// Conservative: returns false for anything it can't prove. Notably,
// $not on an unsatisfiable inner is NOT reported as unsatisfiable (the
// outer would be always-true, not always-false).
func isUnsatisfiable(f query.Filter) bool {
	switch ft := f.(type) {
	case nil:
		return false
	case query.In:
		return len(ft.Values) == 0
	case query.Key:
		return isUnsatisfiable(ft.Filter)
	case query.And:
		return slices.ContainsFunc(ft, isUnsatisfiable)
	case *query.And:
		return slices.ContainsFunc(*ft, isUnsatisfiable)
	case query.Or:
		if len(ft) == 0 {
			return false
		}
		for _, sub := range ft {
			if !isUnsatisfiable(sub) {
				return false
			}
		}
		return true
	}
	return false
}

// isIDOnlyFilter returns true if the filter is EXACTLY ONE Eq or $in predicate
// on the primary-key field, i.e. its match set equals its IndexBounds point set.
// Only then may Count's tx.Has fast path (which never runs the residual filter)
// skip CBO planning. Anything else — extra conjuncts ({$in,$ne}, {$in,$gt},
// {$in,$type}), ranges, multiple pk Keys ({$and:[{id:1},{id:2}]} matches
// nothing yet has two point bounds) — is NOT exactly represented by its bounds
// and must go through the planner.
func (q *collQuery) isIDOnlyFilter() bool {
	return isIDOnlyFilterNode(q.cond, q.c.primaryKey)
}

func isIDOnlyFilterNode(f query.Filter, pk string) bool {
	switch ft := f.(type) {
	case query.Key:
		if len(ft.Path) != 1 || ft.Path[0] != pk {
			return false
		}
		switch inner := ft.Filter.(type) {
		case *query.Comp:
			return inner.CompOp == query.CompOpEq
		case query.In:
			return true
		}
		return false
	case query.And:
		// A conjunction qualifies only as a transparent single-child wrapper;
		// two predicates on the pk are already inexact (see doc comment).
		return len(ft) == 1 && isIDOnlyFilterNode(ft[0], pk)
	case *query.And:
		// query.MustParseCondition produces *query.And for `{"$and":[...]}`
		// (see query/cond_parse.go:103). Delegate to the value arm so $and
		// JSON syntax enjoys the same id-only fast path as the plain
		// `{"id":1}` spelling.
		return isIDOnlyFilterNode(*ft, pk)
	default:
		return false
	}
}

// buildBoundsResult computes the bounds once per unique field across all
// indexes. idxs is the index-set snapshot for this planning pass; the caller
// passes the SAME snapshot to buildCBOIndexesInto, which builds its
// candidates from these bounds. A field several conjuncts constrain gets the
// conjunct its rating index's statistics rate most selective
// (BoundsResult.BuildWithProbe); withOrder (the plan sorts) also keeps the
// conjunct that lets a single-field index provide the order.
func (q *collQuery) buildBoundsResult(idxs []*index, tx *btree.ReadTx, totalDocs int, withOrder bool, sortFields []query.SortField) qplanner.BoundsResult {
	var br qplanner.BoundsResult
	var idxInfoBuf [8]*qplanner.IndexInfo
	idxInfos := idxInfoBuf[:0]
	for i := range idxs {
		idxInfos = append(idxInfos, idxs[i].cboInfo)
	}
	// The compound case needs the scalar proof regardless, and a proven
	// index seeks the tight channel anyway (buildCBOIndexesInto).
	var ordered func(string, query.Bounds) bool
	if withOrder && q.sort != nil {
		ordered = func(field string, bs query.Bounds) bool {
			return len(sortFields) > 0 && field == sortFields[0].Field && qplanner.OrderKeeping(bs, sortFields[0].Reverse)
		}
	}
	// Range conjuncts are interpolated through a cursor over the rating
	// index, opened on the first range, reopened when another index rates
	// the next field, and closed with the build.
	var cur *btree.Cursor
	var curNs *btree.Namespace
	defer func() {
		if cur != nil {
			cur.Close()
		}
	}()
	br.BuildWithProbe(idxInfos, q.cond, func(field string, bs query.Bounds) (float64, bool) {
		// The rating index is the best of those leading with the field, by
		// a key that does not depend on the order idxs arrives in (creation
		// order live, name order after a reopen): a non-sparse index before
		// a sparse one (a sparse index holds no entry for a document missing
		// the field, so it under-counts null and absence), a single-field
		// index before a compound one (either level-0 sketch counts that
		// field's values alone), then the lowest name. A field no index
		// leads with cannot be rated; its first conjunct stays.
		var lead *index
		for _, idx := range idxs {
			if len(idx.cboInfo.FieldNames) == 0 || idx.cboInfo.FieldNames[0] != field {
				continue
			}
			if lead == nil || ratesBefore(idx, lead) {
				lead = idx
			}
		}
		if lead == nil {
			return 0, false
		}
		var c *btree.Cursor
		if tx != nil && lead.ns != nil && !qplanner.AllBoundsFixed(bs) {
			if cur == nil || curNs != lead.ns {
				if cur != nil {
					cur.Close()
				}
				cur, curNs = tx.NewCursor(lead.ns), lead.ns
			}
			c = cur
		}
		return qplanner.EstimateFieldEntries(c, lead.cboInfo, lead.loadPubSketch(), totalDocs, bs)
	}, ordered)
	return br
}

// ratesBefore orders two indexes leading with the same field as rating
// indexes (see buildBoundsResult): non-sparse before sparse, single-field
// before compound, then by name.
func ratesBefore(a, b *index) bool {
	if a.cboInfo.Sparse != b.cboInfo.Sparse {
		return !a.cboInfo.Sparse
	}
	if ac, bc := len(a.cboInfo.FieldNames) > 1, len(b.cboInfo.FieldNames) > 1; ac != bc {
		return !ac
	}
	return a.cboInfo.Name < b.cboInfo.Name
}

// buildCBOIndexesInto builds CBOIndex entries into the provided buffer using
// pre-computed bounds. idxs MUST be the same snapshot passed to
// buildBoundsResult for this pass.
//
// tx is the READ TX THE QUERY WILL EXECUTE WITH; when a candidate's tight
// bounds differ from the wide ones, it gates one point Get of the index's
// multikey flag on that same snapshot. A scalar-proven index gets its ENTIRE
// variant — bounds plus every flag derived from them (PointLookup,
// equalityPrefix→ExactSort/SortMatchStart, and downstream dedupBounds/padding
// in BuildPlan) — rebuilt from the tight channel: swapping only the bounds
// under wide-derived flags (or vice versa) yields wrong plans and wrong rows
// (a stale PointLookup routes a multikey unique index into CoverIter, which
// ignores End; a stale ExactSort skips the SortIter). An unproven index keeps
// the wide variant and carries the tight bounds in EstBounds for estimation
// only, and only while its entries do not outnumber the documents
// (qplanner.FanOut): over fan-out data the intersection describes no document
// set, so the index is rated on the wide bounds it seeks with. tx == nil (unit
// tests) means no proof — wide seeks.
func (q *collQuery) buildCBOIndexesInto(buf []qplanner.CBOIndex, br *qplanner.BoundsResult, idxs []*index, tx *btree.ReadTx, countOnly bool, totalDocs int, sortFields []query.SortField) []qplanner.CBOIndex {
	// One candidate per index, allocated once; the rare ordered second
	// candidate grows it.
	result := slices.Grow(buf, len(idxs))

	for _, idx := range idxs {
		// Lazy scalar-proof: at most one systemNS point Get per index per
		// plan, and only when a consumer actually needs the answer. The
		// result is memoized so the tight-bounds channel and CBOIndex flag
		// can't disagree within one candidate.
		proven, provenKnown := false, false
		scalarProven := func() bool {
			if !provenKnown {
				provenKnown = true
				proven = tx != nil && idx.isScalarProven(tx)
			}
			return proven
		}

		// Fields sharing an array with an earlier field pair with it only
		// inside one element (index.go resolveField), so their bounds and
		// cover filters compound with the earlier fields' only when the index
		// provably holds no fan-out.
		maxFields := len(idx.cboInfo.FieldNames)
		if idx.cboInfo.SharedFrom < maxFields && !scalarProven() {
			maxFields = idx.cboInfo.SharedFrom
		}
		cboIdx := q.buildCBOIndex(idx, br, sortFields, br.Lookup, maxFields)
		wantsOrder, wantsGroups := cboIdx.ExactSort || cboIdx.PartialSort, cboIdx.PartialSort
		cboIdx = q.gateCandidate(cboIdx, idx, br, br.Lookup, sortFields, countOnly, totalDocs, maxFields, scalarProven)
		// Under a LIMIT the planner locates a partial match's last row on
		// the index tree, by entries where the index holds one per document
		// and by reading them otherwise: it is told which.
		if cboIdx.PartialSort && q.limit > 0 {
			scalarProven()
		}
		cboIdx.ScalarProven = proven
		result = append(result, cboIdx)
		// The seek-best conjunct of a sort field may carry a value cut on
		// the sort side, which the gate above demotes over possibly multikey
		// data. When another conjunct keeps the order (the ordered channel),
		// it is a second candidate of the same index: the ordered scan priced
		// against the narrower seek plus an in-memory sort, as SQLite prices
		// one loop per usable term. Only a non-sparse single-field index can
		// keep its order without the proof (widenSortEdges), so only such an
		// index builds one; it is built only when the primary lost the order
		// — the sort gate ran on it, so a known proof is settled, and a
		// proven index keeps the order on the primary — and kept only when
		// the order is restored.
		//
		// A partial match the gate demoted builds one from its own conjunct
		// too: the gate opens an edge only on this second candidate, so the
		// seek over the filter's own bounds stays the first (see gateCandidate).
		if wantsOrder && !cboIdx.ExactSort && !cboIdx.PartialSort && !proven && len(idx.cboInfo.FieldNames) == 1 && !idx.cboInfo.Sparse &&
			(wantsGroups || br.OrderedDiffers(idx.cboInfo.FieldNames)) {
			alt := q.buildCBOIndex(idx, br, sortFields, br.LookupOrdered, maxFields)
			alt.Ordered = true
			alt = q.gateCandidate(alt, idx, br, br.LookupOrdered, sortFields, countOnly, totalDocs, maxFields, scalarProven)
			if alt.ExactSort || alt.PartialSort {
				alt.ScalarProven = proven
				result = append(result, alt)
			}
		}
	}
	return result
}

// gateCandidate applies every bounds-derived gate to one candidate: the
// tight-channel rebuild or estimation bounds, the scalar-proof reads the
// counting shapes need, and the sort-order demotion or edge widening over
// possibly multikey data. lookup is the channel the candidate was built
// from — the sort gates read the candidate's own cuts through it; scalarProven
// is the per-index memoized proof.
func (q *collQuery) gateCandidate(cboIdx qplanner.CBOIndex, idx *index, br *qplanner.BoundsResult, lookup qplanner.BoundsLookup, sortFields []query.SortField, countOnly bool, totalDocs, maxFields int, scalarProven func() bool) qplanner.CBOIndex {
	if br.TightDiffers(idx.cboInfo.FieldNames) {
		if scalarProven() {
			cboIdx = q.buildCBOIndex(idx, br, sortFields, br.LookupTight, maxFields)
			lookup = br.LookupTight
		} else if !qplanner.FanOut(cboIdx.Sketch, totalDocs) {
			// Estimation-only tight bounds; seeks keep the wide Bounds.
			cboIdx.EstBounds, _ = qplanner.ComputeIndexBoundsFrom(idx.cboInfo, br.LookupTight, maxFields)
		}
	}
	// A covering Count on a compound index needs the proof to keep
	// CountEntries' page-batch: a compound prefix bound over unproven
	// data must dedup per entry (fan-out entries != docs). Only the
	// exact consuming shape pays the Get — a single point-bound chain
	// that leaves trailing fields unbound. Full-key chains are already
	// exact via FullKeyBound, multi-bound and non-point chains route to
	// the seen-set walk regardless of the proof.
	if countOnly && len(idx.cboInfo.FieldPaths) > 1 &&
		cboIdx.PointLookup && len(cboIdx.Bounds) <= 1 &&
		cboIdx.BoundFields < len(idx.cboInfo.FieldNames) {
		scalarProven()
	}
	// A presence count over a bound-less sparse index counts the whole
	// index: the proof lets CountEntries page-batch it, entries == docs.
	if countOnly && idx.cboInfo.Sparse && len(cboIdx.Bounds) == 0 {
		scalarProven()
	}
	// Multi-bound single-field counts (CountEntries' page-batch branch)
	// and multi-bound unique lookups (CoverIter) need it too: a fan-out
	// through an array of objects leaves no whole-array key to probe, so
	// the proof alone spares them a per-entry dedup.
	if len(cboIdx.Bounds) > 1 && cboIdx.PointLookup &&
		((countOnly && len(idx.cboInfo.FieldPaths) == 1) ||
			(idx.cboInfo.Unique && cboIdx.BoundFields == len(idx.cboInfo.FieldNames))) {
		scalarProven()
	}
	// Order-providing gate (Mongo array-sort semantics): an index scan's
	// intrinsic order equals the min/max-element sort key only when the
	// traversal is guaranteed to meet each doc's key element first. Over
	// possibly-multikey data, ExactSort must be demoted — SortIter then
	// rebuilds the key from the document — when:
	//   - the index is COMPOUND: its dedup keeps the first-encountered
	//     entry, and the whole-array entry can precede the key element
	//     in either direction (see sortRunNeedsScalarProof);
	//   - a single-field sort field carries a direction-relevant cut:
	//     the scan visits only in-bounds element entries, so a doc
	//     surfaces at its in-bounds extremum, not the global min/max the
	//     sort key uses (Mongo's rule: a multikey index provides a sort
	//     only when the sort fields' bounds are [MinKey, MaxKey]).
	// Bounds on a compound EQUALITY PREFIX would be fine on their own —
	// the per-entry cartesian fan-out keeps every suffix combination
	// inside the prefix run — but compound is gated wholesale above.
	// Scalar-proven indexes keep ExactSort unchanged; the proof is read
	// lazily, only for candidates the gate would demote. When the only cut
	// on the sort side is a type-bracket edge, the candidate is widened
	// (widenSortEdges) instead of demoted.
	// A SPARSE index holds no entry for a missing leaf, so over fan-out
	// data a document surfaces at its least existing leaf while the sort
	// key is the least leaf of all (a missing leaf sorts as null and
	// wins): demote, no edge widening can restore that. Over a path
	// through objects the scalar proof does not rule this out — a
	// document fanning out through an array of objects can keep a single
	// key, {"x":[{"y":5},{"z":0}]} under x.y — so only an index on
	// top-level fields, where every fan-out writes several keys, keeps
	// its order on the proof.
	//
	// A partial match claims the same order for the leading sort fields the
	// index covers, which a group-wise sort relies on, so it passes the same
	// gates. Its edges are opened on the ordered second candidate only: the
	// first one keeps the filter's bounds, the seek such a query has under
	// one sort of its rows, which an opened range would replace with a scan
	// from the index's end.
	if (cboIdx.ExactSort || cboIdx.PartialSort) && idx.cboInfo.Sparse && (idx.cboInfo.HasDottedPath() || !scalarProven()) {
		cboIdx.ExactSort, cboIdx.PartialSort, cboIdx.SortMatched = false, false, 0
	}
	if (cboIdx.ExactSort || cboIdx.PartialSort) && sortRunNeedsScalarProof(&cboIdx, sortFields, lookup) && !scalarProven() {
		w, ok := qplanner.CBOIndex{}, false
		if !countOnly && (cboIdx.ExactSort || cboIdx.Ordered) {
			w, ok = q.widenSortEdges(lookup, sortFields, &cboIdx)
		}
		if ok {
			cboIdx = w
		} else {
			cboIdx.ExactSort, cboIdx.PartialSort, cboIdx.SortMatched = false, false, 0
		}
	}
	return cboIdx
}

// sortRunNeedsScalarProof reports whether idx's claim on the sort order
// (ExactSort, or PartialSort for the fields it matches) is only valid for
// scalar-proven data — see the gate in buildCBOIndexesInto.
//
// A COMPOUND index always needs the proof: its dedup keeps the doc's
// first-encountered entry, and the whole-array entry (TypeArray tag) sorts
// BELOW element types tagged above it (object, binary, vectorF32, objectId) —
// so even an unbounded ascending scan can surface a doc at its whole-array
// position instead of its minimum element, and a descending scan meets the
// whole-array entry before the maximum element for every element type.
//
// A SINGLE-FIELD index is immune to the whole-array entry
// (CanonicalKeyDedupIter selects among ELEMENTS and skips it), so only a
// bound that can cut off the element the sort key uses is a problem — the
// doc then surfaces at an in-bounds extremum instead:
//   - ascending selects the global MIN: only a lower cut (a bound with a
//     Start — a range start or an equality/$in point) can exclude it. An
//     upper-only bound is safe: a doc matches via some element <= End, and
//     its global min is <= that element, hence also in bounds.
//   - descending selects the global MAX: symmetrically, only an upper cut
//     (a bound with an End) can exclude it; a lower-only bound is safe.
//   - either way the bound must hold no whole-array key
//     (qplanner.HoldsArrayKeys): the filters of the query package clamp an
//     ordering op to its operand's type bracket, a filter of the caller's own
//     may bound one side alone.
//
// Bounds here are the field's logical (plain-space) bounds from the channel
// the candidate was built from: which side a cut sits on is what the ordered
// channel changes.
func sortRunNeedsScalarProof(idx *qplanner.CBOIndex, sortFields []query.SortField, lookup qplanner.BoundsLookup) bool {
	if len(idx.Info.FieldNames) > 1 {
		return true
	}
	for si, sf := range sortFields {
		fi := idx.SortMatchStart + si
		if fi >= len(idx.Info.FieldNames) {
			break
		}
		bs, _, _ := lookup(idx.Info.FieldNames[fi])
		for _, b := range bs {
			if !sf.Reverse && len(b.Start) > 0 {
				return true
			}
			if sf.Reverse && len(b.End) > 0 {
				return true
			}
		}
		// The safe side's argument is about elements: a bound that holds
		// whole-array keys admits a document through that entry alone, its
		// elements outside, and the document surfaces there.
		if qplanner.HoldsArrayKeys(bs) {
			return true
		}
	}
	return false
}

// widenSortEdges keeps a single-field index order-providing over possibly-
// multikey data when every cut on the sort direction's side is a type-bracket
// edge (Comp.IndexBounds clamps each ordering op: $lt X carries a [<tag> Start,
// $gt X a <next tag>) End). The gate demotes such a candidate because an
// ascending scan must meet each doc's global MIN element first and any lower
// cut can hide it (descending: MAX, upper cut). Opening the edge restores the
// pre-bracketing scan range — the extra lower-bracket entries are rejected by
// the residual FilterIter, always present on a single-field scan — so the
// index order is the sort order again: sound by the gate's own argument (an
// open side cannot exclude the extremum) and no dearer than the un-bracketed
// plan was. The bracket-exact bounds stay in EstBounds so the match fraction
// is still rated on the real range. A VALUE cut ($gte 5 ascending, {a:false})
// is never opened: demotion is the right price there, and opening could turn
// a point seek into a scan.
func (q *collQuery) widenSortEdges(lookup qplanner.BoundsLookup, sortFields []query.SortField, base *qplanner.CBOIndex) (qplanner.CBOIndex, bool) {
	info := base.Info
	if len(info.FieldNames) != 1 || len(sortFields) == 0 || base.SortMatchStart != 0 {
		return qplanner.CBOIndex{}, false
	}
	bs, _, found := lookup(info.FieldNames[0])
	if !found || len(bs) == 0 {
		return qplanner.CBOIndex{}, false
	}
	reverse := sortFields[0].Reverse
	// Decide before allocating: a value cut anywhere means demotion.
	if !qplanner.OrderKeeping(bs, reverse) {
		return qplanner.CBOIndex{}, false
	}
	widened := make(query.Bounds, len(bs))
	for i, b := range bs {
		if !reverse {
			b = b.OpenStart()
		} else {
			b = b.OpenEnd()
		}
		widened[i] = b
	}
	// Opened sides overlap where the clamped ranges did not; IndexIter needs
	// the list ordered and disjoint.
	widened = widened.SortAndMerge()
	// Every bounds-derived flag is rebuilt for the opened range: it is no
	// point (a side is open) and pins no equality prefix, so the sort match is
	// the plain single-field one.
	w := *base
	w.Bounds = qplanner.ComputeSingleFieldBounds(info, widened)
	w.BoundFields = 1
	w.PointLookup = false
	var matched int
	w.ExactSort, w.PartialSort, w.SortMatchStart, matched = qplanner.IndexSortMatchCount(info, sortFields, 0)
	w.SortMatched = uint8(min(matched, 255))
	if !(w.ExactSort || w.PartialSort) || w.SortMatchStart != 0 {
		return qplanner.CBOIndex{}, false
	}
	if w.EstBounds == nil {
		w.EstBounds = base.Bounds
	}
	return w, true
}

// buildCBOIndex builds one candidate's CBOIndex with bounds AND all
// bounds-derived flags taken consistently from a single channel (wide,
// tight or ordered) — see buildCBOIndexesInto for why mixing channels is
// forbidden.
func (q *collQuery) buildCBOIndex(idx *index, br *qplanner.BoundsResult, sortFields []query.SortField, lookup qplanner.BoundsLookup, maxFields int) qplanner.CBOIndex {
	info := idx.cboInfo

	// Compute bounds for this index from the given channel
	bounds, chainLen := qplanner.ComputeIndexBoundsFrom(info, lookup, maxFields)

	pointLookup := qplanner.AllBoundsFixed(bounds)
	// Note: AdjustBoundsForNonUnique is deferred to BuildPlan's
	// buildIndexSeekChain, which only adjusts the CHOSEN index.
	// This avoids allocation overhead for indexes that aren't selected.

	// Compute equality prefix: count leading index fields pinned to a SINGLE
	// point value. This handles compound indexes like (t,o) with t=eq, o=range,
	// allowing IndexSortMatch to recognize sort coverage after the prefix.
	//
	// Exactly one fixed bound is required, not merely "all bounds fixed": a
	// multi-bound equality set ($in with >=2 values, or an $or of equalities) is
	// "fixed" per allBoundsFixedNonEmpty, but IndexIter walks the bound list
	// sequentially, emitting one run per bound. Suffix fields are ordered only
	// WITHIN a run, not across runs, so claiming ExactSort for a suffix sort
	// drops the SortIter and yields silently misordered rows — and, under Limit,
	// the wrong rows. Break rather than skip: a later single-bound field must not
	// re-extend the prefix past the multi-bound one.
	//
	// A sort that STARTS at the multi-bound field is still served by
	// IndexSortMatch's matchAt() paths: the bound list is ascending and pairwise
	// disjoint, and IndexIter consumes it from the top on a reverse scan, so the
	// concatenated runs are globally ordered in that field.
	equalityPrefix := 0
	for _, field := range info.FieldNames[:maxFields] {
		bounds, fixed, found := lookup(field)
		if !found || len(bounds) != 1 || !fixed {
			break
		}
		equalityPrefix++
	}

	// Check sort coverage (accounting for equality-pinned prefix)
	var exactSort, partialSort bool
	var sortMatchStart, sortMatched int
	if len(sortFields) > 0 {
		exactSort, partialSort, sortMatchStart, sortMatched = qplanner.IndexSortMatchCount(info, sortFields, equalityPrefix)
		// A partial match serves a sort in groups, which only a standard
		// sort can be (qplanner.StandardSort): under a custom sorter it is
		// no match, and the candidate is built and gated as one that orders
		// nothing.
		if partialSort && !qplanner.StandardSort(q.sort) {
			partialSort, sortMatched = false, 0
		}
	}

	return qplanner.CBOIndex{
		Info:           info,
		Sketch:         idx.loadPubSketch(),
		Bounds:         bounds,
		Reverse:        idx.reverse,
		Ns:             idx.ns,
		PointLookup:    pointLookup,
		BoundFields:    chainLen,
		UsableFields:   maxFields,
		ExactSort:      exactSort,
		PartialSort:    partialSort,
		SortMatched:    uint8(min(sortMatched, 255)),
		SortMatchStart: sortMatchStart,
	}
}

// buildIndexHints converts public IndexHint to internal IndexHintParam.
func (q *collQuery) buildIndexHints() []qplanner.IndexHintParam {
	if len(q.indexHints) == 0 {
		return nil
	}
	hints := make([]qplanner.IndexHintParam, len(q.indexHints))
	for i, h := range q.indexHints {
		hints[i] = qplanner.IndexHintParam{IndexName: h.IndexName, Boost: h.Boost}
	}
	return hints
}
