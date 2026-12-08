package qplanner

import (
	"errors"

	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-store/v2/internal/btree"
	"github.com/anyproto/any-store/v2/query"
	"github.com/anyproto/any-store/v2/syncpool"
)

// ScoreField is the virtual field name under which a full-text query exposes the
// per-document BM25 relevance score. It is injected into the in-flight parsed
// document so the existing FilterIter/SortIter can read it like any field, and
// is surfaced on the public iterator via Score(). It is the FTS analog of
// DistanceField for vector queries.
const ScoreField = "_score"

// FtsCandidate is one ranked full-text result handed to the planner by the
// search closure: the document's data-namespace key and its BM25 score.
type FtsCandidate struct {
	DocId []byte
	Score float64
}

// FtsCandidateStream yields ranked full-text candidates one at a time, in
// descending-score order. The returned DocId is only valid until the next
// Next call (consumers copy what they retain), which lets the search keep all
// per-candidate state in pooled buffers: a query's allocation cost is
// O(candidates consumed), not O(documents matched). Close releases the pooled
// search state and must be called exactly once.
type FtsCandidateStream interface {
	Next() (docId []byte, score float64, ok bool, err error)
	Close()
}

// FtsSearchFunc runs the full-text search on the given read tx and returns a
// stream of matched documents ranked by score. Supplied by the anystore layer
// so qplanner stays free of any fts/analyzer dependency (mirrors
// VectorSearchFunc). A nil stream means no matches.
type FtsSearchFunc func(tx *btree.ReadTx) (FtsCandidateStream, error)

// FtsQuerySpec directs BuildPlan to build a full-text-search plan: the $text
// predicate is enforced either by an FtsIter source (driver form) or by an
// FtsProbeIter over another access path (probe form); buildTextPlan picks the
// cheaper by cost.
type FtsQuerySpec struct {
	Search FtsSearchFunc
	// Probe opens the per-document verifier for the probe form; nil means only
	// the driver plan is legal.
	Probe FtsProbeFunc
	// StatsFn fills Stats on the plan's read tx (called once by the query
	// compiler); a failure leaves Stats zero (Valid == false) and the plan
	// degrades to driver-only rather than erroring.
	StatsFn FtsStatsFunc
	// Stats feed the driver/probe cost comparison (see FtsPlanStats.Valid).
	Stats FtsPlanStats
	// IndexName is the driving full-text index, reported by Explain.
	IndexName string
	// Ordered is true when Search streams candidates already sorted by score
	// descending (always the case for BM25). The planner can then skip the
	// SortIter for the default relevance order and stream straight to LimitIter;
	// an explicit sort on a real field still inserts a SortIter.
	Ordered bool
	// NeedScores is true when the per-document score sidecar must be kept for
	// the public iterator's Score(). Count/Update/Delete plans never read
	// scores, so they skip the sidecar entirely.
	NeedScores bool
}

// FtsIter is the source iterator for a full-text query. On first Next it runs
// the search, then streams candidates: for each it fetches+parses the document,
// injects the _score virtual field, and records the score in Plan.Scores (so a
// post-sort re-fetch and the public Score() still work). Mirrors VectorIter.
// Because candidates stream lazily, a Limit-cut relevance query only ever pays
// materialization cost for the candidates it consumes.
type FtsIter struct {
	Spec *FtsQuerySpec
	Data *CursorSource
	Buf  *syncpool.DocBuffer
	Plan *Plan

	// IDBounds, when set, gate each candidate's docId against the query's
	// primary-key bounds BEFORE the document fetch: a candidate outside the
	// bounds costs a byte comparison instead of a page read (+ parse). The
	// bounds over-approximate the pk predicate by contract and the residual
	// FilterIter still decides every row, so the gate only removes work.
	IDBounds query.Bounds

	arena    anyenc.Arena
	stream   FtsCandidateStream
	inited   bool
	failed   error
	idSorted bool
}

// errFtsStepIncomplete fails every step of a full-text iterator after a
// first step that did not return: a panic out of it — out of the flush the
// search or the probe begins with (FtsQuerySpec.Search, Probe), say — that
// the caller recovered. What the step had set up is not known to be whole,
// and the step is not run again: SQLite aborts the statement whose xFilter
// fails (vdbe.c OP_VFilter).
var errFtsStepIncomplete = errors.New("any-store: a full-text iterator's first step did not complete")

func (it *FtsIter) Next() (key []byte, docId []byte, multiKey bool, err error) {
	if !it.inited {
		// Until the first step returns, the iterator has failed
		// (errFtsStepIncomplete); then it has the step's error, or none.
		it.inited, it.failed = true, errFtsStepIncomplete
		it.failed = it.init()
	}
	if it.failed != nil {
		return nil, nil, false, it.failed
	}
	if it.stream == nil {
		return nil, nil, false, nil
	}

	for {
		cDocId, score, ok, serr := it.stream.Next()
		if serr != nil {
			return nil, nil, false, serr
		}
		if !ok {
			return nil, nil, false, nil
		}

		// Primary-key gate: reject out-of-bounds candidates before the fetch.
		if len(it.IDBounds) > 0 {
			if it.idSorted {
				if !it.IDBounds.ContainsSorted(cDocId) {
					continue
				}
			} else if !it.IDBounds.Contains(cDocId) {
				continue
			}
		}

		it.Buf.DocBuf, err = it.Data.AppendValue(cDocId, it.Buf.DocBuf[:0])
		if err != nil {
			if err == btree.ErrKeyNotFound {
				continue // doc gone since the search snapshot — skip
			}
			return nil, nil, false, err
		}
		doc, perr := it.Buf.Parser.ParseOwned(it.Buf.DocBuf)
		if perr != nil {
			return nil, nil, false, perr
		}
		if it.Plan != nil {
			if it.Plan.Scores != nil {
				it.Plan.Scores.Set(cDocId, score)
			}
			injectScore(&it.arena, doc, score)
			it.Plan.DocParsed = doc
		}
		return cDocId, cDocId, false, nil
	}
}

func (it *FtsIter) init() (err error) {
	if it.stream, err = it.Spec.Search(it.Data.Tx); err != nil {
		return err
	}
	if it.stream != nil && it.Plan != nil && it.Plan.Scores == nil && it.Spec.NeedScores {
		it.Plan.Scores = &FloatSidecar{}
	}
	// One canonical-form check enables the binary-search gate; a
	// non-canonical set (never produced by IndexBounds, but the contract
	// is the caller's) falls back to the linear Contains.
	it.idSorted = it.IDBounds.SortedDisjoint()
	return nil
}

// injectScore sets the _score virtual field on the in-flight document. The arena
// is reset each call: the previous candidate's doc has already been consumed
// downstream by the time the next candidate is read (SortIter copies its sort
// key out; FilterIter evaluates synchronously).
func injectScore(arena *anyenc.Arena, doc *anyenc.Value, score float64) {
	arena.Reset()
	doc.Set(ScoreField, arena.NewNumberFloat64(score))
}

func (it *FtsIter) Close() {
	if it.stream != nil {
		it.stream.Close()
		it.stream = nil
	}
}

func (it *FtsIter) String() string { return "FtsSearch" }
