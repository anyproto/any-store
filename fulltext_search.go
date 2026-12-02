package anystore

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/bits"
	"slices"
	"sync"

	"github.com/anyproto/any-store/v2/internal/btree"
	"github.com/anyproto/any-store/v2/internal/fts"
	"github.com/anyproto/any-store/v2/internal/qplanner"
	"github.com/anyproto/any-store/v2/query"
)

// fulltext_search.go implements the read/query side: BM25 ranking over the
// postings (read path) and the iterator that drives a $text query. See
// docs/fts/DESIGN.md.

// BM25 parameters (Robertson/Sparck-Jones defaults).
const (
	bm25K1 = 1.2
	bm25B  = 0.75
)

// ErrNoFulltextIndex is returned when a $text query runs against a collection
// that has no full-text index.
var ErrNoFulltextIndex = errors.New("any-store: collection has no full-text index for $text")

// ErrMultipleFulltextIndexes is returned when a collection would end up with
// more than one full-text index. A $text clause names no index, so a second one
// makes every $text query on the collection ambiguous: which index is searched
// — and therefore which documents match — would depend on index load order,
// which is creation order in the session that created them and catalog (name)
// order after a reopen. Index several fields from ONE full-text index instead,
// with per-field Weights.
var ErrMultipleFulltextIndexes = errors.New("any-store: collection already has a fulltext index; index multiple fields from one")

// ErrFulltextUnknownField is returned when a $text $fields scope names a field
// the collection's full-text index does not cover.
var ErrFulltextUnknownField = errors.New("any-store: $text $fields names a field the full-text index does not cover")

// ErrFtsFormatOutdated is returned when a full-text index's postings were written
// by an older build (a different on-disk format version). The fix is to drop and
// recreate the index. any-store makes no on-disk back-compatibility promise for
// full-text indexes yet (see docs/fts/DESIGN.md); the postings version byte makes
// this safe (the old blob is rejected, never mis-decoded as corruption).
var ErrFtsFormatOutdated = errors.New("any-store: full-text index uses an older on-disk format; drop and recreate the index")

// ftsFormatVersion is the current fts postings format, stamped into fts:meta. It
// tracks fts.PostingsVersion (v2 added per-field TF).
const ftsFormatVersion = uint64(2)

// ftsMapFormatErr converts the low-level unknown-version error from decoding an
// old chunk into the actionable ErrFtsFormatOutdated; other errors pass through.
func ftsMapFormatErr(err error) error {
	if errors.Is(err, fts.ErrUnknownVersion) {
		return ErrFtsFormatOutdated
	}
	return err
}

// searchCandidates runs a bag-of-words BM25 query over the index and returns a
// stream of matched documents ordered by descending score (ties broken by
// ascending IntDocID for determinism) — the source the FtsIter pulls from.
//
// The accumulation phase visits every matching posting (alloc-free: pooled
// flat accumulator + pooled rank scratch), but per-candidate materialization
// (reverse-map lookup + docId copy) happens lazily in the stream, so a
// Limit-cut query allocates O(consumed), not O(matched). The stream's Close
// returns the pooled state; a nil stream means no matches.
//
// Semantics: the $text predicate is parsed into clauses — should clauses from
// $search ("quoted phrases", prefix* terms, "phrase"* prefixes, ^anchored
// clauses, plain terms; OR by default, AND when $defaultOperator:"and"),
// required clauses from $require, and excluded clauses from $exclude. (Boolean
// role comes from the typed sub-field, not inline +/- in the string — see
// query.ParseTextSearch.) Each clause's text is analyzed with the same pipeline
// as indexing. Positive clauses contribute BM25 to a per-document accumulator;
// required clauses also set a bit in the doc's requiredMask (a doc must satisfy
// every required clause to survive); excluded clauses tombstone matching docs.
// A bare word that analyzes to several tokens (notably any CJK run, e.g.
// "東京都" → "東京","京都") becomes an implicit phrase matched by positional
// adjacency — this is what makes CJK substring search correct. $fields scopes
// every clause to the listed index fields (postings outside the scope are
// invisible). A pure bag-of-words OR query reduces exactly to the v1 behavior
// (same term scan order, same float64 summation), so BM25 ranking is unchanged.
func (fx *ftsIndex) searchCandidates(tx *btree.ReadTx, text query.Text) (qplanner.FtsCandidateStream, error) {
	clauses := text.ParsedClauses()
	if len(clauses) == 0 {
		return nil, nil
	}
	scope, scoped, err := fx.resolveScope(text.Fields)
	if err != nil {
		return nil, err
	}

	n, err := ftsGetUint(tx, fx.nsMeta, ftsMetaCount)
	if err != nil {
		return nil, err
	}
	if n == 0 {
		return nil, nil
	}
	totalTokens, err := ftsGetUint(tx, fx.nsMeta, ftsMetaTokens)
	if err != nil {
		return nil, err
	}
	avgdl := float64(totalTokens) / float64(n)
	if avgdl == 0 {
		avgdl = 1
	}

	// Per-query score accumulator: a flat open-addressing IntDocID->score table
	// with O(1) generation reset, pooled across queries (see ftsScoreAcc). It
	// replaces a per-query map[uint64]float64 that would grow/rehash as a common
	// term accumulates thousands of docs. On success its ownership transfers to
	// the returned stream (released in Close); every error path puts it back.
	acc := ftsScoreAccPool.Get().(*ftsScoreAcc)
	acc.reset()

	k1, b := ftsResolveBM25(fx.info.Fulltext)
	weights, weighted := ftsResolveWeights(fx.info.Fulltext, fx.info.Fields)
	e := ftsExec{
		tx: tx, fx: fx, acc: acc, n: float64(n), avgdl: avgdl, az: fts.NewAnalyzer(),
		k1: k1, b: b, nFields: fx.nFields, weights: weights, weighted: weighted,
		scope: scope, scoped: scoped,
	}
	if err = e.run(clauses, text.DefaultAnd); err != nil {
		ftsPutAcc(acc)
		return nil, ftsMapFormatErr(err)
	}

	// Rank in the accumulator's pooled scratch: sort by score desc / docID asc.
	// appendTo applies the required-mask gate and drops tombstoned docs.
	acc.scratch = acc.appendTo(acc.scratch[:0], e.requiredAll)
	if len(acc.scratch) == 0 {
		ftsPutAcc(acc)
		return nil, nil
	}
	slices.SortFunc(acc.scratch, func(a, b scoredDoc) int {
		if a.score > b.score {
			return -1
		}
		if a.score < b.score {
			return 1
		}
		if a.docID < b.docID {
			return -1
		}
		if a.docID > b.docID {
			return 1
		}
		return 0
	})

	return &ftsCandidateStream{tx: tx, fx: fx, acc: acc}, nil
}

// ftsExec carries the per-query scoring state shared across clauses.
type ftsExec struct {
	tx          *btree.ReadTx
	fx          *ftsIndex
	acc         *ftsScoreAcc
	n           float64 // corpus doc count
	avgdl       float64
	az          *fts.Analyzer
	k1, b       float64           // BM25 params for this index (resolved from FulltextParams)
	nFields     int               // number of indexed fields
	weights     []float64         // per-field BM25F boost (len nFields); nil when unweighted
	weighted    bool              // any field weight != 1.0 — enables the per-field score path
	scope       uint64            // FieldMask of the $fields scope (every field when unscoped)
	scoped      bool              // scope leaves out at least one indexed field
	dlBuf       []byte            // reusable docinfo value buffer (one per query)
	tokBuf      []fts.Token       // reusable analyze() output
	prefixBuf   []byte            // reusable postings key-prefix (one per query)
	chunkIt     fts.ChunkIterator // reused across every chunk/term of the query (Reset)
	posBuf      []uint32          // scratch: a posting's full position list (scoped decode)
	tfBuf       []uint32          // scratch: a posting's sparse per-field TFs (scoped decode)
	posOut      []uint32          // scratch: a posting's in-scope positions (prefix walks)
	maxDocID    uint64            // fts:meta seq, read on first use (docBits sizing)
	requiredAll uint64            // OR of every allocated required-clause bit
	nextBit     uint              // next required-clause bit index
}

// resolveScope maps a $text $fields list to the FieldMask of the index's
// fields. An empty list is every field (scoped == false).
func (fx *ftsIndex) resolveScope(fields []string) (mask uint64, scoped bool, err error) {
	all := ^uint64(0)
	if fx.nFields < 64 {
		all = uint64(1)<<uint(fx.nFields) - 1
	}
	if len(fields) == 0 {
		return all, false, nil
	}
	for _, name := range fields {
		i := slices.Index(fx.info.Fields, name)
		if i < 0 {
			return 0, false, fmt.Errorf("%w: %q", ErrFulltextUnknownField, name)
		}
		mask |= uint64(1) << uint(i)
	}
	return mask, mask != all, nil
}

// idf is the BM25 inverse document frequency of a term (or merged term) seen in
// df documents. Every scorer and the prober go through it, so a term's weight
// is the same float wherever it is computed.
func (e *ftsExec) idf(df uint64) float64 {
	return math.Log(1 + (e.n-float64(df)+0.5)/(float64(df)+0.5))
}

// postingTF returns the scored term frequency of the iterator's current posting
// — under BM25F the pseudo-frequency Σ weight_f · tf_f over the in-scope fields,
// otherwise the plain in-scope total — and whether the posting is visible at
// all. A posting whose fields all lie outside the $fields scope is invisible:
// it neither matches nor scores nor sets a required bit.
func (e *ftsExec) postingTF(it fts.ChunkIterator) (tf float64, ok bool) {
	mask := it.FieldMask()
	if e.scoped {
		mask &= e.scope
		if mask == 0 {
			return 0, false
		}
	}
	if !e.weighted {
		if !e.scoped {
			return float64(it.TF()), true
		}
		var sum uint32
		for m := mask; m != 0; m &= m - 1 {
			sum += it.FieldTF(bits.TrailingZeros64(m))
		}
		return float64(sum), true
	}
	// Ascending field order, one product per occupied field: the same terms in
	// the same order as the unscoped v2 loop, so unscoped scores are unchanged.
	for m := mask; m != 0; m &= m - 1 {
		f := bits.TrailingZeros64(m)
		if w := e.weights[f]; w != 0 {
			tf += w * float64(it.FieldTF(f))
		}
	}
	return tf, true
}

// fieldsTF is postingTF over a dense per-field TF vector (a prefix union's
// summed frequencies): the in-scope BM25F pseudo-frequency or plain total.
func (e *ftsExec) fieldsTF(tfs []uint32) (tf float64) {
	for f, n := range tfs {
		if n == 0 || e.scope&(uint64(1)<<uint(f)) == 0 {
			continue
		}
		if e.weighted {
			if w := e.weights[f]; w != 0 {
				tf += w * float64(n)
			}
		} else {
			tf += float64(n)
		}
	}
	return tf
}

// positionsOf appends the current posting's IN-SCOPE positions to dst. A
// document's positions form one ascending sequence laid out field by field,
// and the per-field TFs come in the same ascending field order, so the first
// TF_f positions belong to the lowest occupied field, the next TF_g to the
// next, and so on: every position's field follows from the counts alone, with
// no field offsets stored. Unscoped, it is the plain position list.
func (e *ftsExec) positionsOf(it fts.ChunkIterator, dst []uint32) []uint32 {
	if !e.scoped {
		return it.AppendPositions(dst)
	}
	mask := it.FieldMask()
	e.tfBuf = it.AppendFieldTFs(e.tfBuf[:0])
	e.posBuf = it.AppendPositions(e.posBuf[:0])
	off, ord := 0, 0
	for m := mask; m != 0; m &= m - 1 {
		f := bits.TrailingZeros64(m)
		n := int(e.tfBuf[ord])
		ord++
		if off+n > len(e.posBuf) {
			break // truncated positions: the iterator carries the decode error
		}
		if e.scope&(uint64(1)<<uint(f)) != 0 {
			dst = append(dst, e.posBuf[off:off+n]...)
		}
		off += n
	}
	return dst
}

// chunkReader returns a chunk iterator over val, reusing the query's single
// iterator (Reset) after the first chunk so a multi-chunk / multi-term query
// allocates one reader, not one per chunk. All of a query's chunks share a format
// version, so reuse is safe.
func (e *ftsExec) chunkReader(val []byte) (fts.ChunkIterator, error) {
	if e.chunkIt == nil {
		it, err := fts.NewChunkIterator(val)
		if err != nil {
			return nil, err
		}
		e.chunkIt = it
		return it, nil
	}
	if err := e.chunkIt.Reset(val); err != nil {
		return nil, err
	}
	return e.chunkIt, nil
}

// ftsResolveWeights builds the per-field BM25F boost slice (indexed by field
// position) from FulltextParams.Weights (keyed by field name). weighted is false
// when every weight is the default 1.0, so the scorer keeps the exact unweighted
// fast path (and bit-for-bit-identical scores).
func ftsResolveWeights(p *FulltextParams, fields []string) (weights []float64, weighted bool) {
	if p == nil || len(p.Weights) == 0 {
		return nil, false
	}
	weights = make([]float64, len(fields))
	for i, f := range fields {
		w, ok := p.Weights[f]
		if !ok {
			w = 1.0
		}
		weights[i] = w
		if w != 1.0 {
			weighted = true
		}
	}
	if !weighted {
		return nil, false
	}
	return weights, true
}

// ftsResolveBM25 resolves the effective BM25 (k1, b) for an index: a zero field
// means "use the default". A single global pair (the default) reproduces the
// original constants exactly, so default-param ranking is bit-for-bit unchanged.
func ftsResolveBM25(p *FulltextParams) (k1, b float64) {
	k1, b = bm25K1, bm25B
	if p != nil {
		if p.K1 > 0 {
			k1 = p.K1
		}
		if p.B > 0 {
			b = p.B
		}
	}
	return k1, b
}

// bm25 is the per-term BM25 score contribution under this query's (k1, b). With
// the default params the expression and evaluation order match the v1 inline
// form exactly, so default-param OR ranking is bit-for-bit unchanged.
func (e *ftsExec) bm25(idf, tf, dl float64) float64 {
	denom := tf + e.k1*(1-e.b+e.b*dl/e.avgdl)
	return idf * (tf * (e.k1 + 1)) / denom
}

// allocReqBit hands out the next required-clause bit, or 0 once 64 are exhausted
// (the clause then degrades to ungated OR rather than corrupting the mask).
func (e *ftsExec) allocReqBit() uint64 {
	if e.nextBit >= 64 {
		return 0
	}
	b := uint64(1) << e.nextBit
	e.nextBit++
	e.requiredAll |= b
	return b
}

// analyze tokenizes a clause's raw text into its term list (reusing the buffer).
func (e *ftsExec) analyze(raw string) []string {
	e.tokBuf = e.az.Append(e.tokBuf[:0], raw)
	terms := make([]string, len(e.tokBuf))
	for i := range e.tokBuf {
		terms[i] = e.tokBuf[i].Term
	}
	return terms
}

// ftsClauseGroup is one compiled non-plain clause: a phrase, an anchored term
// or phrase, a prefix (stem set, terms empty), or a phrase-prefix (stem set,
// terms = the phrase before the completion).
type ftsClauseGroup struct {
	terms    []string // phrase terms; for a prefix group the terms BEFORE the stem
	stem     string   // prefix stem (prefix only)
	prefix   bool
	anchored bool // the occurrence must start at the document's first token
	reqBit   uint64
}

// ftsCompiledQuery is the compiled clause set of one $text predicate. It is
// the SINGLE source of clause order and required-bit assignment for both
// evaluation strategies — the driver scan (ftsExec.runCompiled) and the
// per-document prober (ftsProber) — so their per-doc float summation order and
// match semantics can never drift apart.
type ftsCompiledQuery struct {
	// plainOrder holds positive single-term clauses in first-seen order (v1
	// scan-order parity); plainBit maps each to its OR-ed required bits.
	plainOrder []string
	plainBit   map[string]uint64
	posGroups  []ftsClauseGroup
	negGroups  []ftsClauseGroup
	// requiredAll is the OR of every allocated required-clause bit.
	requiredAll uint64
}

// compileClauses analyzes and classifies the clauses. Scoring order is fixed
// here: plain positive terms first (first-seen order), then phrases/prefixes in
// clause order, then negations.
func (e *ftsExec) compileClauses(clauses []query.TextClause, defaultAnd bool) ftsCompiledQuery {
	cq := ftsCompiledQuery{plainBit: map[string]uint64{}}
	for _, c := range clauses {
		terms := e.analyze(c.Raw)
		if len(terms) == 0 {
			continue
		}
		required := c.Op == query.TextMust || (c.Op == query.TextShould && defaultAnd)
		negated := c.Op == query.TextMustNot

		switch {
		case c.Prefix:
			// foo* or "foo bar"*: the last analyzed term is the stem, the rest a
			// phrase that must precede its completion. A bare word analyzing to
			// several tokens (CJK, "foo-bar*") is a phrase-prefix the same way.
			g := ftsClauseGroup{terms: terms[:len(terms)-1], stem: terms[len(terms)-1], prefix: true, anchored: c.Anchored}
			if negated {
				cq.negGroups = append(cq.negGroups, g)
			} else {
				if required {
					g.reqBit = e.allocReqBit()
				}
				cq.posGroups = append(cq.posGroups, g)
			}
		case len(terms) == 1 && !c.Phrase && !c.Anchored:
			term := terms[0]
			if negated {
				cq.negGroups = append(cq.negGroups, ftsClauseGroup{terms: terms})
				continue
			}
			var reqBit uint64
			if required {
				reqBit = e.allocReqBit()
			}
			// Dedup a repeated positive term: score once, union its bits.
			if _, seen := cq.plainBit[term]; seen {
				cq.plainBit[term] |= reqBit
			} else {
				cq.plainBit[term] = reqBit
				cq.plainOrder = append(cq.plainOrder, term)
			}
		default:
			// Multi-token: explicit phrase, or an implicit phrase (CJK / joined
			// word); or an anchored term, which needs positions like a phrase.
			g := ftsClauseGroup{terms: terms, anchored: c.Anchored}
			if negated {
				cq.negGroups = append(cq.negGroups, g)
			} else {
				if required {
					g.reqBit = e.allocReqBit()
				}
				cq.posGroups = append(cq.posGroups, g)
			}
		}
	}
	cq.requiredAll = e.requiredAll
	return cq
}

// run compiles and executes the clauses. Positive clauses (should/must) are
// scored first — plain terms in first-seen order, so a pure-OR query keeps the
// exact v1 summation order — then phrases and prefixes; negated clauses run last
// (tombstones only affect docs already scored).
func (e *ftsExec) run(clauses []query.TextClause, defaultAnd bool) error {
	cq := e.compileClauses(clauses, defaultAnd)

	// 1) Plain positive terms, in first-seen order (v1 parity).
	for _, term := range cq.plainOrder {
		if err := e.scanTerm(term, cq.plainBit[term], false); err != nil {
			return err
		}
	}
	// 2) Positive phrases, anchors and prefixes.
	for _, g := range cq.posGroups {
		if err := e.scoreGroup(g, g.reqBit, false); err != nil {
			return err
		}
	}
	// 3) Negated clauses (tombstone only docs already present).
	for _, g := range cq.negGroups {
		if err := e.scoreGroup(g, 0, true); err != nil {
			return err
		}
	}
	return nil
}

// scoreGroup dispatches a group to its scorer (tomb selects the tombstone
// variant for a negated clause): prefixes to the merged-completion scorers, a
// single unanchored term to the plain scan, everything else to the positional
// phrase merge.
func (e *ftsExec) scoreGroup(g ftsClauseGroup, reqBit uint64, tomb bool) error {
	switch {
	case g.prefix:
		return e.scorePrefix(g, reqBit, tomb)
	case len(g.terms) == 1 && !g.anchored:
		return e.scanTerm(g.terms[0], reqBit, tomb)
	default:
		return e.scorePhrase(g.terms, g.anchored, reqBit, tomb)
	}
}

// scanTerm scores (or, if tomb, tombstones) every posting of a single term.
func (e *ftsExec) scanTerm(term string, reqBit uint64, tomb bool) error {
	df, err := ftsGetUint(e.tx, e.fx.nsVocab, []byte(term))
	if err != nil {
		return err
	}
	if df == 0 {
		return nil
	}
	idf := e.idf(df)
	return e.walkTerm(term, func(it fts.ChunkIterator, docID uint64) error {
		// BM25F: combine per-field TFs by weight into a pseudo-frequency, then
		// apply standard saturation + (global) length normalization. Unweighted
		// indexes take the exact v1 path (total TF), so scores are unchanged.
		tf, ok := e.postingTF(it)
		if !ok {
			return nil // out of the $fields scope
		}
		if tomb {
			e.acc.markTomb(docID)
			return nil
		}
		dl, derr := e.docLen(docID)
		if derr != nil {
			return derr
		}
		e.acc.addScore(docID, e.bm25(idf, tf, float64(dl)), reqBit)
		return nil
	})
}

// walkTerm streams every posting of term, chunk by chunk, through visit (the
// query's shared chunk iterator is parked on the posting; docID is its id).
// The loop is the hot path of every plain term and stays self-contained.
func (e *ftsExec) walkTerm(term string, visit func(it fts.ChunkIterator, docID uint64) error) error {
	cur := e.tx.NewCursor(e.fx.nsPost)
	defer cur.Close()
	e.prefixBuf = postingsTermPrefix(e.prefixBuf, term)
	prefix := e.prefixBuf
	if err := cur.Seek(prefix); err != nil {
		return err
	}
	for cur.Valid() {
		key, kerr := cur.Key()
		if kerr != nil {
			return kerr
		}
		if len(key) < len(prefix) || string(key[:len(prefix)]) != string(prefix) {
			break
		}
		val, verr := cur.Value()
		if verr != nil {
			return verr
		}
		it, ierr := e.chunkReader(val)
		if ierr != nil {
			return ierr
		}
		for it.Next() {
			if err := visit(it, it.DocID()); err != nil {
				return err
			}
		}
		if it.Err() != nil {
			return it.Err()
		}
		if err := cur.Next(); err != nil {
			return err
		}
	}
	return nil
}

// walkPostings streams the postings chunks under prefix (postingsTermPrefix of
// one term) through visit, reusing cur across calls: completions arrive in
// vocabulary order and postings keys are length-major, so a next term of the
// same length often sits on the leaf the cursor already holds (SeekNear takes
// the short path then, a full seek otherwise).
func (e *ftsExec) walkPostings(cur *btree.Cursor, prefix []byte, visit func(it fts.ChunkIterator, docID uint64) error) error {
	if err := cur.SeekNear(prefix); err != nil {
		return err
	}
	for cur.Valid() {
		key, kerr := cur.Key()
		if kerr != nil {
			return kerr
		}
		if len(key) < len(prefix) || string(key[:len(prefix)]) != string(prefix) {
			break
		}
		val, verr := cur.Value()
		if verr != nil {
			return verr
		}
		it, ierr := e.chunkReader(val)
		if ierr != nil {
			return ierr
		}
		for it.Next() {
			if err := visit(it, it.DocID()); err != nil {
				return err
			}
		}
		if it.Err() != nil {
			return it.Err()
		}
		if err := cur.Next(); err != nil {
			return err
		}
	}
	return nil
}

// forEachCompletion streams every vocabulary term with the given byte prefix,
// in vocabulary (byte) order, through fn — with its document frequency when
// withDF is set (the plan stats need it, the walk does not); term is valid
// for the call only. There is no cap: a prefix clause covers every completion,
// and costs what the completions' postings cost.
func (e *ftsExec) forEachCompletion(stem string, withDF bool, fn func(term []byte, df uint64) error) error {
	if stem == "" {
		return nil
	}
	cur := e.tx.NewCursor(e.fx.nsVocab)
	defer cur.Close()
	p := []byte(stem)
	if err := cur.Seek(p); err != nil {
		return err
	}
	for cur.Valid() {
		key, err := cur.Key()
		if err != nil {
			return err
		}
		if !bytes.HasPrefix(key, p) {
			break
		}
		var df uint64
		if withDF {
			val, verr := cur.Value()
			if verr != nil {
				return verr
			}
			df, _ = binary.Uvarint(val)
		}
		if err = fn(key, df); err != nil {
			return err
		}
		if err = cur.Next(); err != nil {
			return err
		}
	}
	return nil
}

// ftsMaxDocID bounds the IntDocID sequence a query trusts: ids are allocated
// one per inserted document and never reused, so a larger value is corruption
// (a bit-set index sized from it would be an absurd allocation).
const ftsMaxDocID = 1 << 36

// errFtsCorruptMeta reports an fts:meta value no healthy index can hold.
var errFtsCorruptMeta = errors.New("any-store: full-text index meta is corrupt; drop and recreate the index")

// docBits returns a cleared pooled bit set over IntDocID, sized from fts:meta
// seq (the largest id ever allocated, read once per query). The caller returns
// it with ftsPutDocBits.
func (e *ftsExec) docBits() (*ftsDocBits, error) {
	if e.maxDocID == 0 {
		seq, err := ftsGetUint(e.tx, e.fx.nsMeta, ftsMetaSeq)
		if err != nil {
			return nil, err
		}
		if seq > ftsMaxDocID {
			return nil, errFtsCorruptMeta
		}
		e.maxDocID = seq
	}
	return ftsGetDocBits(e.maxDocID), nil
}

// scorePhrase finds documents where the phrase terms occur at consecutive
// positions (anchored: starting at the document's first token) and contributes
// (or tombstones) a synthetic-term BM25 score: the term frequency is the number
// of adjacency-confirmed occurrences and the IDF is the sum of the constituent
// terms' IDFs (the standard phrase-IDF substitute).
func (e *ftsExec) scorePhrase(terms []string, anchored bool, reqBit uint64, tomb bool) error {
	idfSum, alive, err := e.phraseIDF(terms)
	if err != nil || !alive {
		return err
	}
	return e.phraseMerge(terms, func(docID uint64, posLists [][]uint32) error {
		cnt := phraseCount(posLists, anchored)
		if cnt == 0 {
			return nil
		}
		if tomb {
			e.acc.markTomb(docID)
			return nil
		}
		dl, derr := e.docLen(docID)
		if derr != nil {
			return derr
		}
		e.acc.addScore(docID, e.bm25(idfSum, float64(cnt), float64(dl)), reqBit)
		return nil
	})
}

// phraseIDF sums the constituent terms' IDFs. alive is false when some term is
// absent from the index (df == 0): the phrase then occurs nowhere.
func (e *ftsExec) phraseIDF(terms []string) (idfSum float64, alive bool, err error) {
	for _, t := range terms {
		df, derr := ftsGetUint(e.tx, e.fx.nsVocab, []byte(t))
		if derr != nil {
			return 0, false, derr
		}
		if df == 0 {
			return 0, false, nil
		}
		idfSum += e.idf(df)
	}
	return idfSum, true, nil
}

// phraseMerge zig-zags the terms' posting streams by IntDocID and calls visit
// for every document holding all of them, with each term's in-scope positions
// (ascending) in term order. posLists is reused between calls.
func (e *ftsExec) phraseMerge(terms []string, visit func(docID uint64, posLists [][]uint32) error) error {
	streams := make([]*termStream, len(terms))
	for i, t := range terms {
		streams[i] = newTermStream(e.tx, e.fx.nsPost, t)
	}
	defer func() {
		for _, s := range streams {
			s.close()
		}
	}()

	posLists := make([][]uint32, len(terms))
	for {
		// All streams must be live to have a common document.
		live := true
		for _, s := range streams {
			if s.err != nil {
				return s.err
			}
			if !s.valid {
				live = false
				break
			}
		}
		if !live {
			break
		}
		// Target = max current docID; seek every stream up to it.
		target := streams[0].docID
		for _, s := range streams[1:] {
			if s.docID > target {
				target = s.docID
			}
		}
		allMatch := true
		exhausted := false
		for _, s := range streams {
			s.seek(target)
			if s.err != nil {
				return s.err
			}
			if !s.valid {
				exhausted = true
				break
			}
			if s.docID != target {
				allMatch = false
			}
		}
		if exhausted {
			break
		}
		if !allMatch {
			continue // some stream advanced past target; recompute max
		}
		// Common document: decode positions and hand them over.
		for i, s := range streams {
			posLists[i] = s.positions(e, posLists[i][:0])
			if s.err != nil {
				return s.err
			}
		}
		if err := visit(target, posLists); err != nil {
			return err
		}
		for _, s := range streams {
			s.next()
		}
	}
	return nil
}

// phraseCount is the number of occurrences of the phrase whose terms' positions
// are posLists: every adjacent run, or for an anchored phrase the single run
// starting at position 0.
func phraseCount(posLists [][]uint32, anchored bool) uint32 {
	if anchored {
		if anchoredAt(posLists) {
			return 1
		}
		return 0
	}
	return countAdjacent(posLists)
}

// anchoredAt reports whether the phrase starts at the document's first token:
// posLists[i] holds position i for every i.
func anchoredAt(posLists [][]uint32) bool {
	for i, l := range posLists {
		if _, found := slices.BinarySearch(l, uint32(i)); !found {
			return false
		}
	}
	return true
}

// countAdjacent counts positions b at which the phrase occurs: posLists[0] holds
// b, posLists[1] holds b+1, … posLists[k] holds b+k. Each list is ascending.
func countAdjacent(posLists [][]uint32) uint32 {
	var cnt uint32
	for _, b := range posLists[0] {
		ok := true
		for i := 1; i < len(posLists); i++ {
			if _, found := slices.BinarySearch(posLists[i], b+uint32(i)); !found {
				ok = false
				break
			}
		}
		if ok {
			cnt++
		}
	}
	return cnt
}

// docLen returns a document's token length, reusing the per-query value buffer.
func (e *ftsExec) docLen(docID uint64) (uint32, error) {
	dl, buf, err := ftsDocLenBuf(e.tx, e.fx.nsDocinfo, docID, e.dlBuf)
	e.dlBuf = buf
	return dl, err
}

// ftsCandidateStream lazily materializes the ranked (IntDocID, score) pairs in
// acc.scratch into (docId, score) candidates as the planner pulls them: one
// reverse-map lookup + one copy into a reusable buffer per consumed candidate.
// It owns the pooled accumulator until Close.
type ftsCandidateStream struct {
	tx     *btree.ReadTx
	fx     *ftsIndex
	acc    *ftsScoreAcc
	idx    int
	mapKey []byte
	idBuf  []byte
}

// Next returns the next candidate's docId (valid until the following Next
// call) and score.
func (s *ftsCandidateStream) Next() (docId []byte, score float64, ok bool, err error) {
	for s.idx < len(s.acc.scratch) {
		r := s.acc.scratch[s.idx]
		s.idx++
		s.mapKey = ftsMapReverseKey(s.mapKey, r.docID)
		idBuf, gerr := s.tx.AppendValue(s.fx.nsMap, s.mapKey, s.idBuf[:0])
		if gerr != nil {
			if errors.Is(gerr, btree.ErrKeyNotFound) {
				continue // stale posting (doc removed) — skip
			}
			return nil, 0, false, gerr
		}
		s.idBuf = idBuf
		return s.idBuf, r.score, true, nil
	}
	return nil, 0, false, nil
}

func (s *ftsCandidateStream) Close() {
	if s.acc != nil {
		ftsPutAcc(s.acc)
		s.acc = nil
	}
}

// scoredDoc is one accumulated (IntDocID, BM25 score) pair.
type scoredDoc struct {
	docID uint64
	score float64
}

// ftsScoreAcc is a flat open-addressing accumulator from a dense IntDocID to a
// summed BM25 score, with O(1) generation reset. It is the FTS read-path analog
// of internal/vivf's u32fmap (which replaced a per-query map[uint32]float32):
// IntDocIDs are dense, so linear probing over a power-of-two table with a
// splitmix64 mix beats the Go map's hashing, and reset bumps a tag instead of
// clearing. Pooled across queries and pointer-free (no GC scan cost).
type ftsScoreAcc struct {
	key  []uint64
	val  []float64
	seen []uint32 // slot occupied iff seen[i] == gen
	req  []uint64 // bitmask of required clauses this doc satisfied (AND semantics)
	tomb []bool   // doc excluded by a negated (-term) clause
	gen  uint32
	mask uint32
	n    int

	// scratch is the pooled rank buffer the accumulated pairs are sorted in;
	// it lives here so the per-query []scoredDoc is reused across queries.
	scratch []scoredDoc
}

var ftsScoreAccPool = sync.Pool{New: func() any { return &ftsScoreAcc{} }}

// ftsAccMaxPooled bounds the accumulator size kept in the pool. A high-DF query
// over a large corpus can grow the table to many MB; returning that to a
// sync.Pool would let every P pin a giant buffer (unbounded RAM on a constrained
// device). So an oversized table is dropped on return (GC reclaims it; the next
// user reallocates the small init size). Typical/small tables stay pooled, so the
// common case still allocates nothing. Mirrors the write path's arena shrink.
const ftsAccMaxPooled = 1 << 16 // ~64k slots ≈ a few MB across the parallel arrays

// ftsPutAcc returns an accumulator to the pool, dropping its backing arrays first
// if they grew past ftsAccMaxPooled so pooled RAM stays bounded.
func ftsPutAcc(acc *ftsScoreAcc) {
	if cap(acc.key) > ftsAccMaxPooled {
		acc.key, acc.val, acc.seen, acc.req, acc.tomb = nil, nil, nil, nil, nil
		acc.mask, acc.n, acc.gen = 0, 0, 0 // force reset() to reallocate small
	}
	if cap(acc.scratch) > ftsAccMaxPooled {
		acc.scratch = nil
	}
	ftsScoreAccPool.Put(acc)
}

// hashU64 is the splitmix64 finalizer.
func hashU64(x uint64) uint64 {
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	return x
}

// reset clears the accumulator in O(1) after the first call (bumps the generation).
func (m *ftsScoreAcc) reset() {
	if m.key == nil {
		const init = 1024 // power of two; grows on demand
		m.key = make([]uint64, init)
		m.val = make([]float64, init)
		m.seen = make([]uint32, init)
		m.req = make([]uint64, init)
		m.tomb = make([]bool, init)
		m.mask = init - 1
		m.gen = 1
		m.n = 0
		return
	}
	m.n = 0
	m.gen++
	if m.gen == 0 { // wrapped: stale tags could false-hit, so clear once
		for i := range m.seen {
			m.seen[i] = 0
		}
		m.gen = 1
	}
}

// addScore sums d into key's accumulated score, inserting the key on first
// sight, and ORs reqBit into the doc's satisfied-required-clauses mask. A plain
// (non-required) contribution passes reqBit == 0.
func (m *ftsScoreAcc) addScore(key uint64, d float64, reqBit uint64) {
	pos := uint32(hashU64(key)) & m.mask
	for m.seen[pos] == m.gen {
		if m.key[pos] == key {
			m.val[pos] += d
			m.req[pos] |= reqBit
			return
		}
		pos = (pos + 1) & m.mask
	}
	if m.n >= int(m.mask-m.mask/4) { // keep load < 0.75
		m.grow()
		pos = uint32(hashU64(key)) & m.mask
		for m.seen[pos] == m.gen {
			pos = (pos + 1) & m.mask
		}
	}
	m.seen[pos] = m.gen
	m.key[pos] = key
	m.val[pos] = d
	m.req[pos] = reqBit
	m.tomb[pos] = false
	m.n++
}

// markTomb excludes key from the result if it is present in the accumulator (a
// negated clause). A key not already scored by a positive clause is ignored —
// negation only removes, it never introduces documents.
func (m *ftsScoreAcc) markTomb(key uint64) {
	pos := uint32(hashU64(key)) & m.mask
	for m.seen[pos] == m.gen {
		if m.key[pos] == key {
			m.tomb[pos] = true
			return
		}
		pos = (pos + 1) & m.mask
	}
}

// appendTo appends the live (docID, score) pairs to dst, dropping tombstoned
// docs and — when requiredAll != 0 — any doc that did not satisfy every required
// clause (its mask must cover requiredAll).
func (m *ftsScoreAcc) appendTo(dst []scoredDoc, requiredAll uint64) []scoredDoc {
	for i := range m.key {
		if m.seen[i] != m.gen || m.tomb[i] {
			continue
		}
		if requiredAll != 0 && m.req[i]&requiredAll != requiredAll {
			continue
		}
		dst = append(dst, scoredDoc{m.key[i], m.val[i]})
	}
	return dst
}

func (m *ftsScoreAcc) grow() {
	size := len(m.key) * 2
	nkey := make([]uint64, size)
	nval := make([]float64, size)
	nseen := make([]uint32, size)
	nreq := make([]uint64, size)
	ntomb := make([]bool, size)
	nmask := uint32(size - 1)
	g := m.gen
	for i := range m.key {
		if m.seen[i] != g {
			continue
		}
		p := uint32(hashU64(m.key[i])) & nmask
		for nseen[p] == g {
			p = (p + 1) & nmask
		}
		nseen[p] = g
		nkey[p] = m.key[i]
		nval[p] = m.val[i]
		nreq[p] = m.req[i]
		ntomb[p] = m.tomb[i]
	}
	m.key, m.val, m.seen, m.req, m.tomb, m.mask = nkey, nval, nseen, nreq, ntomb, nmask
}

// computeStats gathers the storage + corpus statistics of the full-text index:
// the five namespaces' on-disk sizes plus the maintained counters (doc count,
// total tokens) and the distinct-term count (vocab namespace entry count).
func (fx *ftsIndex) computeStats(tx *btree.ReadTx, pageSize int) (FtsIndexStats, error) {
	bytesOf := func(ns *btree.Namespace) (int, int, error) {
		sz, err := tx.NamespaceSize(ns)
		if err != nil {
			return 0, 0, err
		}
		return sz.TotalPages() * pageSize, sz.Entries, nil
	}

	postBytes, _, err := bytesOf(fx.nsPost)
	if err != nil {
		return FtsIndexStats{}, err
	}
	vocabBytes, vocabEntries, err := bytesOf(fx.nsVocab)
	if err != nil {
		return FtsIndexStats{}, err
	}
	mapBytes, _, err := bytesOf(fx.nsMap)
	if err != nil {
		return FtsIndexStats{}, err
	}
	infoBytes, _, err := bytesOf(fx.nsDocinfo)
	if err != nil {
		return FtsIndexStats{}, err
	}
	metaBytes, _, err := bytesOf(fx.nsMeta)
	if err != nil {
		return FtsIndexStats{}, err
	}

	n, err := ftsGetUint(tx, fx.nsMeta, ftsMetaCount)
	if err != nil {
		return FtsIndexStats{}, err
	}
	totalTokens, err := ftsGetUint(tx, fx.nsMeta, ftsMetaTokens)
	if err != nil {
		return FtsIndexStats{}, err
	}

	fs := FtsIndexStats{
		Name:          fx.info.Name,
		Fields:        append([]string(nil), fx.info.Fields...),
		DocCount:      int(n),
		VocabSize:     vocabEntries,
		TotalTokens:   int(totalTokens),
		PostingsBytes: postBytes,
		VocabBytes:    vocabBytes,
		DocmapBytes:   mapBytes,
		DocinfoBytes:  infoBytes,
		MetaBytes:     metaBytes,
	}
	fs.SizeBytes = postBytes + vocabBytes + mapBytes + infoBytes + metaBytes
	if n > 0 {
		fs.AvgDocLen = float64(totalTokens) / float64(n)
	}
	return fs, nil
}

// postingsTermPrefix builds the key prefix shared by all chunks of a term:
// uvarint(len(term)) | term. (postingsKey appends the 8-byte chunkID.)
func postingsTermPrefix(dst []byte, term string) []byte {
	dst = binary.AppendUvarint(dst[:0], uint64(len(term)))
	return append(dst, term...)
}

// postingsTermPrefixBytes is postingsTermPrefix for a borrowed term.
func postingsTermPrefixBytes(dst []byte, term []byte) []byte {
	dst = binary.AppendUvarint(dst[:0], uint64(len(term)))
	return append(dst, term...)
}

func ftsGetUint(tx *btree.ReadTx, ns *btree.Namespace, key []byte) (uint64, error) {
	n, _, err := ftsGetUintOk(tx, ns, key)
	return n, err
}

// ftsGetUintOk is ftsGetUint reporting existence: an absent key is (0, false, nil).
func ftsGetUintOk(tx *btree.ReadTx, ns *btree.Namespace, key []byte) (uint64, bool, error) {
	n, ok, _, err := ftsGetUintOkBuf(tx, ns, key, nil)
	return n, ok, err
}

// ftsGetUintOkBuf is ftsGetUintOk with a caller-owned value buffer — the
// prober calls it once per candidate, and tx.Get's nil-buffer AppendValue
// would allocate every time (same rationale as ftsDocLenBuf).
func ftsGetUintOkBuf(tx *btree.ReadTx, ns *btree.Namespace, key, buf []byte) (uint64, bool, []byte, error) {
	v, err := tx.AppendValue(ns, key, buf[:0])
	if err != nil {
		if errors.Is(err, btree.ErrKeyNotFound) {
			return 0, false, buf, nil
		}
		return 0, false, buf, err
	}
	n, _ := binary.Uvarint(v)
	return n, true, v, nil
}

// ftsDocLenBuf returns the stored document length, using a caller-owned value buffer: the BM25
// accumulation loop calls it once per posting, and tx.Get's nil-buffer
// AppendValue would allocate every time.
func ftsDocLenBuf(tx *btree.ReadTx, ns *btree.Namespace, docID uint64, buf []byte) (uint32, []byte, error) {
	var k [8]byte
	binary.BigEndian.PutUint64(k[:], docID)
	v, err := tx.AppendValue(ns, k[:], buf[:0])
	if err != nil {
		if errors.Is(err, btree.ErrKeyNotFound) {
			return 0, buf, nil
		}
		return 0, buf, err
	}
	n, _ := binary.Uvarint(v)
	return uint32(n), v, nil
}

// ftsSource finds the query's $text clause and the full-text index of schema
// version s that serves it, and returns fx == nil when the condition has no
// $text. It errors for an invalid placement, a missing full-text index, two
// of them, or a $fields scope the index does not cover. validateSources runs
// it before the verbs' empty-result shortcut, as MongoDB looks the text index
// up when it parses $text (TextMatchExpression), before any folding.
func (q *collQuery) ftsSource(s *collSchema) (text query.Text, fx *ftsIndex, err error) {
	text, hasText, err := findTextFilter(q.cond)
	if err != nil || !hasText {
		return query.Text{}, nil, err
	}
	fxs := s.ftsIndexes
	if len(fxs) == 0 {
		return query.Text{}, nil, ErrNoFulltextIndex
	}
	// Creating a second full-text index is rejected (ErrMultipleFulltextIndexes),
	// but a database written before that guard can still carry two. Refuse the
	// query rather than silently searching whichever one load order puts first.
	if len(fxs) > 1 {
		return query.Text{}, nil, fmt.Errorf("%w (%q and %q)",
			ErrMultipleFulltextIndexes, fxs[0].info.Name, fxs[1].info.Name)
	}
	if _, _, err = fxs[0].resolveScope(text.Fields); err != nil {
		return query.Text{}, nil, err
	}
	return text, fxs[0], nil
}

// detectFtsQuery inspects the query's condition for a $text clause. If present,
// it returns an FtsQuerySpec (whose search closure runs BM25 over the
// collection's full-text index) and the residual filter (everything except the
// $text clause). If absent, it returns (nil, q.cond, nil). Mirrors
// detectVectorQuery. An error is returned for invalid placement or a missing
// full-text index (ftsSource).
func (q *collQuery) detectFtsQuery(s *collSchema) (*qplanner.FtsQuerySpec, query.Filter, error) {
	text, fx, err := q.ftsSource(s)
	if err != nil {
		return nil, nil, err
	}
	if fx == nil {
		return nil, q.cond, nil
	}
	clauses := text.ParsedClauses()
	spec := &qplanner.FtsQuerySpec{
		IndexName:  fx.info.Name,
		Ordered:    true, // searchCandidates returns score-descending
		NeedScores: true, // compilePlan sets this from planOpts (Iter only)
		// fx is of the version resolved for the transaction the plan runs in.
		Search: func(tx *btree.ReadTx) (qplanner.FtsCandidateStream, error) {
			return fx.searchCandidates(tx, text)
		},
		Probe: func(tx *btree.ReadTx) (qplanner.FtsProber, error) {
			return fx.newFtsProber(tx, text)
		},
		StatsFn: func(tx *btree.ReadTx) (qplanner.FtsPlanStats, error) {
			return fx.planStats(tx, text)
		},
	}
	if ftsHasPrefix(clauses) {
		// A prefix clause has no probe form: its merged-completion IDF is the
		// number of documents holding any completion, known only after the
		// completions' postings are walked in full. A nil Probe makes the
		// driver the only legal plan; compilePlan then computes the stats
		// (one vocabulary scan) for Explain only.
		spec.Probe = nil
	}
	residual := ftsResidualFilter(q.cond)
	// HARD post-condition, mirroring detectKnnQuery's ContainsKnn assert: a
	// Text leaking into the residual FilterIter fails OPEN (Text.Ok returns
	// true unconditionally), so today a leak only wastes a predicate — but
	// any future fail-closed Text.Ok, or a residual evaluated against
	// non-candidates, would turn it into silent 0-row results on every verb.
	if query.ContainsText(residual) {
		return nil, nil, fmt.Errorf("%w: internal: $text survived residual extraction", errFtsBadPlacement)
	}
	return spec, residual, nil
}

// ftsHasPrefix reports whether any clause is a prefix (foo*, "foo bar"*).
func ftsHasPrefix(clauses []query.TextClause) bool {
	for _, c := range clauses {
		if c.Prefix {
			return true
		}
	}
	return false
}

// ftsSorter maps the query's sort to the planner's sorter for a $text query:
// the default (nil) and the relevance projection {$meta:"textScore"} both yield
// the FtsIter's intrinsic score-descending order (nil → no SortIter); any other
// sort is a real field that needs a SortIter.
func ftsSorter(s query.Sort) query.Sort {
	if s == nil || query.IsTextScoreSort(s) {
		return nil
	}
	return s
}

// readsScore reports whether the filter or the sort reads the field _score or
// a path under it: in a $text query, the relevance. A filter or a sorter of
// the caller's own may read any field: it is taken to read this one.
func readsScore(f query.Filter, s query.Sort) bool {
	if s != nil {
		if callersSort(s) {
			return true
		}
		for _, sf := range s.Fields() {
			// A field with no path sorts by the whole document.
			if sf.Field == qplanner.ScoreField || len(sf.Path) == 0 || sf.Path[0] == qplanner.ScoreField {
				return true
			}
		}
	}
	return filterReadsField(f, qplanner.ScoreField)
}

// callersSort reports whether the sort holds a sorter of the caller's own:
// one that is no query.SortField, relevance sort or list of those, and
// builds its key its own way.
func callersSort(s query.Sort) bool {
	switch v := s.(type) {
	case *query.SortField, query.TextScoreSort, *query.TextScoreSort:
		return false
	case query.Sorts:
		for _, e := range v {
			if callersSort(e) {
				return true
			}
		}
		return false
	}
	return true
}

// filterReadsField reports whether the filter reads the document's field, or
// a path under it: through a key on it, or through a condition that is given
// the document itself, at the root or under a key with no path, and reads
// every field of it. A filter this package does not know is such a one. A
// key nested in another reads below that one's path, never the document's
// own field.
func filterReadsField(f query.Filter, field string) bool {
	switch v := f.(type) {
	case nil, query.All, *query.All, query.Text, *query.Text, query.Knn, *query.Knn:
		// No value read.
		return false
	case query.And:
		return anyReadsField(v, field)
	case *query.And:
		return anyReadsField(*v, field)
	case query.Or:
		return anyReadsField(v, field)
	case *query.Or:
		return anyReadsField(*v, field)
	case query.Nor:
		return anyReadsField(v, field)
	case *query.Nor:
		return anyReadsField(*v, field)
	case query.Not:
		return filterReadsField(v.Filter, field)
	case *query.Not:
		return filterReadsField(v.Filter, field)
	case query.Key:
		return keyReadsField(v, field)
	case *query.Key:
		return keyReadsField(*v, field)
	}
	// A condition on the value it is given, here the document: every field.
	return true
}

// keyReadsField is filterReadsField for a key: its path decides, and with no
// path its filter is given the document.
func keyReadsField(k query.Key, field string) bool {
	if len(k.Path) == 0 {
		return filterReadsField(k.Filter, field)
	}
	return k.Path[0] == field
}

func anyReadsField(fs []query.Filter, field string) bool {
	for _, c := range fs {
		if filterReadsField(c, field) {
			return true
		}
	}
	return false
}

// findTextFilter locates the $text predicate in a parsed filter. v1 supports a
// $text only at the top level or directly inside an $and (AND context); a $text
// nested under $or/$nor/$not/Key is rejected. Returns (text, found, error).
// Every composite is matched in BOTH value and pointer form — the same
// contract as query.FilterTreeAny: programmatic filters (ParseCondition
// passes a query.Filter through verbatim) legally build pointer nodes, and a
// detection walk narrower than the strip/post-condition walk would either
// silently skip the $text (fail-open: Text.Ok returns true) or trip the
// residual assert on shapes detection accepted.
func findTextFilter(f query.Filter) (query.Text, bool, error) {
	switch ft := f.(type) {
	case query.Text:
		return ft, true, nil
	case *query.Text:
		return *ft, true, nil
	case query.And:
		return findTextInAnd(ft)
	case *query.And:
		return findTextInAnd(*ft)
	case query.Key, *query.Key, query.Or, *query.Or, query.Nor, *query.Nor, query.Not, *query.Not:
		if query.ContainsText(f) {
			return query.Text{}, false, errFtsBadPlacement
		}
	}
	return query.Text{}, false, nil
}

func findTextInAnd(and query.And) (query.Text, bool, error) {
	var found query.Text
	var ok bool
	for _, sub := range and {
		t, has, err := findTextFilter(sub)
		if err != nil {
			return query.Text{}, false, err
		}
		if has {
			if ok {
				return query.Text{}, false, errFtsMultiple
			}
			found, ok = t, true
		}
	}
	return found, ok, nil
}

var (
	errFtsBadPlacement = errors.New("any-store: $text must be at the top level or inside $and (not under $or/$nor/$not)")
	errFtsMultiple     = errors.New("any-store: only one $text expression is supported per query")
)

// ftsResidualFilter returns the filter with the $text clause removed — the
// predicate the planner's FilterIter applies to the BM25-ranked candidates. A
// query that is just $text leaves no residual (query.All). It recurses
// through And in both forms, mirroring knnResidualFilter: detection
// (findTextInAnd) recurses into nested $and, so the strip must too — a
// shallow strip would hand the FilterIter a residual still containing the
// Text node.
func ftsResidualFilter(f query.Filter) query.Filter {
	if r := ftsStripText(f); r != nil {
		return r
	}
	return query.All{}
}

func ftsStripText(f query.Filter) query.Filter {
	switch ft := f.(type) {
	case query.Text, *query.Text:
		return nil
	case query.And:
		rest := make(query.And, 0, len(ft))
		for _, sub := range ft {
			if r := ftsStripText(sub); r != nil {
				rest = append(rest, r)
			}
		}
		switch len(rest) {
		case 0:
			return nil
		case 1:
			return rest[0]
		default:
			return rest
		}
	case *query.And:
		return ftsStripText(query.And(*ft))
	}
	return f
}
