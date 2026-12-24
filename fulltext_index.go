package anystore

import (
	"context"
	"encoding/binary"
	"errors"
	"slices"

	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-store/v2/internal/btree"
	"github.com/anyproto/any-store/v2/internal/fts"
)

// fulltext_index.go implements the write side of the full-text index: the five
// B-tree namespaces and the per-document maintenance run inside the write tx.
// See docs/fts/DESIGN.md for the format and rationale. The pure algorithms
// (analysis, postings codec) live in internal/fts.

// ftsPosGap is the position gap inserted between two indexed fields so a phrase
// query cannot match across a field boundary (title end → body start).
const ftsPosGap = 100

// fts namespace parts (per index): ftx:<coll>:<index>:<part>
const (
	ftsPartMap     = "map"  // StringDocID ⇄ IntDocID
	ftsPartMeta    = "meta" // global counters (seq, N, tokens)
	ftsPartVocab   = "vocab"
	ftsPartDocinfo = "info" // IntDocID → doc length (tokens)
	ftsPartPost    = "post" // Tuple(term, chunkID) → postings chunk
)

func ftsNsName(collName, indexName, part string) string {
	return "ftx:" + collName + ":" + indexName + ":" + part
}

// docmap key prefixes (the forward and reverse maps share one namespace).
const (
	ftsMapForward = 'f' // 'f' + stringID  → uvarint(IntDocID)
	ftsMapReverse = 'r' // 'r' + IntDocID8 → stringID
)

// meta keys.
var (
	ftsMetaSeq    = []byte("seq") // last allocated IntDocID
	ftsMetaCount  = []byte("N")   // number of indexed documents
	ftsMetaTokens = []byte("tok") // total tokens across all documents
	ftsMetaFormat = []byte("fmt") // on-disk postings format version (see fts.PostingsVersion)
)

// ftsIndex is a live full-text index bound to its five namespaces.
type ftsIndex struct {
	c    *collection
	info IndexInfo

	fieldPaths [][]string

	nsMap     *btree.Namespace
	nsMeta    *btree.Namespace
	nsVocab   *btree.Namespace
	nsDocinfo *btree.Namespace
	nsPost    *btree.Namespace

	// nsNames holds the five namespace names in bindNamespaces order, and
	// catalogKey the index's system-namespace key — the identity of the
	// generation this handle was built from, captured at construction/bind and
	// immutable (see index.nsName).
	nsNames    [5]string
	catalogKey []byte

	az *fts.Analyzer

	// pending is the per-tx write-back buffer (postings + vocab deltas), flushed
	// at commit. See fulltext_pending.go.
	pending ftsPending
	// touched: the open write transaction has buffered into pending, and
	// the index is in its collection's ftsTouched (markDirty). Writer-owned.
	touched bool

	// leadingTokenless is set by appendFieldTokens (reset by analyzeInto)
	// when the document's first token comes from an array element preceded,
	// in the same array, by elements that yielded none: the one shape whose
	// positions builds up to v2.3.0 laid out differently (shifted by a gap per
	// such element). updateDoc rewrites a flagged document whole instead of
	// diffing, so stored positions from either layout never mix with new
	// ones. legacyLeadingGap reproduces the old layout for tests.
	leadingTokenless bool
	legacyLeadingGap bool

	// nFields is the number of indexed fields (== len(fieldPaths)); each token's
	// field index keys into the FieldMask / per-field TF of the v2 postings.
	nFields int

	// scratch buffers, writer-owned (single writer, serialized by the btree write lock)
	keyBuf   []byte
	valBuf   []byte
	tokBuf   []fts.Token         // analyze() output (also old-doc tokens in updateDoc)
	tokBufB  []fts.Token         // new-doc tokens in updateDoc
	termBufA map[string][]uint32 // reused term->positions for insert/delete + old-doc
	termBufB map[string][]uint32 // reused term->positions for new-doc in updateDoc
	chunkPL  []fts.Posting
	mergeBuf []fts.Posting // flushChunk merge scratch

	// fieldStarts[f] is the global position at which indexed field f begins (after
	// the per-field gap). analyzeInto fills it so fieldBreakdown can attribute each
	// term position to its field. fieldTFBuf is the reused dense per-field TF scratch.
	fieldStarts []uint32
	// fieldStartsOld snapshots the OLD document's fieldStarts in updateDoc (analyzeInto
	// overwrites fieldStarts with the new doc's), for sameFields.
	fieldStartsOld []uint32
	fieldTFBuf     []uint32

	// flushChunk scratch: decoded-positions arena, decoded per-field-TF arena,
	// existing-chunk value buffer, sorted added-id buffer — reused across chunks.
	posDecode   []uint32
	tfDecode    []uint32
	chunkValBuf []byte
	addIDsBuf   []uint64

	// posFree recycles per-term position slices harvested by termPostingsInto
	// when it clears its map (clear() would otherwise drop their capacity and
	// force one allocation per distinct term per document).
	posFree [][]uint32
}

// newFtsIndex makes the handle of a full-text index of the collection, under
// the name collName that the view it is read from has for it (see
// catalogKey).
func newFtsIndex(c *collection, collName string, info IndexInfo) (*ftsIndex, error) {
	fx := &ftsIndex{c: c, info: info, az: fts.NewAnalyzer(),
		catalogKey: indexKey(collName, info.Name)}
	for _, field := range info.Fields {
		fields, _ := parseIndexField(field)
		if slices.Contains(fields, "") {
			return nil, errors.New("fts: invalid index field: '" + field + "'")
		}
		fx.fieldPaths = append(fx.fieldPaths, fields)
	}
	if len(fx.fieldPaths) == 0 {
		return nil, errors.New("fts: index requires at least one field")
	}
	if len(fx.fieldPaths) > fts.MaxFields {
		return nil, errors.New("fts: too many full-text fields (max 64)")
	}
	fx.nFields = len(fx.fieldPaths)
	if p := info.Fulltext; p != nil {
		if p.B < 0 || p.B > 1 {
			return nil, errors.New("fts: Fulltext.B must be in [0,1]")
		}
		if p.K1 < 0 {
			return nil, errors.New("fts: Fulltext.K1 must be >= 0")
		}
		for field, w := range p.Weights {
			if !slices.Contains(info.Fields, field) {
				return nil, errors.New("fts: Fulltext.Weights references unknown field: " + field)
			}
			if w < 0 {
				return nil, errors.New("fts: Fulltext.Weights must be >= 0 for field: " + field)
			}
		}
	}
	return fx, nil
}

// Len returns the number of indexed documents — the maintained N counter, not
// a namespace scan; documents with no indexable text are excluded (Index
// interface).
// Len is the document count of the index of this name as the transaction of
// ctx has it (see index.Len).
func (fx *ftsIndex) Len(ctx context.Context) (count int, err error) {
	err = fx.c.db.doReadTx(ctx, func(tx *btree.ReadTx) error {
		s, txErr := fx.c.resolve(tx)
		if txErr != nil {
			return txErr
		}
		for _, cur := range s.ftsIndexes {
			if cur.info.Name == fx.info.Name {
				n, nErr := ftsGetUint(tx, cur.nsMeta, ftsMetaCount)
				count = int(n)
				return nErr
			}
		}
		return ErrIndexNotFound
	})
	return
}

// bindNamespaces resolves (does not create) the five namespaces of the index
// of the collection collName through resolve, a view's GetNamespace.
func (fx *ftsIndex) bindNamespaces(collName string, resolve func(name string) (*btree.Namespace, error)) (err error) {
	parts := []struct {
		name string
		dst  **btree.Namespace
	}{
		{ftsPartMap, &fx.nsMap},
		{ftsPartMeta, &fx.nsMeta},
		{ftsPartVocab, &fx.nsVocab},
		{ftsPartDocinfo, &fx.nsDocinfo},
		{ftsPartPost, &fx.nsPost},
	}
	for i, p := range parts {
		name := ftsNsName(collName, fx.info.Name, p.name)
		ns, e := resolve(name)
		if e != nil {
			return e
		}
		*p.dst = ns
		fx.nsNames[i] = name
	}
	return nil
}

func (fx *ftsIndex) Info() IndexInfo { return fx.info }

// sameRoots reports that o binds the same five namespaces at the same root
// pages. All five, not just meta: freelist reuse can land one recreated root
// on its freed predecessor's page number.
func (fx *ftsIndex) sameRoots(o *ftsIndex) bool {
	mine := [...]*btree.Namespace{fx.nsMap, fx.nsMeta, fx.nsVocab, fx.nsDocinfo, fx.nsPost}
	theirs := [...]*btree.Namespace{o.nsMap, o.nsMeta, o.nsVocab, o.nsDocinfo, o.nsPost}
	for i := range mine {
		if mine[i] == nil || theirs[i] == nil || fx.nsNames[i] != o.nsNames[i] ||
			mine[i].RootPage() != theirs[i].RootPage() {
			return false
		}
	}
	return true
}

// ---- analysis -------------------------------------------------------------

// analyzeInto runs the analyzer over all indexed fields of the document and
// returns the flat token stream, reusing dst (positions are offset per field by
// ftsPosGap so phrases cannot bridge fields). It also records fx.fieldStarts: the
// global position at which each field begins, so fieldBreakdown can attribute
// every term position to its field for the per-field TF of the v2 postings. The
// next field's base is the current field's max position + 1 + gap, which keeps
// field position ranges contiguous and non-overlapping even for multi-element
// array fields; a field without tokens leaves the base to the next one.
func (fx *ftsIndex) analyzeInto(dst []fts.Token, it item) []fts.Token {
	dst = dst[:0]
	val := it.Value()
	fx.fieldStarts = append(fx.fieldStarts[:0], make([]uint32, fx.nFields)...)
	fx.leadingTokenless = false
	var base uint32
	for fieldIdx, path := range fx.fieldPaths {
		fx.fieldStarts[fieldIdx] = base
		fv := val.Get(path...)
		before := len(dst)
		dst = fx.appendFieldTokens(dst, fv, base)
		if len(dst) > before {
			base = dst[len(dst)-1].Pos + 1 + ftsPosGap
		}
	}
	return dst
}

// fieldBreakdown attributes a term's ascending global positions to their indexed
// fields (using fieldStarts) and returns the FieldMask plus the dense per-field
// TF (length nFields, reusing fieldTFBuf). Positions are ascending and field
// ranges are contiguous, so a single forward walk suffices.
func (fx *ftsIndex) fieldBreakdown(positions []uint32) (mask uint64, denseTF []uint32) {
	tf := fx.fieldTFBuf[:0]
	for i := 0; i < fx.nFields; i++ {
		tf = append(tf, 0)
	}
	f := 0
	for _, p := range positions {
		f = fieldAt(fx.fieldStarts, f, p)
		tf[f]++
	}
	for i, c := range tf {
		if c > 0 {
			mask |= uint64(1) << uint(i)
		}
	}
	fx.fieldTFBuf = tf
	return mask, tf
}

// fieldAt is the field that position p falls into, given the fields' starts and
// a field f at or before it.
func fieldAt(starts []uint32, f int, p uint32) int {
	for f+1 < len(starts) && p >= starts[f+1] {
		f++
	}
	return f
}

// sameFields reports whether positions (ascending) fall into the same fields in
// updateDoc's old document as in its new one.
func (fx *ftsIndex) sameFields(positions []uint32) bool {
	var oldField, newField int
	for _, p := range positions {
		oldField = fieldAt(fx.fieldStartsOld, oldField, p)
		newField = fieldAt(fx.fieldStarts, newField, p)
		if oldField != newField {
			return false
		}
	}
	return true
}

// appendFieldTokens analyzes a single field value (string, or array of strings)
// and appends its tokens to dst with positions shifted by base.
func (fx *ftsIndex) appendFieldTokens(dst []fts.Token, fv *anyenc.Value, base uint32) []fts.Token {
	if fv == nil {
		return dst
	}
	switch fv.Type() {
	case anyenc.TypeString:
		sb, err := fv.StringBytes()
		if err != nil {
			return dst
		}
		dst = fx.appendText(dst, string(sb), base)
	case anyenc.TypeArray:
		arr, err := fv.Array()
		if err != nil {
			return dst
		}
		tokenlessFirst := false // a token-less element seen before the document's first token
		for _, av := range arr {
			if av.Type() != anyenc.TypeString {
				continue
			}
			sb, err := av.StringBytes()
			if err != nil {
				continue
			}
			before := len(dst)
			dst = fx.appendText(dst, string(sb), base)
			if before == 0 && len(dst) > 0 && tokenlessFirst {
				fx.leadingTokenless = true // the shape builds up to v2.3.0 shifted
			}
			// Keep array elements on separate position runs too. Advance past the
			// element's last emitted position (not by a fixed step): an element with
			// >= ftsPosGap tokens would otherwise overlap the next element's range,
			// producing false cross-element phrase matches and non-ascending
			// per-term position lists (breaking AppendChunk's ascending contract
			// and countAdjacent's binary search). An element with no tokens
			// leaves the base alone, so a token-less leading element keeps the
			// document's first token at position 0 (the ^ anchor); builds before
			// this rule advanced it (see leadingTokenless).
			switch {
			case len(dst) > 0:
				base = dst[len(dst)-1].Pos + 1 + ftsPosGap
			case fx.legacyLeadingGap:
				base += ftsPosGap
			default:
				tokenlessFirst = true
			}
		}
	}
	return dst
}

func (fx *ftsIndex) appendText(dst []fts.Token, text string, base uint32) []fts.Token {
	start := len(dst)
	dst = fx.az.Append(dst, text)
	if base != 0 {
		for i := start; i < len(dst); i++ {
			dst[i].Pos += base
		}
	}
	return dst
}

// termPostingsInto groups a token stream into per-term ascending position lists
// for a single document, reusing the provided map (cleared first) to avoid a
// per-document map allocation on the hot write path. Returns the (same) map,
// the document length, and the bytes of its distinct terms — what the pending
// buffer would keep a copy of (reserve). Tokens arrive in ascending position
// order, so the lists are already sorted.
func (fx *ftsIndex) termPostingsInto(dst map[string][]uint32, tokens []fts.Token) (map[string][]uint32, uint32, int) {
	if dst == nil {
		dst = make(map[string][]uint32, len(tokens))
	} else {
		// Harvest the previous document's position slices for reuse before
		// clearing the map.
		for _, v := range dst {
			if cap(v) > 0 {
				fx.posFree = append(fx.posFree, v[:0])
			}
		}
		clear(dst)
	}
	termBytes := 0
	for _, t := range tokens {
		cur, ok := dst[t.Term]
		if !ok {
			termBytes += len(t.Term)
			if n := len(fx.posFree); n > 0 {
				cur = fx.posFree[n-1]
				fx.posFree = fx.posFree[:n-1]
			}
		}
		dst[t.Term] = append(cur, t.Pos)
	}
	return dst, uint32(len(tokens)), termBytes
}

// ---- IntDocID allocation & docmap -----------------------------------------

func (fx *ftsIndex) readMetaUint(tx *btree.WriteTx, key []byte) (uint64, error) {
	return ftsGetUint(&tx.ReadTx, fx.nsMeta, key)
}

func (fx *ftsIndex) putMetaUint(tx *btree.WriteTx, key []byte, n uint64) error {
	fx.valBuf = binary.AppendUvarint(fx.valBuf[:0], n)
	return tx.Put(fx.nsMeta, key, fx.valBuf)
}

// addMetaDelta applies a signed delta to a meta counter (clamped at 0).
func (fx *ftsIndex) addMetaDelta(tx *btree.WriteTx, key []byte, delta int64) error {
	cur, err := fx.readMetaUint(tx, key)
	if err != nil {
		return err
	}
	next := max(int64(cur)+delta, 0)
	return fx.putMetaUint(tx, key, uint64(next))
}

// allocDocID returns the next monotonic IntDocID (never reused).
func (fx *ftsIndex) allocDocID(tx *btree.WriteTx) (uint64, error) {
	seq, err := fx.readMetaUint(tx, ftsMetaSeq)
	if err != nil {
		return 0, err
	}
	seq++
	if err = fx.putMetaUint(tx, ftsMetaSeq, seq); err != nil {
		return 0, err
	}
	return seq, nil
}

func ftsMapForwardKey(dst, stringID []byte) []byte {
	dst = append(dst[:0], ftsMapForward)
	return append(dst, stringID...)
}

func ftsMapReverseKey(dst []byte, docID uint64) []byte {
	dst = append(dst[:0], ftsMapReverse)
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], docID)
	return append(dst, b[:]...)
}

// lookupDocID returns the IntDocID for a string id, or ok=false if absent.
func (fx *ftsIndex) lookupDocID(tx *btree.WriteTx, stringID []byte) (uint64, bool, error) {
	fx.keyBuf = ftsMapForwardKey(fx.keyBuf, stringID)
	return ftsGetUintOk(&tx.ReadTx, fx.nsMap, fx.keyBuf)
}

// ---- postings key ---------------------------------------------------------

// postingsKey builds the key Tuple(term, chunkID) as
// uvarint(len(term)) | term | chunkID(8 BE). The length prefix keeps all chunks
// of one term contiguous and ordered by chunkID (we only ever scan within a
// single term, so cross-term ordering is irrelevant).
func postingsKey(dst []byte, term string, chunkID uint64) []byte {
	dst = binary.AppendUvarint(dst[:0], uint64(len(term)))
	dst = append(dst, term...)
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], chunkID)
	return append(dst, b[:]...)
}

// ---- maintenance ----------------------------------------------------------

// insertDoc indexes a document: allocates a stable IntDocID, writes the docmap,
// docinfo and counters directly, and BUFFERS the postings + vocab deltas in the
// per-tx write-back buffer (flushed once per touched chunk/term at commit).
func (fx *ftsIndex) insertDoc(tx *btree.WriteTx, it item) error {
	fx.tokBuf = fx.analyzeInto(fx.tokBuf, it)
	var docLen uint32
	var termBytes int
	fx.termBufA, docLen, termBytes = fx.termPostingsInto(fx.termBufA, fx.tokBuf)
	terms := fx.termBufA
	if docLen == 0 {
		// Nothing to index (no text / empty fields). The doc is simply absent
		// from this fts index.
		return nil
	}

	if err := fx.reserve(tx, docLen, len(terms), termBytes); err != nil {
		return err
	}
	stringID := fx.c.appendId(nil, it.Value())
	docID, err := fx.allocDocID(tx)
	if err != nil {
		return err
	}

	// docmap forward + reverse, docinfo — direct point Puts (no decode, cheap).
	fx.keyBuf = ftsMapForwardKey(fx.keyBuf, stringID)
	fx.valBuf = binary.AppendUvarint(fx.valBuf[:0], docID)
	if err = tx.Put(fx.nsMap, fx.keyBuf, fx.valBuf); err != nil {
		return err
	}
	fx.keyBuf = ftsMapReverseKey(fx.keyBuf, docID)
	if err = tx.Put(fx.nsMap, fx.keyBuf, stringID); err != nil {
		return err
	}
	if err = fx.putDocLen(tx, docID, docLen); err != nil {
		return err
	}

	// postings + vocab — buffered, flushed at commit. fieldBreakdown reuses
	// fieldTFBuf, so consume it immediately inside addPostingPending (it copies
	// the dense TF into the per-tx arena).
	for term, positions := range terms {
		_, denseTF := fx.fieldBreakdown(positions)
		owned := fx.addPostingPending(term, docID, positions, denseTF)
		fx.vocabDeltaPending(owned, +1)
	}

	// global counters — direct (same meta page, coalesced in the page cache).
	if err = fx.addMetaDelta(tx, ftsMetaCount, +1); err != nil {
		return err
	}
	if err = fx.addMetaDelta(tx, ftsMetaTokens, int64(docLen)); err != nil {
		return err
	}
	return fx.maybeSpill(tx)
}

// deleteDoc removes a document from the index. No-op if it was never indexed.
func (fx *ftsIndex) deleteDoc(tx *btree.WriteTx, it item) error {
	stringID := fx.c.appendId(nil, it.Value())
	docID, ok, err := fx.lookupDocID(tx, stringID)
	if err != nil || !ok {
		return err
	}
	storedLen, err := fx.storedDocLen(tx, docID)
	if err != nil {
		return err
	}
	fx.tokBuf = fx.analyzeInto(fx.tokBuf, it)
	var termBytes int
	fx.termBufA, _, termBytes = fx.termPostingsInto(fx.termBufA, fx.tokBuf)
	return fx.removeIndexedDoc(tx, stringID, docID, fx.termBufA, storedLen, termBytes)
}

// removeIndexedDoc buffers removal of all of a doc's postings/df and deletes its
// docmap/docinfo + counters. Shared by deleteDoc and the "update to empty" path.
// storedLen is the length docinfo holds, which is what the token total counts;
// termBytes is the bytes of the terms (termPostingsInto).
func (fx *ftsIndex) removeIndexedDoc(tx *btree.WriteTx, stringID []byte, docID uint64, terms map[string][]uint32, storedLen uint32, termBytes int) error {
	if err := fx.reserve(tx, 0, len(terms), termBytes); err != nil {
		return err
	}
	for term := range terms {
		fx.vocabDeltaPending(fx.removePostingPending(term, docID), -1)
	}
	fx.keyBuf = appendDocIDKey(fx.keyBuf, docID)
	if err := deleteIfExists(tx, fx.nsDocinfo, fx.keyBuf); err != nil {
		return err
	}
	fx.keyBuf = ftsMapForwardKey(fx.keyBuf, stringID)
	if err := deleteIfExists(tx, fx.nsMap, fx.keyBuf); err != nil {
		return err
	}
	fx.keyBuf = ftsMapReverseKey(fx.keyBuf, docID)
	if err := deleteIfExists(tx, fx.nsMap, fx.keyBuf); err != nil {
		return err
	}
	if err := fx.addMetaDelta(tx, ftsMetaCount, -1); err != nil {
		return err
	}
	if err := fx.addMetaDelta(tx, ftsMetaTokens, -int64(storedLen)); err != nil {
		return err
	}
	return fx.maybeSpill(tx)
}

// updateDoc re-indexes a changed document by DIFFING its old and new token
// streams, keeping the IntDocID STABLE and touching only the terms that came,
// went, moved or changed field (all of them in two cases, see rewriteAll).
// Replacing a word in a long note, or adding one at the end of the last field
// with text, touches a couple of chunks, not all of them — and never accretes
// tombstones (the IntDocID is reused).
func (fx *ftsIndex) updateDoc(tx *btree.WriteTx, oldIt, newIt item) error {
	stringID := fx.c.appendId(nil, newIt.Value())
	docID, ok, err := fx.lookupDocID(tx, stringID)
	if err != nil {
		return err
	}
	if !ok {
		// The previous version had no indexable text → this is a fresh insert.
		return fx.insertDoc(tx, newIt)
	}

	fx.tokBuf = fx.analyzeInto(fx.tokBuf, oldIt)
	fx.fieldStartsOld = append(fx.fieldStartsOld[:0], fx.fieldStarts...)
	// The diff below keeps the postings it takes for unchanged, so it must know
	// what the index holds. A document is rewritten whole when it may not:
	//   - its stored positions may follow an earlier build's layout (a token-less
	//     leading array element once shifted them);
	//   - its stored length is not the old document's (below): the index was
	//     written by an analyzer that split the text otherwise, or lost a write.
	rewriteAll := fx.leadingTokenless
	fx.tokBufB = fx.analyzeInto(fx.tokBufB, newIt)
	startsMoved := !slices.Equal(fx.fieldStartsOld, fx.fieldStarts)
	if !rewriteAll && !startsMoved && len(fx.tokBufB) > 0 && slices.Equal(fx.tokBuf, fx.tokBufB) {
		// The indexed text is the same. A wrong stored length stays as it is,
		// for the next update of the text to find.
		return nil
	}

	var oldLen, newLen uint32
	var oldBytes, newBytes int
	fx.termBufA, oldLen, oldBytes = fx.termPostingsInto(fx.termBufA, fx.tokBuf)
	fx.termBufB, newLen, newBytes = fx.termPostingsInto(fx.termBufB, fx.tokBufB)
	oldTerms, newTerms := fx.termBufA, fx.termBufB
	storedLen, err := fx.storedDocLen(tx, docID)
	if err != nil {
		return err
	}
	rewriteAll = rewriteAll || storedLen != oldLen

	if newLen == 0 {
		// Doc lost all indexable text → drop it from the index entirely.
		return fx.removeIndexedDoc(tx, stringID, docID, oldTerms, storedLen, oldBytes)
	}
	if err = fx.reserve(tx, newLen, len(oldTerms)+len(newTerms), oldBytes+newBytes); err != nil {
		return err
	}

	// fx.fieldStarts now reflects newIt (analyzed last), so fieldBreakdown below
	// attributes new positions to the new document's fields.
	// Terms gone or whose positions or fields changed.
	for term, oldPos := range oldTerms {
		newPos, inNew := newTerms[term]
		switch {
		case !inNew:
			fx.vocabDeltaPending(fx.removePostingPending(term, docID), -1)
		case rewriteAll || !slices.Equal(oldPos, newPos) || startsMoved && !fx.sameFields(newPos):
			// term still present, but its posting differs: it moved, or the same
			// positions belong to another field now (e.g. an earlier field emptied,
			// so a later one inherits its base). Re-add (df unchanged).
			fx.removePostingPending(term, docID)
			_, denseTF := fx.fieldBreakdown(newPos)
			fx.addPostingPending(term, docID, newPos, denseTF)
		}
		// identical positions in identical fields → nothing to do. A new length
		// alone changes no posting: it is in docinfo, below.
	}
	// Newly added terms.
	for term, newPos := range newTerms {
		if _, inOld := oldTerms[term]; !inOld {
			_, denseTF := fx.fieldBreakdown(newPos)
			owned := fx.addPostingPending(term, docID, newPos, denseTF)
			fx.vocabDeltaPending(owned, +1)
		}
	}

	if newLen != storedLen {
		if err = fx.putDocLen(tx, docID, newLen); err != nil {
			return err
		}
		if err = fx.addMetaDelta(tx, ftsMetaTokens, int64(newLen)-int64(storedLen)); err != nil {
			return err
		}
	}
	return fx.maybeSpill(tx)
}

// storedDocLen is the length docinfo holds for the document, 0 when it has none.
func (fx *ftsIndex) storedDocLen(tx *btree.WriteTx, docID uint64) (docLen uint32, err error) {
	docLen, fx.valBuf, err = ftsDocLenBuf(&tx.ReadTx, fx.nsDocinfo, docID, fx.valBuf)
	return docLen, err
}

func (fx *ftsIndex) putDocLen(tx *btree.WriteTx, docID uint64, docLen uint32) error {
	fx.keyBuf = appendDocIDKey(fx.keyBuf, docID)
	fx.valBuf = binary.AppendUvarint(fx.valBuf[:0], uint64(docLen))
	return tx.Put(fx.nsDocinfo, fx.keyBuf, fx.valBuf)
}

func appendDocIDKey(dst []byte, docID uint64) []byte {
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], docID)
	return append(dst[:0], b[:]...)
}

// bumpVocab adjusts a term's document frequency by delta, deleting the key when
// it reaches zero.
func (fx *ftsIndex) bumpVocab(tx *btree.WriteTx, term string, delta int64) error {
	key := []byte(term)
	var cur uint64
	v, err := tx.Get(fx.nsVocab, key)
	if err != nil {
		if !errors.Is(err, btree.ErrKeyNotFound) {
			return err
		}
	} else {
		cur, _ = binary.Uvarint(v)
	}
	next := int64(cur) + delta
	if next <= 0 {
		return deleteIfExists(tx, fx.nsVocab, key)
	}
	fx.valBuf = binary.AppendUvarint(fx.valBuf[:0], uint64(next))
	return tx.Put(fx.nsVocab, key, fx.valBuf)
}

func deleteIfExists(tx *btree.WriteTx, ns *btree.Namespace, key []byte) error {
	if err := tx.Delete(ns, key); err != nil && !errors.Is(err, btree.ErrKeyNotFound) {
		return err
	}
	return nil
}

// ftsIndexNames returns the five namespace names for an fts index (creation /
// drop helper).
func ftsIndexNames(collName, indexName string) []string {
	parts := []string{ftsPartMap, ftsPartMeta, ftsPartVocab, ftsPartDocinfo, ftsPartPost}
	names := make([]string, len(parts))
	for i, p := range parts {
		names[i] = ftsNsName(collName, indexName, p)
	}
	return names
}

// isFulltext reports whether an IndexInfo declares a full-text index.
func isFulltext(info IndexInfo) bool { return info.Kind == IndexKindFulltext }
