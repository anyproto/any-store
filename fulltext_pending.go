package anystore

import (
	"errors"
	"slices"

	"github.com/anyproto/any-store/v2/internal/btree"
	"github.com/anyproto/any-store/v2/internal/fts"
)

// fulltext_pending.go implements the per-transaction write-back buffer for the
// full-text index. Instead of read-modify-writing a postings chunk (and the
// vocab df) for every term of every document, the maintenance path accumulates
// postings adds/removes and df deltas in memory for the whole write tx, then
// flushes each TOUCHED chunk/term to the B-tree exactly once at commit, in
// sorted key order (for B-tree locality). A batch of N docs that all contain
// "the" thus rewrites the "the" chunk once, not N times.
//
// The buffer is WRITER-OWNED: it is mutated only by the single writer (the
// btree write lock is held for the whole tx), reset at tx start, and flushed at
// commit — mirroring the range-index sketch lifecycle. See docs/fts/DESIGN.md.

// posSpan references a run inside one of ftsPending's arenas (offset/length
// instead of a slice, so arena growth never invalidates buffered entries).
type posSpan struct {
	off uint32
	n   uint32
}

// pendingAdd is a buffered posting insertion: the global positions span, the
// FieldMask, and the per-occupied-field TF span (both in their arenas).
type pendingAdd struct {
	pos  posSpan // positions in posArena
	mask uint64  // FieldMask
	tf   posSpan // per-set-bit TFs in tfArena
}

// pendingChunk holds the in-memory mutations for one (term, chunkID) posting
// chunk within a write tx.
type pendingChunk struct {
	term    string
	chunkID uint64
	adds    map[uint64]pendingAdd // IntDocID -> buffered posting
	dels    map[uint64]struct{}   // IntDocIDs to remove
}

// ftsPending is the per-tx accumulator for one full-text index.
type ftsPending struct {
	chunks   map[string]*pendingChunk // key = string(postingsKey(term, chunkID))
	vocab    map[string]int64         // term -> df delta
	count    int                      // buffered posting ops (adds+dels), for the spill cap
	posArena []uint32                 // all buffered positions, addressed by posSpan
	tfArena  []uint32                 // all buffered per-field TFs, addressed by posSpan
	free     []*pendingChunk          // recycled pendingChunks (maps cleared, capacity kept)
}

// ftsSpillPostings bounds the buffer's RAM: once this many posting ops are
// buffered, the accumulator is flushed to the B-tree mid-tx (safe — same tx,
// just written earlier) so a single huge batch can't grow the buffer without
// bound. ~200k postings ≈ a few MB of buffered positions.
const ftsSpillPostings = 200_000

// ftsPendingShrink: if the chunks map grew past this after a big batch, drop it
// on reset so a one-off bulk load doesn't pin large map capacity for the life of
// the writer.
const ftsPendingShrink = 4096

func (p *ftsPending) empty() bool {
	return len(p.chunks) == 0 && len(p.vocab) == 0
}

func (p *ftsPending) reset() {
	if len(p.chunks) > ftsPendingShrink {
		p.chunks = nil // release capacity back to GC after a bulk load
		p.free = nil
	} else if p.chunks != nil {
		// Recycle the pendingChunks: clear their maps but keep capacity, so
		// steady-state write transactions allocate no per-chunk state at all.
		for _, pc := range p.chunks {
			clear(pc.adds)
			clear(pc.dels)
			p.free = append(p.free, pc)
		}
		clear(p.chunks)
	}
	if len(p.vocab) > ftsPendingShrink {
		p.vocab = nil
	} else if p.vocab != nil {
		clear(p.vocab)
	}
	if cap(p.posArena) > ftsSpillPostings*4 {
		p.posArena = nil // don't pin a giant arena after a bulk load
	} else {
		p.posArena = p.posArena[:0]
	}
	if cap(p.tfArena) > ftsSpillPostings*4 {
		p.tfArena = nil
	} else {
		p.tfArena = p.tfArena[:0]
	}
	p.count = 0
}

// getChunk pops a recycled pendingChunk or makes a fresh one.
func (p *ftsPending) getChunk() *pendingChunk {
	if n := len(p.free); n > 0 {
		pc := p.free[n-1]
		p.free = p.free[:n-1]
		return pc
	}
	return &pendingChunk{}
}

// positions resolves a buffered positions span to its arena slice.
func (p *ftsPending) positions(s posSpan) []uint32 {
	return p.posArena[s.off : s.off+s.n : s.off+s.n]
}

// fieldTFs resolves a buffered per-field-TF span to its arena slice.
func (p *ftsPending) fieldTFs(s posSpan) []uint32 {
	return p.tfArena[s.off : s.off+s.n : s.off+s.n]
}

// maybeSpill flushes the buffer mid-transaction if it has grown past the RAM cap.
func (fx *ftsIndex) maybeSpill(tx *btree.WriteTx) error {
	if fx.pending.count >= ftsSpillPostings {
		return fx.flushPending(tx)
	}
	return nil
}

// addPosting buffers an insertion of (docID, positions, per-field TF) into the
// term's chunk. positions (global) are copied into posArena; the FieldMask and
// per-occupied-field TFs (derived from denseTF, length nFields) into tfArena. One
// shared buffer each, no per-term clone.
func (fx *ftsIndex) addPostingPending(term string, docID uint64, positions, denseTF []uint32) {
	pc := fx.pendingChunkFor(term, docID)
	if pc.adds == nil {
		pc.adds = make(map[uint64]pendingAdd, 4)
	}
	posOff := uint32(len(fx.pending.posArena))
	fx.pending.posArena = append(fx.pending.posArena, positions...)

	tfOff := uint32(len(fx.pending.tfArena))
	var mask uint64
	var k uint32
	for f, c := range denseTF {
		if c > 0 {
			mask |= uint64(1) << uint(f)
			fx.pending.tfArena = append(fx.pending.tfArena, c)
			k++
		}
	}
	pc.adds[docID] = pendingAdd{
		pos:  posSpan{off: posOff, n: uint32(len(positions))},
		mask: mask,
		tf:   posSpan{off: tfOff, n: k},
	}
	delete(pc.dels, docID) // an add supersedes a same-tx delete
	fx.pending.count++
}

// removePosting buffers a removal of docID from the term's chunk.
func (fx *ftsIndex) removePostingPending(term string, docID uint64) {
	pc := fx.pendingChunkFor(term, docID)
	if _, ok := pc.adds[docID]; ok {
		delete(pc.adds, docID) // cancel a same-tx add
	}
	if pc.dels == nil {
		pc.dels = make(map[uint64]struct{}, 4)
	}
	pc.dels[docID] = struct{}{}
	fx.pending.count++
}

func (fx *ftsIndex) pendingChunkFor(term string, docID uint64) *pendingChunk {
	fx.c.markFtsDirty()
	if fx.pending.chunks == nil {
		fx.pending.chunks = make(map[string]*pendingChunk, 16)
	}
	chunkID := fts.ChunkID(docID)
	fx.keyBuf = postingsKey(fx.keyBuf, term, chunkID)
	// Alloc-free lookup (the compiler elides the string conversion); the key
	// string is materialized only when a new chunk entry is inserted.
	pc := fx.pending.chunks[string(fx.keyBuf)]
	if pc == nil {
		pc = fx.pending.getChunk()
		pc.term, pc.chunkID = term, chunkID
		fx.pending.chunks[string(fx.keyBuf)] = pc
	}
	return pc
}

func (fx *ftsIndex) vocabDeltaPending(term string, delta int64) {
	fx.c.markFtsDirty()
	if fx.pending.vocab == nil {
		fx.pending.vocab = make(map[string]int64, 16)
	}
	fx.pending.vocab[term] += delta
}

// testHookFtsFlush, when set, runs as an index's non-empty buffer is about
// to be written into the B-tree; testHookFtsFlushVocab before every vocab
// entry the write changes, and an error it returns fails the write there;
// testHookFtsFlushUndo in place of a successful undo of a failed write
// (db.flushFtsPendingAtomic), and an error it returns is the undo's. Tests
// only.
var (
	testHookFtsFlush      func(fx *ftsIndex)
	testHookFtsFlushVocab func(term string) error
	testHookFtsFlushUndo  func() error
)

// flushPending writes the buffer into the B-tree and clears it: the spill
// of one index (maybeSpill), inside the scope of the operation that filled
// the buffer, which is what undoes a write that fails part way.
func (fx *ftsIndex) flushPending(tx *btree.WriteTx) error {
	if err := fx.c.db.ftsFlushErr; err != nil {
		return err
	}
	if err := fx.writePending(tx); err != nil {
		return err
	}
	fx.pending.reset()
	return nil
}

// writePending writes the accumulated postings and vocab deltas to the B-tree
// in sorted key order. The buffer is left as it is: the vocab deltas are
// additive, so a buffer written twice counts them twice, and the caller
// clears it only once every write of the flush has succeeded
// (flushPending, db.flushAllFtsPending) — a flush that fails is undone as a
// whole by the B-tree savepoint or transaction it ran in, and the buffer
// still holds all of it.
func (fx *ftsIndex) writePending(tx *btree.WriteTx) error {
	if fx.pending.empty() {
		return nil
	}
	if testHookFtsFlush != nil {
		testHookFtsFlush(fx)
	}

	// Postings chunks, flushed in sorted key order for B-tree locality.
	keys := make([]string, 0, len(fx.pending.chunks))
	for k := range fx.pending.chunks {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys {
		if err := fx.flushChunk(tx, fx.pending.chunks[k]); err != nil {
			return ftsMapFormatErr(err)
		}
	}

	// Vocab df deltas, also sorted.
	terms := make([]string, 0, len(fx.pending.vocab))
	for t := range fx.pending.vocab {
		terms = append(terms, t)
	}
	slices.Sort(terms)
	for _, t := range terms {
		if err := fx.flushVocab(tx, t, fx.pending.vocab[t]); err != nil {
			return err
		}
	}
	return nil
}

// flushChunk applies a pendingChunk's adds/removes to its B-tree chunk: it reads
// and decodes the existing chunk, merges in the buffered changes keeping DocIDs
// ascending, and writes the re-encoded chunk back (or deletes it if empty).
func (fx *ftsIndex) flushChunk(tx *btree.WriteTx, pc *pendingChunk) error {
	if len(pc.adds) == 0 && len(pc.dels) == 0 {
		return nil
	}
	fx.keyBuf = postingsKey(fx.keyBuf, pc.term, pc.chunkID)

	fx.chunkPL = fx.chunkPL[:0]
	fx.posDecode = fx.posDecode[:0]
	fx.tfDecode = fx.tfDecode[:0]
	existing, err := tx.AppendValue(fx.nsPost, fx.keyBuf, fx.chunkValBuf[:0])
	if err != nil {
		if !errors.Is(err, btree.ErrKeyNotFound) {
			return err
		}
	} else {
		fx.chunkValBuf = existing
		if fx.chunkPL, fx.posDecode, fx.tfDecode, err = fts.DecodeChunkInto(fx.chunkPL, fx.posDecode, fx.tfDecode, existing); err != nil {
			return err
		}
	}

	// Sorted list of added DocIDs (adds override existing postings).
	addIDs := fx.addIDsBuf[:0]
	for id := range pc.adds {
		addIDs = append(addIDs, id)
	}
	slices.Sort(addIDs)
	fx.addIDsBuf = addIDs

	// added builds the v2 Posting for a buffered add (positions + FieldMask + TFs).
	added := func(id uint64) fts.Posting {
		a := pc.adds[id]
		return fts.Posting{
			DocID:     id,
			Fields:    a.mask,
			FieldTF:   fx.pending.fieldTFs(a.tf),
			Positions: fx.pending.positions(a.pos),
		}
	}

	// Two-way merge of the existing postings (ascending) and the added postings
	// (ascending), dropping any DocID that is deleted or re-added.
	merged := fx.mergeBuf[:0]
	ai := 0
	for _, p := range fx.chunkPL {
		for ai < len(addIDs) && addIDs[ai] < p.DocID {
			merged = append(merged, added(addIDs[ai]))
			ai++
		}
		if ai < len(addIDs) && addIDs[ai] == p.DocID {
			// re-added: take the new posting, skip the old
			merged = append(merged, added(addIDs[ai]))
			ai++
			continue
		}
		if _, deleted := pc.dels[p.DocID]; deleted {
			continue
		}
		merged = append(merged, p)
	}
	for ; ai < len(addIDs); ai++ {
		merged = append(merged, added(addIDs[ai]))
	}
	fx.mergeBuf = merged

	if len(merged) == 0 {
		return deleteIfExists(tx, fx.nsPost, fx.keyBuf)
	}
	fx.valBuf = fts.AppendChunk(fx.valBuf[:0], merged)
	return tx.Put(fx.nsPost, fx.keyBuf, fx.valBuf)
}

// flushVocab applies a buffered df delta to a term's vocab entry, deleting the
// key when df reaches zero.
func (fx *ftsIndex) flushVocab(tx *btree.WriteTx, term string, delta int64) error {
	if delta == 0 {
		return nil
	}
	if testHookFtsFlushVocab != nil {
		if err := testHookFtsFlushVocab(term); err != nil {
			return err
		}
	}
	return fx.bumpVocab(tx, term, delta)
}
