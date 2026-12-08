package anystore

import (
	"errors"
	"math"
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
//
// Savepoints. Every write on an open transaction runs in a savepoint of its
// own (db.enterWriteTx), and what it wrote straight into the B-tree — the
// docmap, the docinfo, the counters, the IntDocID sequence — goes with the
// savepoint's rollback. The postings it buffered have to go with them, and
// the ones buffered before it have to stay: otherwise a later document that
// reuses the IntDocID inherits postings of a document that was never
// stored. The buffer is therefore journaled, as the pager journals pages
// for a statement: a savepoint takes a mark (ftsMark), every op buffered
// under a mark logs the state it replaces (postUndo, vocabUndo), a rollback
// plays the log back to the mark, a release drops the mark. A flush inside
// a savepoint that opened over a non-empty buffer writes that buffer into
// the savepoint's scope, where its rollback un-writes it: such a flush
// parks the buffer it wrote (ftsParked) instead of dropping it, and the
// rollback puts it back. See savepointOpened, savepointReleased,
// savepointRolledBack and flushed.
//
// FTS5 flushes its pending hash at xSavepoint and discards it at
// xRollbackTo (fts5_main.c fts5SavepointMethod, fts5RollbackToMethod); the
// savepoints handed out by db.WriteTx do the same here. It can afford to,
// because SQLite opens no savepoint for a single-row INSERT: the statement
// journal that calls xSavepoint is opened for a multi-row statement that
// may abort (vdbe.c OP_Transaction, p->usesStmtJournal; vdbeaux.c
// usesStmtJournal = isMultiWrite && mayAbort). Here every write has one,
// and a flush per write — re-decoding and rewriting every chunk the
// document touches — was most of the cost of a transaction that writes
// many documents. The journal gives the same outcome as FTS5's: single
// writes accumulate in one buffer, flushed once at commit or at the cap.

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
	chunks map[string]*pendingChunk // key = string(postingsKey(term, chunkID))
	vocab  map[string]int64         // term -> df delta
	count  int                      // buffered posting ops (adds+dels), for the spill cap
	bytes  int                      // estimated heap the generation holds, for the spill cap (ftsSpillBytes)
	// hiChunks and hiVocab are the most entries chunks and vocab have held
	// in this generation: a Go map keeps the buckets of its largest size,
	// so these, not the lengths an undo may have cut back, are what reset
	// goes by when it decides to drop the maps.
	hiChunks, hiVocab int
	posArena          []uint32        // all buffered positions, addressed by posSpan
	tfArena           []uint32        // all buffered per-field TFs, addressed by posSpan
	free              []*pendingChunk // recycled pendingChunks (maps cleared, capacity kept)

	// gen numbers the buffer's generations: it moves on with every flush,
	// and back to a savepoint's with the rollback that undoes the flush.
	gen uint64
	// marks are the open savepoints the buffer was listed for as they
	// opened, outermost first (savepointOpened).
	marks []ftsMark
	// postLog and vocabLog are the undo journal of this generation: the
	// pre-images of the ops buffered while journaled() held.
	postLog  []postUndo
	vocabLog []vocabUndo
	// parked are the flushed generations an open savepoint's rollback
	// would un-write from the B-tree (flushed), oldest first.
	parked []ftsParked
	keyBuf []byte // undo scratch
}

// ftsMark is the buffer as a savepoint opened: the savepoint
// (savepointTx.mark, which grows with every savepoint a transaction opens,
// so the savepoints nested in one have larger marks), the generation, and
// how far that generation had been filled — pos is its op count, 0 for an
// empty buffer; the rest is where its journal and arenas ended.
type ftsMark struct {
	sp       uint64
	gen      uint64
	pos      int
	bytes    int
	postLog  int
	vocabLog int
	posArena int
	tfArena  int
}

// The state a posting op found for its (chunk, document): no buffered op, a
// buffered removal, or a buffered posting. adds and dels of a chunk never
// hold the same document, so these are all the states there are.
const (
	prevNone uint8 = iota
	prevDel
	prevAdd
)

// postUndo is the pre-image of one buffered posting op. created: the op
// put pc into chunks, and its undo takes it out again — empty() goes by
// the maps' lengths.
type postUndo struct {
	pc      *pendingChunk
	docID   uint64
	prev    pendingAdd // for prevAdd
	state   uint8
	created bool
}

// vocabUndo is the pre-image of one buffered df delta; had is false for a
// term the op put into vocab.
type vocabUndo struct {
	term string
	prev int64
	had  bool
}

// ftsParked is a flushed generation, kept whole with its journal.
type ftsParked struct {
	gen      uint64
	chunks   map[string]*pendingChunk
	vocab    map[string]int64
	count    int
	bytes    int
	hiChunks int
	hiVocab  int
	posArena []uint32
	tfArena  []uint32
	postLog  []postUndo
	vocabLog []vocabUndo
}

// ftsSpillPostings and ftsSpillBytes bound the buffer's RAM: once a
// generation holds this many posting ops, or is estimated to hold this many
// bytes, it is flushed to the B-tree mid-tx (safe — same tx, just written
// earlier), so neither a huge batch nor a long transaction can grow the
// buffer without bound. The buffer lives across the writes of a
// transaction, so these are what bounds a transaction's full-text memory,
// as nHashSize (1 MiB by default) bounds FTS5's, by bytes, checked as a
// document write begins (fts5_index.c sqlite3Fts5IndexBeginWrite).
//
// The op cap alone is no bound: an op is one (term, document) posting, and
// its positions are as many as the term occurs in the document, so a few
// ops can hold any number of positions. The byte cap covers that; it is an
// estimate (ftsPending.bytes: the arenas, the journal, and a fixed cost per
// op, chunk and vocab entry — ftsOpBytes, ftsChunkBytes, ftsVocabBytes),
// fitted to the heap two shapes measured at 200k ops: 29 MiB for 4 KiB
// documents, 54 MiB for documents of a few words (the per-chunk maps, not
// the positions, are most of it). The byte cap sits just above the larger,
// so both shapes spill at the op cap as before, and what the byte cap adds
// is the bound for documents that repeat their terms.
//
// One generation can be parked on top of the live one while a write is in
// progress (flushed), and never a second (db.flushFtsBeforeStmt), so the
// peak is about twice the cap: 128 MiB by the estimate, plus the document
// being written — the caps are checked after each document.
//
// The caps are far above FTS5's because a flush costs more here: FTS5
// appends a segment, this rewrites every touched chunk in place, so the
// fewer flushes the better — a transaction of 2,500 documents of 4 KiB
// measured 540 µs per document at 200k ops, 600 at 60k ops, 770 at 20k and
// 1,000 at 7k (about 1 MiB).
const (
	ftsSpillPostings = 200_000
	ftsSpillBytes    = 64 << 20
)

// What the estimate charges beyond the arenas and the journal; see
// ftsSpillPostings.
const (
	ftsOpBytes    = 40  // an entry of a chunk's adds or dels
	ftsChunkBytes = 400 // a pendingChunk, its two maps, its key and entry in chunks
	ftsVocabBytes = 80  // an entry of vocab
	ftsPostUndo   = 48  // a postUndo
	ftsVocabUndo  = 32  // a vocabUndo
)

// ftsSpillCap and ftsSpillBytesCap are the caps maybeSpill goes by:
// ftsSpillPostings and ftsSpillBytes, lowered by tests. ftsArenaMax is the
// most entries an arena may hold: a posSpan addresses it with 32 bits
// (reserve); lowered by tests.
var (
	ftsSpillCap      = ftsSpillPostings
	ftsSpillBytesCap = ftsSpillBytes
	ftsArenaMax      = uint64(math.MaxUint32)
)

// ftsPendingShrink: if the chunks map grew past this after a big batch, drop it
// on reset so a one-off bulk load doesn't pin large map capacity for the life of
// the writer. Also the most recycled chunks kept (ftsPending.free).
const ftsPendingShrink = 4096

func (p *ftsPending) empty() bool {
	return len(p.chunks) == 0 && len(p.vocab) == 0
}

func (p *ftsPending) reset() {
	if p.hiChunks > ftsPendingShrink {
		p.chunks = nil // release capacity back to GC after a bulk load
		p.free = nil
	} else if p.chunks != nil {
		// Recycle the pendingChunks: clear their maps but keep capacity, so
		// steady-state write transactions allocate no per-chunk state at all.
		for _, pc := range p.chunks {
			p.recycle(pc)
		}
		clear(p.chunks)
	}
	if p.hiVocab > ftsPendingShrink {
		p.vocab = nil
	} else if p.vocab != nil {
		clear(p.vocab)
	}
	p.hiChunks, p.hiVocab = 0, 0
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
	p.dropJournal()
	p.bytes = 0
}

// recycle keeps a chunk that left chunks for reuse (getChunk), emptied and
// without its term, unless enough are kept: what is recycled is bounded
// whichever way the chunks leave — a reset, or the undo of the ops that
// created them, which a write of any number of chunks can come to.
func (p *ftsPending) recycle(pc *pendingChunk) {
	if len(p.free) >= ftsPendingShrink {
		return
	}
	clear(pc.adds)
	clear(pc.dels)
	pc.term = ""
	p.free = append(p.free, pc)
}

// dropJournal empties the journal of the live generation, and takes it off
// the estimate.
func (p *ftsPending) dropJournal() {
	p.bytes -= ftsPostUndo*len(p.postLog) + ftsVocabUndo*len(p.vocabLog)
	if cap(p.postLog) > ftsPendingShrink {
		p.postLog = nil
	} else {
		clear(p.postLog) // the chunks are recycled
		p.postLog = p.postLog[:0]
	}
	if cap(p.vocabLog) > ftsPendingShrink {
		p.vocabLog = nil
	} else {
		clear(p.vocabLog)
		p.vocabLog = p.vocabLog[:0]
	}
}

// resetAll is reset for the end of a transaction: the savepoints are gone
// with it, and so are their marks and the generations parked for them.
func (p *ftsPending) resetAll() {
	p.reset()
	if cap(p.marks) > ftsPendingShrink {
		p.marks = nil // a transaction of many nested savepoints
	} else {
		p.marks = p.marks[:0]
	}
	if cap(p.keyBuf) > ftsPendingShrink {
		p.keyBuf = nil // the undo of a long term
	}
	clear(p.parked)
	p.parked = p.parked[:0]
	p.gen = 0
}

// journaled reports that the ops buffered now are logged: a savepoint is
// open that found this generation non-empty. Marks of one generation are
// the last ones, and their pos only grows, so the last mark decides. Under
// a mark that found the buffer empty nothing is logged — its rollback
// resets the buffer whole — and neither is anything for a mark of an
// earlier generation: this one was begun inside that savepoint.
func (p *ftsPending) journaled() bool {
	n := len(p.marks)
	return n > 0 && p.marks[n-1].gen == p.gen && p.marks[n-1].pos > 0
}

// wouldPinSecond reports that a savepoint opening now would pin a second
// generation: the buffer is non-empty, so the savepoint's mark would hold
// the live generation, and an older one is parked already. See
// db.flushFtsBeforeStmt.
func (p *ftsPending) wouldPinSecond() bool {
	return len(p.parked) > 0 && p.count > 0
}

// idle reports a buffer with no state: nothing buffered, nothing parked,
// no mark.
func (p *ftsPending) idle() bool {
	return p.empty() && len(p.parked) == 0 && len(p.marks) == 0
}

// savepointOpened takes the mark of the savepoint sp.
func (p *ftsPending) savepointOpened(sp uint64) {
	p.cutMarks(sp)
	p.marks = append(p.marks, ftsMark{
		sp:       sp,
		gen:      p.gen,
		pos:      p.count,
		bytes:    p.bytes,
		postLog:  len(p.postLog),
		vocabLog: len(p.vocabLog),
		posArena: len(p.posArena),
		tfArena:  len(p.tfArena),
	})
}

// cutMarks drops the mark of sp and the marks of the savepoints opened
// after it — a savepoint that ends takes the ones nested in it along
// (commonTx.savepointEnded) — and returns sp's, if the buffer has one.
func (p *ftsPending) cutMarks(sp uint64) (m ftsMark, ok bool) {
	i := len(p.marks)
	for i > 0 && p.marks[i-1].sp >= sp {
		i--
	}
	if i < len(p.marks) && p.marks[i].sp == sp {
		m, ok = p.marks[i], true
	}
	p.marks = p.marks[:i]
	return m, ok
}

// savepointReleased drops the mark of sp: what was buffered in its scope
// stays, under the marks of the savepoints enclosing it — the journal is
// theirs now, and dropped when there is none. A parked generation is
// dropped once no savepoint is left whose rollback would un-write it, as a
// sketch image is handed to the enclosing savepoint or dropped
// (savepointTx.releaseImages).
func (p *ftsPending) savepointReleased(sp uint64) {
	p.cutMarks(sp)
	p.dropUnheldParked()
	if !p.journaled() {
		p.dropJournal()
	}
}

// held reports an open savepoint that found generation gen non-empty: a
// rollback of it has to bring back what the generation held then.
func (p *ftsPending) held(gen uint64) bool {
	for i := len(p.marks) - 1; i >= 0 && p.marks[i].gen >= gen; i-- {
		if p.marks[i].gen == gen && p.marks[i].pos > 0 {
			return true
		}
	}
	return false
}

func (p *ftsPending) dropUnheldParked() {
	if len(p.parked) == 0 {
		return
	}
	kept := p.parked[:0]
	for i := range p.parked {
		if p.held(p.parked[i].gen) {
			kept = append(kept, p.parked[i])
		}
	}
	clear(p.parked[len(kept):])
	p.parked = kept
}

// savepointRolledBack puts the buffer back as the savepoint sp found it;
// the B-tree has been rolled back to the same point. With no mark of sp the
// index joined the transaction inside the scope, with an empty buffer.
// Otherwise:
//
//   - no flush since: the journal is played back to the mark (or the
//     buffer reset, when the mark found it empty);
//   - a flush since: everything of the later generations was buffered
//     inside the scope and goes, live and parked; the generation the mark
//     found non-empty was written into the scope, the B-tree rollback has
//     un-written it, and it comes back from parked to be undone to the
//     mark.
//
// false: the generation to bring back is not parked, which flushed rules
// out — postings are lost, and the transaction must not commit.
func (p *ftsPending) savepointRolledBack(sp uint64) bool {
	m, ok := p.cutMarks(sp)
	if !ok {
		p.reset()
		p.dropUnheldParked()
		return true
	}
	if m.gen == p.gen {
		if m.pos == 0 {
			p.reset()
		} else {
			p.undoTo(m)
		}
	} else {
		p.reset()
		restored := false
		kept := p.parked[:0]
		for i := range p.parked {
			g := &p.parked[i]
			switch {
			case g.gen < m.gen:
				kept = append(kept, *g)
			case g.gen == m.gen && m.pos > 0:
				p.chunks, p.vocab, p.count, p.bytes = g.chunks, g.vocab, g.count, g.bytes
				p.hiChunks, p.hiVocab = g.hiChunks, g.hiVocab
				p.posArena, p.tfArena = g.posArena, g.tfArena
				p.postLog, p.vocabLog = g.postLog, g.vocabLog
				restored = true
			}
		}
		clear(p.parked[len(kept):])
		p.parked = kept
		p.gen = m.gen
		if m.pos > 0 {
			if !restored {
				return false
			}
			p.undoTo(m)
		}
	}
	if !p.journaled() {
		p.dropJournal()
	}
	return true
}

// undoTo plays the journal back to the mark m of this generation, newest
// entry first, and cuts the arenas and the op count back to it.
func (p *ftsPending) undoTo(m ftsMark) {
	for i := len(p.postLog) - 1; i >= m.postLog; i-- {
		u := &p.postLog[i]
		pc := u.pc
		switch u.state {
		case prevAdd:
			delete(pc.dels, u.docID)
			pc.adds[u.docID] = u.prev
		case prevDel:
			delete(pc.adds, u.docID)
			pc.dels[u.docID] = struct{}{}
		default:
			delete(pc.adds, u.docID)
			delete(pc.dels, u.docID)
		}
		if u.created {
			p.keyBuf = postingsKey(p.keyBuf, pc.term, pc.chunkID)
			delete(p.chunks, string(p.keyBuf))
			p.recycle(pc)
		}
		u.pc = nil
	}
	p.postLog = p.postLog[:m.postLog]
	for i := len(p.vocabLog) - 1; i >= m.vocabLog; i-- {
		u := &p.vocabLog[i]
		if u.had {
			p.vocab[u.term] = u.prev
		} else {
			delete(p.vocab, u.term)
		}
		u.term = ""
	}
	p.vocabLog = p.vocabLog[:m.vocabLog]
	p.posArena = p.posArena[:m.posArena]
	p.tfArena = p.tfArena[:m.tfArena]
	p.count = m.pos
	p.bytes = m.bytes
}

// flushed ends the generation a flush has written into the B-tree, once
// every write of the flush has succeeded: the buffer is cleared and the
// next generation begins.
//
// Unless a savepoint is open that found this generation non-empty: the
// flush wrote it inside that savepoint's scope, and a rollback of the
// savepoint un-writes from the B-tree what was buffered before it. The
// generation is parked then, with its journal, for savepointRolledBack to
// bring back, until the savepoint is released. Only this generation: the
// ones a write goes on to fill and spill were begun inside the scope and
// go with it, so however often one write spills, one generation is kept.
// A parked generation is under the caps: one that a document would take
// past a cap is spilled before the document (reserve). The live one can
// pass a cap by the document being written, so the peak is two caps and
// one document.
func (p *ftsPending) flushed() {
	if p.journaled() {
		p.parked = append(p.parked, ftsParked{
			gen:      p.gen,
			chunks:   p.chunks,
			vocab:    p.vocab,
			count:    p.count,
			bytes:    p.bytes,
			hiChunks: p.hiChunks,
			hiVocab:  p.hiVocab,
			posArena: p.posArena,
			tfArena:  p.tfArena,
			postLog:  p.postLog,
			vocabLog: p.vocabLog,
		})
		p.chunks, p.vocab, p.count, p.bytes = nil, nil, 0, 0
		p.hiChunks, p.hiVocab = 0, 0
		p.posArena, p.tfArena = nil, nil
		p.postLog, p.vocabLog = nil, nil
	} else {
		p.reset()
	}
	p.gen++
}

// getChunk pops a recycled pendingChunk or makes a fresh one.
func (p *ftsPending) getChunk() *pendingChunk {
	if n := len(p.free); n > 0 {
		pc := p.free[n-1]
		p.free[n-1] = nil // the chunk may go away with a parked generation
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

// maybeSpill flushes the buffer mid-transaction if it has grown past a RAM
// cap, in ops or in bytes: after each document, as FTS5 checks nHashSize
// between documents.
func (fx *ftsIndex) maybeSpill(tx *btree.WriteTx) error {
	if fx.pending.count >= ftsSpillCap || fx.pending.bytes >= ftsSpillBytesCap {
		return fx.flushPending(tx)
	}
	return nil
}

// errFtsDocTooLong refuses a document with more tokens than an arena can
// address.
var errFtsDocTooLong = errors.New("any-store: document has too many tokens for a full-text index")

// reserve makes room for a document of docLen tokens in nTerms postings
// of terms of termBytes bytes in all, before any of them is buffered — or
// for the removal of a document's nTerms postings, which adds nothing to
// the arenas (docLen 0). It flushes the buffer in two cases.
//
// The arenas: a posSpan addresses an arena with 32 bits, and an offset past
// that would wrap. A document adds at most docLen entries to each arena —
// its positions, and no more per-field TFs than that. The buffer is flushed
// if they would not fit, which leaves the live arenas empty, parked or not;
// a document that does not fit an empty arena is refused. The byte cap
// keeps the arenas far below this; the check is what makes the spans safe
// whatever the caps are.
//
// A generation an open savepoint pins (journaled): the caps are checked
// after a document, so a generation can pass one by a whole document, and
// a spill of a pinned generation parks all of it — a document of any size
// then stays parked while the write goes on filling the next generation.
// So when this document could take a pinned generation past a cap, the
// generation is spilled first, with what it held before the document: the
// parked generation stays under the cap, the document starts a generation
// begun inside the write, which spills without parking, and the peak is
// two caps and one document. FTS5 has the check in the same place, as a
// row's write begins (fts5_index.c sqlite3Fts5IndexBeginWrite), for a
// delete as for an insert, and parks nothing — its bound is one cap and
// one document. The document's size is taken at its most, every posting a
// new chunk and vocab entry, each with its copy of the term
// (pendingChunkFor, vocabDeltaPending): a spill a little early, never one
// too late. Counted in 64 bits: the charge of a long document passes a
// 32-bit int.
func (fx *ftsIndex) reserve(tx *btree.WriteTx, docLen uint32, nTerms, termBytes int) error {
	p := &fx.pending
	n := uint64(max(len(p.posArena), len(p.tfArena)))
	if n+uint64(docLen) > ftsArenaMax {
		if uint64(docLen) > ftsArenaMax {
			return errFtsDocTooLong
		}
		return fx.flushPending(tx)
	}
	if p.journaled() {
		most := uint64(nTerms)*(ftsOpBytes+ftsChunkBytes+ftsVocabBytes+ftsPostUndo+ftsVocabUndo) +
			2*uint64(termBytes) + 8*uint64(docLen)
		if p.count+nTerms >= ftsSpillCap || uint64(p.bytes)+most >= uint64(ftsSpillBytesCap) {
			return fx.flushPending(tx)
		}
	}
	return nil
}

// addPosting buffers an insertion of (docID, positions, per-field TF) into the
// term's chunk. positions (global) are copied into posArena; the FieldMask and
// per-occupied-field TFs (derived from denseTF, length nFields) into tfArena. One
// shared buffer each, no per-term clone.
//
// The returned string is the term as the buffer owns it (pendingChunk.term):
// what the caller hands on to vocabDeltaPending.
func (fx *ftsIndex) addPostingPending(term string, docID uint64, positions, denseTF []uint32) (owned string) {
	pc, created := fx.pendingChunkFor(term, docID)
	if fx.pending.journaled() {
		fx.pending.journalPosting(pc, docID, created)
	}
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
	fx.pending.bytes += ftsOpBytes + 4*(len(positions)+int(k))
	return pc.term
}

// removePosting buffers a removal of docID from the term's chunk, and
// returns the term as the buffer owns it (addPostingPending).
func (fx *ftsIndex) removePostingPending(term string, docID uint64) (owned string) {
	pc, created := fx.pendingChunkFor(term, docID)
	if fx.pending.journaled() {
		fx.pending.journalPosting(pc, docID, created)
	}
	if _, ok := pc.adds[docID]; ok {
		delete(pc.adds, docID) // cancel a same-tx add
	}
	if pc.dels == nil {
		pc.dels = make(map[uint64]struct{}, 4)
	}
	pc.dels[docID] = struct{}{}
	fx.pending.count++
	fx.pending.bytes += ftsOpBytes
	return pc.term
}

// journalPosting logs what a posting op on (pc, docID) is about to replace.
func (p *ftsPending) journalPosting(pc *pendingChunk, docID uint64, created bool) {
	u := postUndo{pc: pc, docID: docID, created: created}
	if a, ok := pc.adds[docID]; ok {
		u.prev, u.state = a, prevAdd
	} else if _, ok = pc.dels[docID]; ok {
		u.state = prevDel
	}
	p.postLog = append(p.postLog, u)
	p.bytes += ftsPostUndo
}

// markDirty lists the index among the ones this transaction has buffered
// into (collection.ftsTouched), and its collection in db.ftsDirty. The
// index stays listed until the end of the transaction, or until a rollback
// leaves it with no buffer, no parked generation and no mark
// (db.ftsSavepointRolledBack) — whatever becomes of the schema version it
// was reached through: an index a later DDL drops may still hold a mark or
// a parked generation that the rollback of that DDL needs.
//
// One index has one buffer in a transaction: the transaction pins a
// collection's handle at its first use of it (refreshLiveSketches), so a
// Close() waits for its end and an open by name returns the same handle,
// with this index.
func (fx *ftsIndex) markDirty() {
	if !fx.touched {
		fx.touched = true
		fx.c.ftsTouched = append(fx.c.ftsTouched, fx)
		fx.c.markFtsDirty()
	}
}

// pendingChunkFor returns the buffered chunk of (term, docID's chunk);
// created reports that the call put it there.
func (fx *ftsIndex) pendingChunkFor(term string, docID uint64) (pc *pendingChunk, created bool) {
	fx.markDirty()
	if fx.pending.chunks == nil {
		fx.pending.chunks = make(map[string]*pendingChunk, 16)
	}
	chunkID := fts.ChunkID(docID)
	fx.keyBuf = postingsKey(fx.keyBuf, term, chunkID)
	// Alloc-free lookup (the compiler elides the string conversion); the key
	// string is materialized only when a new chunk entry is inserted.
	pc = fx.pending.chunks[string(fx.keyBuf)]
	if pc == nil {
		// The term the analyzer hands out is a substring of the whole
		// normalized field: kept as it is, every buffered term would keep
		// a field alive, which the size estimate does not see — FTS5
		// copies the token's bytes into its hash entry (fts5_hash.c
		// sqlite3Fts5HashWrite). The key the entry needs anyway holds the
		// term's bytes between its length prefix and the chunk id, so the
		// chunk's term is that part of the key, and costs nothing more.
		key := string(fx.keyBuf)
		pc = fx.pending.getChunk()
		pc.term, pc.chunkID = key[len(key)-8-len(term):len(key)-8], chunkID
		fx.pending.chunks[key] = pc
		fx.pending.bytes += ftsChunkBytes + len(term)
		fx.pending.hiChunks = max(fx.pending.hiChunks, len(fx.pending.chunks))
		created = true
	}
	return pc, created
}

// term must be one the buffer owns — what addPostingPending or
// removePostingPending returned for it: it becomes a key of vocab and an
// entry of the journal, which outlive the document it came from.
func (fx *ftsIndex) vocabDeltaPending(term string, delta int64) {
	fx.markDirty()
	p := &fx.pending
	if p.vocab == nil {
		p.vocab = make(map[string]int64, 16)
	}
	prev, had := p.vocab[term]
	if p.journaled() {
		p.vocabLog = append(p.vocabLog, vocabUndo{term: term, prev: prev, had: had})
		p.bytes += ftsVocabUndo
	}
	if !had {
		p.bytes += ftsVocabBytes + len(term)
		p.hiVocab = max(p.hiVocab, len(p.vocab)+1)
	}
	p.vocab[term] = prev + delta
}

// testHookFtsFlush, when set, runs as an index's non-empty buffer is about
// to be written into the B-tree; testHookFtsFlushVocab before every vocab
// entry the write changes, and an error it returns fails the write there;
// testHookFtsFlushUndo before the undo of a failed write
// (db.flushFtsPendingAtomic), and an error it returns is the undo's, in
// place of the undo: the B-tree keeps what the flush wrote;
// testHookFtsFlushRelease before the release of the savepoint of a flush
// that succeeded. Tests only.
var (
	testHookFtsFlush        func(fx *ftsIndex)
	testHookFtsFlushVocab   func(term string) error
	testHookFtsFlushUndo    func() error
	testHookFtsFlushRelease func()
)

// flushPending writes the buffer into the B-tree and ends its generation
// (ftsPending.flushed): the spill of one index (maybeSpill), inside the
// scope of the operation that filled the buffer, which is what undoes a
// write that fails part way — the B-tree savepoint what was written, the
// journal what the operation had buffered.
func (fx *ftsIndex) flushPending(tx *btree.WriteTx) error {
	if err := fx.c.db.ftsFlushErr; err != nil {
		return err
	}
	if err := fx.writePending(tx); err != nil {
		return err
	}
	fx.pending.flushed()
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
	// The merged postings point into the buffer's arenas, which a parked
	// generation takes with it: left in the scratch, each would keep an
	// arena of a generation long gone reachable.
	clear(merged)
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
