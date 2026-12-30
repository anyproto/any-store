package anystore

import (
	"cmp"
	"context"
	"errors"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/anyproto/any-store/v2/internal/btree"
)

// txVersion numbers transactions and savepoints: a handle tells its own
// from the one its pooled state serves next by it. 64 bits: at 2^32 the
// numbers would come round within a day of writes, and a handle of an
// ended transaction would pass for one of the transaction reusing its
// state.
var txVersion atomic.Uint64

func newTxVersion() uint64 {
	if ver := txVersion.Add(1); ver != 0 {
		return ver
	} else {
		return txVersion.Add(1)
	}
}

// WriteTx represents a read-write transaction.
type WriteTx interface {
	// ReadTx is embedded to provide read-only transaction methods.
	ReadTx
	// Rollback rolls back the transaction.
	// Returns an error if the rollback fails.
	Rollback() error

	// SetModified marks the transaction as having made modifications
	// used internally for sentinel mechanism
	SetModified()
	// markModified is SetModified for a caller inside a call on the transaction.
	markModified()

	// schemaLog is the transaction's uncommitted schema changes; see
	// txSchema. Unexported: DDL-internal.
	schemaLog() *txSchema

	// The stack of open savepoints; see commonTx.savepoints. savepointEnded
	// returns the savepoint enclosing sp, nil for the outermost.
	// Unexported: savepoint-internal.
	savepointOpened(sp *savepointTx)
	savepointEnded(sp *savepointTx) *savepointTx

	// fail ends the use of the transaction with err; see txHandle.fail.
	fail(err error)
}

// ReadTx represents a read-only transaction.
//
// A ReadTx must be ended with Commit (it has no Rollback; Commit releases
// it and writes nothing). Until then it pins its snapshot and a reader
// slot, and DB.Close waits for it with no timeout: a read transaction that
// is never committed makes DB.Close block forever.
type ReadTx interface {
	// Context returns the context associated with the transaction.
	Context() context.Context

	// Commit commits the transaction.
	// Returns an error if the commit fails.
	Commit() error

	// Done returns true if the transaction is completed (committed or rolled back).
	Done() bool

	btreeReadTx() *btree.ReadTx
	btreeWriteTx() *btree.WriteTx
	instanceId() string
	dbRef() *db

	// A call on the transaction begins and ends; see txHandle.enter. The
	// call that ends the transaction, or a savepoint, begins with enterEnd.
	enter()
	enterEnd() error
	exit()

	// A user callback the current call runs begins and ends, and how many
	// are running; see txHandle.enter.
	callbackBegin()
	callbackEnd()
	callbackDepth() int32

	// The open iterators that hold cursors on the transaction; see
	// commonTx.iters. Unexported: iterator-internal.
	iterOpened(pi *planIterator)
	iterClosed(pi *planIterator)

	// The transaction's savepoint mark, and the trip of the iterators that
	// moved since the savepoint with mark opened; see commonTx.spSeq.
	// Unexported: iterator- and savepoint-internal.
	savepointMark() uint64
	tripItersFrom(mark uint64)

	// Whether an open iterator of the transaction reads the collection
	// whose data tree is root; see commonTx.iterOpenOn.
	iterOpenOn(root uint32) bool

	// The error the transaction failed with, nil while it has not; see
	// txHandle.fail.
	failure() error
}

// commonTx is a transaction's pooled state (db.txPool): what the handles of
// one transaction share, and what a later transaction of the db takes over
// once this one ended. A handle tells the two apart by version, and it
// reads nothing else of a transaction that may have ended — its call
// counters and its context are the handle's own (txHandle).
//
// One goroutine at a time: what a transaction holds — the page cache of
// its btree tx, the full-text buffers, the schema log, the savepoint stack
// — is built for one caller, and every call
// made on it — an operation run with its context, a savepoint's, its
// commit or rollback, a method of an iterator — begins and ends as a call
// on its handle (txHandle.enter). Calls nest: a user callback the library
// runs — a query.Modifier — may call back into the transaction through its
// context, and the helpers of a call reach it through the context that
// marks the transaction held (heldTx). What the operation running the
// modifier holds — the collection's schema and document it loaded, the
// btree tx, the scope its writes land in — the modifier must not pull
// away or layer over: a write to that collection (collection.writable),
// an end of the transaction or of a savepoint (enterEnd), and a savepoint
// of its own (db.WriteTx) are refused. SQLite refuses the same while a
// write statement runs — SAVEPOINT, RELEASE and COMMIT fail with "SQL
// statements in progress" (vdbe.c OP_Savepoint, OP_AutoCommit) — and lets
// a ROLLBACK or ROLLBACK TO through, aborting the statements in progress
// (sqlite3RollbackAll, sqlite3BtreeTripAllCursors), which this refuses
// instead: the modifier returns an error to fail its operation. Two calls
// at once, from
// two goroutines, are a misuse the handle detects the way the runtime
// detects concurrent map writes: best effort, with a panic
// (ErrTxConcurrentCalls); an end waits the other call out instead.
type commonTx struct {
	db      *db
	readTx  *btree.ReadTx
	writeTx *btree.WriteTx
	version atomic.Uint64

	// schema is the transaction's own schema state (txSchema), reached
	// through the btree transaction's Aux slot, which holds the commonTx,
	// for the resolve of every operation. For a write transaction its log
	// holds the uncommitted DDL: the writes later
	// in the same tx see and maintain an index or collection created earlier
	// in it through the log, nothing else does until the commit installs
	// it, and a rollback — full, failed-commit, or to a savepoint
	// (savepointTx records a mark) — discards the scope's entries. Writer
	// state: mutated under the btree write lock.
	schema txSchema

	// savepoints is the stack of open savepoints, outermost first. A
	// savepoint that ends takes the savepoints opened inside it with it —
	// SQLite destroys every savepoint nested inside the one a RELEASE or
	// ROLLBACK TO names (vdbe.c, OP_Savepoint). One that is no longer on
	// the stack is gone (savepointTx.ended): its btree savepoint id may
	// name another savepoint by now, and its log mark cuts the log at a
	// position that pairs nothing. Single-writer state, like the log.
	savepoints []*savepointTx

	// sketchTx names this write transaction to the collections whose live
	// sketches it brought up or wrote to (collection.sketchTx): its version,
	// kept to the end of the commit, where version is cleared first.
	sketchTx uint64

	// sketches is the indexes whose live sketch the commit persisted
	// (persistSketches): settled as the commit becomes visible
	// (settleSketches), left flagged by a commit that does not.
	sketches []*index
	// committed is onCommitted bound once (db.pooledTx): a method value
	// escapes, and a commit that persisted sketches would allocate it every
	// time. schemaChange is what the commit told the callback beyond the
	// sketches: the btree tx changed the schema (schemaCommitted).
	committed    func(fileChangeCounter, schemaCookie uint32)
	schemaChange bool
	// modified: atomic, as SetModified is public and a handle of an ended
	// transaction may still call it while the commit reads it.
	modified atomic.Bool

	// iters is the open iterators that hold cursors on the transaction —
	// pinned pages of its btree tx. The transaction's end trips them
	// (tripIters) before the btree tx ends: the pages are released with the
	// transaction, and an iterator closed later touches none of them. So
	// does its failure (txHandle.fail). SQLite
	// trips the cursors of a transaction it rolls back
	// (sqlite3BtreeTripAllCursors); a commit with cursors open it refuses,
	// or turns into a read transaction the cursors go on in. A savepoint's
	// rollback trips the ones that moved inside its scope (tripItersFrom).
	iters []*planIterator

	// spSeq counts the savepoints opened on the transaction: the mark a
	// savepoint takes as it opens (savepointTx.mark), and an iterator as it
	// is opened or moves (planIterator.mark). An iterator was opened or
	// moved inside a savepoint's scope — while it, or a savepoint nested in
	// it, was the one opened last — iff its mark is at least the
	// savepoint's: the savepoint's rollback trips exactly those
	// (tripItersFrom). They stand on pages the rollback discards, or
	// restores to a state they never saw; the ones that last moved before
	// the savepoint opened stand on pages it restores to what they saw, or
	// leaves alone, and go on. SQLite trips the write cursors of a ROLLBACK
	// TO and saves the read ones to re-seek (sqlite3BtreeTripAllCursors,
	// saveAllCursors); a cursor here has no position to save.
	spSeq uint64
}

func (tx *commonTx) savepointOpened(sp *savepointTx) {
	tx.spSeq++
	sp.mark = tx.spSeq
	tx.savepoints = append(tx.savepoints, sp)
}

// savepointEnded pops the savepoint and every savepoint opened inside it,
// marking each as ended. The nested ones hand their sketch images down,
// innermost first, so sp holds what its own end restores or hands on. Returns
// the savepoint enclosing sp, nil for the outermost.
func (tx *commonTx) savepointEnded(sp *savepointTx) (enclosing *savepointTx) {
	i := slices.Index(tx.savepoints, sp)
	if i < 0 {
		return nil
	}
	for k := len(tx.savepoints) - 1; k > i; k-- {
		inner := tx.savepoints[k]
		inner.ended.Store(true)
		inner.releaseImages(tx.savepoints[k-1])
	}
	sp.ended.Store(true)
	clear(tx.savepoints[i:])
	tx.savepoints = tx.savepoints[:i]
	if i > 0 {
		return tx.savepoints[i-1]
	}
	return nil
}

func (tx *commonTx) iterOpened(pi *planIterator) {
	pi.mark = tx.spSeq
	tx.iters = append(tx.iters, pi)
}

func (tx *commonTx) iterClosed(pi *planIterator) {
	if i := slices.Index(tx.iters, pi); i >= 0 {
		tx.iters = slices.Delete(tx.iters, i, i+1)
	}
}

// tripIters releases the pages the open iterators hold, as the transaction
// ends or fails: inside the call that ends it, before its btree tx ends, or
// the one it failed in. The iterators of a failed transaction report its
// error (planIterator.trippedErr).
func (tx *commonTx) tripIters() {
	for _, pi := range tx.iters {
		pi.trip(ErrTxIsUsed)
	}
	clear(tx.iters)
	tx.iters = tx.iters[:0]
}

func (tx *commonTx) savepointMark() uint64 {
	return tx.spSeq
}

// tripItersFrom releases the pages held by the iterators opened or moved
// since the savepoint with mark opened, as it is rolled back: inside the
// call that rolls it back, before the btree savepoint is.
func (tx *commonTx) tripItersFrom(mark uint64) {
	tx.iters = slices.DeleteFunc(tx.iters, func(pi *planIterator) bool {
		if pi.mark < mark {
			return false
		}
		pi.trip(ErrIterRolledBack)
		return true
	})
}

// iterOpenOn reports an open iterator of the transaction on the collection
// whose data tree is root — opened and not yet closed, advanced or not: a
// schema change that frees the collection's trees — Drop, DropIndex,
// CompactVectorIndex — is refused while one is (collection.droppable).
// The iterator's cursors stand on those trees, or are created on them at
// its next move; an aggregation's $lookup reads them through its inner
// iterator's transaction (collQuery.lookupSource). SQLite's OP_Destroy
// refuses while any other statement of the connection is running
// (SQLITE_LOCKED, vdbe.c; a statement counts from its first step to its
// end): with autovacuum a drop can move the root of another table; the
// pages freed here are the dropped trees' own, so an iterator on another
// collection goes on. DB.Vacuum does move roots, in a transaction of its own,
// which has no iterator: this one's stay where they are until it ends.
func (tx *commonTx) iterOpenOn(root uint32) bool {
	for _, pi := range tx.iters {
		if pi.s.ns.RootPage() == root {
			return true
		}
	}
	return false
}

func (tx *commonTx) schemaLog() *txSchema {
	return &tx.schema
}

// journalSketch takes the pre-image of idx's live sketch onto the innermost
// open savepoint, if any (savepointTx.journalSketch).
func (tx *commonTx) journalSketch(idx *index) {
	if n := len(tx.savepoints); n > 0 {
		tx.savepoints[n-1].journalSketch(idx)
	}
}

// schemaCommitted runs inside the btree commit as it becomes visible
// (btree.WriteTx.OnCommitted): the logged versions become the heads, the
// registry follows them, then the epoch's known passes the commit's cookie
// — so a transaction the epoch admits finds the handles and the registry
// as the commit left them.
func (tx *commonTx) schemaCommitted(fileChangeCounter, schemaCookie uint32) {
	if testHookBeforeInstall != nil {
		testHookBeforeInstall()
	}
	// settling from before the first handle changes — the install closes
	// the dropped ones, and a slot held by a closed handle is one a
	// registration may take — until the epoch has moved (sinceNow).
	tx.db.settling.Store(1<<32 | uint64(schemaCookie))
	defer tx.db.settling.Store(0)
	tx.schema.install(tx.db.epoch.Load().gen)
	if testHookAfterInstall != nil {
		testHookAfterInstall()
	}
	tx.db.settleLog(&tx.schema)
	if testHookAfterSettle != nil {
		testHookAfterSettle()
	}
	tx.db.schemaCommitted(fileChangeCounter, schemaCookie)
}

// onCommitted is the commit's callback (btree.WriteTx.OnCommitted, bound
// as commonTx.committed): the sketches the commit persisted settle, then
// the schema it changed installs.
func (tx *commonTx) onCommitted(fileChangeCounter, schemaCookie uint32) {
	tx.settleSketches()
	if tx.schemaChange {
		tx.schemaCommitted(fileChangeCounter, schemaCookie)
	}
}

// settleSketches publishes the live sketches the commit persisted
// (commonTx.sketches) as the reader snapshots and clears their flags: the
// committed row and the live object agree from here on. Inside the btree
// commit as it becomes visible, under the write lock: a commit that fails
// settles nothing, its indexes stay flagged and listed, and the next write
// transaction rebases them to the committed bytes
// (resetUncommittedSketches).
func (tx *commonTx) settleSketches() {
	for _, idx := range tx.sketches {
		idx.storePubSketch(idx.sketch)
		idx.sketchModified = false
	}
	clear(tx.sketches)
	tx.sketches = tx.sketches[:0]
}

// testHookBeforeInstall, when set, runs inside a schema-changing commit as
// it becomes visible, before the heads are installed; testHookAfterInstall
// once they are, before the registry is settled; testHookAfterSettle once
// it is, before the epoch moves; testHookBeforeBtreeCommit right before the
// btree commit, everything of the commit's persisted into the btree tx;
// testHookAfterBtreeCommit right after the btree commit returned, the
// write lock released. Tests only.
var (
	testHookBeforeInstall     func()
	testHookAfterInstall      func()
	testHookAfterSettle       func()
	testHookBeforeBtreeCommit func(tx *btree.WriteTx)
	testHookAfterBtreeCommit  func()
)

// testHookRollbackToSavepoint, when set, runs in place of the btree
// rollback of a savepoint when it returns an error, which is then the
// rollback's: the btree keeps what the scope wrote; a panic of it is the
// rollback's too. Tests only.
var testHookRollbackToSavepoint func() error

// testHookSavepointRolledBack, when set, runs after the btree rollback of
// a savepoint, before the btree releases it and the state in memory is put
// back. Tests only.
var testHookSavepointRolledBack func()

// release returns the pooled state, with nothing pinned. A log still there
// belongs to a commit that did not come back (a panic in the btree): its
// handles are released as after a rollback.
func (tx *commonTx) release() {
	if len(tx.schema.log) > 0 {
		tx.db.discardLog(&tx.schema, 0)
	}
	tx.schema.release()
	// A savepoint still open ends with the transaction, as SQLite frees
	// every savepoint at the end of a transaction (pager.c
	// releaseAllSavepoints): its images go — a commit kept the writes, a
	// rollback is rebased at the next begin — before its handle can pool
	// the state for a savepoint of any database.
	for _, sp := range tx.savepoints {
		sp.releaseImages(nil)
	}
	clear(tx.sketches)
	tx.sketches = tx.sketches[:0]
	tx.db.txPool.Put(tx)
}

func (tx *commonTx) btreeReadTx() *btree.ReadTx {
	return tx.readTx
}

func (tx *commonTx) btreeWriteTx() *btree.WriteTx {
	return tx.writeTx
}

func (tx *commonTx) markModified() {
	tx.modified.Store(true)
}

// heldTx is the transaction as a context marks it held: the enclosing call
// counts for it, so a call made through that context begins no call of its
// own — the context of an internal savepoint (savepointWrapper.Context)
// hands it to the callback of a write scope, and a call that runs helpers
// which would begin their own passes it on (heldCtx). Unwrapped by
// enterCtxTx and ctxWriteTx.
type heldTx struct{ ReadTx }

func (tx *commonTx) instanceId() string {
	return tx.db.instanceId
}

func (tx *commonTx) dbRef() *db {
	return tx.db
}

// txHandle is a transaction's handle, one per transaction, which its
// wrappers, its context and its savepoints all point at: beyond the pooled
// state, the version that is this transaction's, the call counters that
// are its own — made with it, never pooled, so a handle of an ended
// transaction counts nothing another transaction uses — and the context.
type txHandle struct {
	*commonTx
	version uint64
	// calls is the calls in progress on the transaction, callbacks the
	// user callbacks running inside them; see enter.
	calls     atomic.Int32
	callbacks atomic.Int32
	ctx       context.Context
	// failed is the error the transaction failed with (fail), nil while it
	// has not. Atomic: usable reads it before the call begins too.
	failed atomic.Pointer[error]
}

// fail records that the btree could not close a savepoint — roll it back, or
// release it: what its scope wrote may still be in the transaction, in part.
// Every later operation, the open iterators, the commit of a savepoint and
// the transaction's own return err (usable, commit): only a rollback is left
// to do. SQLite rolls the whole transaction back at once when it cannot
// close a statement's journal (vdbeaux.c sqlite3VdbeHalt,
// vdbeCloseStatement). It is left to the caller here: the savepoint can be
// one of a write inside a query.Modifier, whose operation still holds the
// btree transaction. The error is the handle's, not the pooled state's, and
// ends with it. Inside a call on the transaction.
func (h *txHandle) fail(err error) {
	if h.failed.CompareAndSwap(nil, &err) {
		h.commonTx.tripIters()
	}
}

func (h *txHandle) failure() error {
	if err := h.failed.Load(); err != nil {
		return *err
	}
	return nil
}

func (h *txHandle) Context() context.Context {
	return h.ctx
}

func (h *txHandle) Done() bool {
	return h.commonTx.version.Load() != h.version
}

// enter begins a call on the transaction. A call that begins while another
// is in progress and no callback runs is a misuse — a second goroutine's
// call, or one from a callback the library does not bracket (a Filter, a
// Sort, OnIntegrityError) — and panics with ErrTxConcurrentCalls, the way
// the runtime detects concurrent map writes: a best-effort check of the
// overlap, not of the goroutine, so a second goroutine's call that lands
// inside a callback passes for a nested one. The count is given back
// before the panic: the call in progress goes on, and the transaction can
// still be ended.
func (h *txHandle) enter() {
	if h.calls.Add(1) > 1 && h.callbacks.Load() == 0 {
		h.calls.Add(-1)
		panic(ErrTxConcurrentCalls)
	}
}

// enterEnd begins the call that ends the transaction, or a savepoint.
// From inside a callback the end is refused (ErrTxEndInModifier): the
// operation running the callback holds the btree tx, and every savepoint
// open was opened outside the callback (db.WriteTx), so encloses it. An
// overlap it waits out instead of refusing: a deferred Rollback must end
// the transaction after a refused call, or the writer lock is held for
// good.
func (h *txHandle) enterEnd() error {
	if h.callbacks.Load() > 0 {
		return ErrTxEndInModifier
	}
	for !h.calls.CompareAndSwap(0, 1) {
		runtime.Gosched()
	}
	return nil
}

func (h *txHandle) exit() {
	h.calls.Add(-1)
}

// callbackBegin marks a user callback running inside the current call: the
// calls it makes on the transaction nest in it (enter).
func (h *txHandle) callbackBegin() {
	h.callbacks.Add(1)
}

func (h *txHandle) callbackEnd() {
	h.callbacks.Add(-1)
}

func (h *txHandle) callbackDepth() int32 {
	return h.callbacks.Load()
}

// SetModified is a call on the transaction, and marks nothing once the
// transaction has ended.
func (h *txHandle) SetModified() {
	h.enter()
	defer h.exit()
	if !h.Done() {
		h.markModified()
	}
}

type readTx struct {
	*txHandle
}

func (r readTx) Commit() error {
	if err := r.enterEnd(); err != nil {
		return err
	}
	defer r.exit()
	if r.commonTx.version.CompareAndSwap(r.version, 0) {
		defer r.commonTx.release()
		r.commonTx.tripIters()
		return r.readTx.Rollback()
	}
	return nil
}

type writeTx struct {
	*txHandle
}

// unwind discards this tx's buffered full-text postings and its schema log,
// then rolls the btree tx back. The postings go at rollback, as FTS5
// discards its pending data in xRollback. Both go before the btree releases
// the global write lock inside Rollback: the log is writer state.
func (w writeTx) unwind() error {
	w.commonTx.tripIters()
	w.db.resetAllFtsPending()
	w.db.discardLog(&w.commonTx.schema, 0)
	return w.writeTx.Rollback()
}

func (w writeTx) Rollback() error {
	if err := w.enterEnd(); err != nil {
		return err
	}
	defer w.exit()
	if w.commonTx.version.CompareAndSwap(w.version, 0) {
		defer w.commonTx.release()
		return w.unwind()
	}
	return nil
}

// Commit is the call that ends the transaction; commit is the work, kept
// apart so that its defers stay open-coded.
func (w writeTx) Commit() error {
	if err := w.enterEnd(); err != nil {
		return err
	}
	defer w.exit()
	return w.commit()
}

func (w writeTx) commit() error {
	if w.commonTx.version.CompareAndSwap(w.version, 0) {
		w.commonTx.tripIters()
		// The btree commit releases the global write lock before it
		// returns. A schema-changing commit announces the cookie it
		// produces (observeCookie), and the announcement of one that
		// publishes nothing — empty, or failed — is withdrawn only once it
		// returned; a log the commit did not publish — a pin-only one, or
		// one of a commit that failed — is discarded then too, and touches
		// the handles' marks. Hold the schema gate (paired with newWriteTx)
		// until then, so no writer of this process begins while another
		// process's commit could pass for this one's, or while the marks
		// move. Taken before the release is deferred: what the release has
		// left to discard, it discards under the gate.
		t := &w.commonTx.schema
		schemaChange := w.writeTx.SchemaChanged()
		if schemaChange || len(t.log) > 0 {
			w.db.schemaGate.Lock()
			defer w.db.schemaGate.Unlock()
		}
		defer w.commonTx.release()
		// Every non-committed exit below must discard the schema log
		// BEFORE its btree rollback releases the global write lock (see
		// unwind).
		//
		// A failed transaction (txHandle.fail) and a doomed full-text state
		// (db.ftsFlushErr) fail the commit whatever the transaction
		// modified: the write whose rollback the btree failed may be its
		// only one, which leaves it unmodified, with that write's documents
		// still in the btree.
		failed, ftsErr := w.failure(), w.db.ftsFlushErr
		if failed != nil && ftsErr != nil {
			failed = errors.Join(failed, ftsErr)
		}
		if err := cmp.Or(failed, ftsErr); err != nil {
			_ = w.unwind()
			return err
		}
		if w.modified.Load() {
			w.writeTx.MarkDataChanged()
			// Flush the full-text write-back buffer into this same tx BEFORE the
			// btree commit, so postings commit atomically with the documents.
			if err := w.db.commitFtsPending(w.writeTx); err != nil {
				_ = w.unwind()
				return err
			}
			if err := w.db.persistAllDirtySketches(w.writeTx, w.commonTx); err != nil {
				_ = w.unwind()
				return err
			}
		} else {
			// Nothing was written, so nothing is buffered; what failed
			// writes left listed goes now, under the write lock, not at
			// the next writer's begin.
			w.db.resetAllFtsPending()
		}
		if w.writeTx.SchemaChanged() && w.writeTx.HasChanges() {
			// See formatSettledKey. An empty commit (EnsureIndex of an
			// existing index) bumps no cookie and must stay empty.
			if err := w.db.advanceFormatSettled(w.writeTx); err != nil {
				_ = w.unwind()
				return err
			}
		}
		if schemaChange {
			// The logged versions become the heads and the registry follows
			// them as the commit becomes visible, and the epoch follows the
			// cookie right after (commonTx.schemaCommitted). Withdrawn on
			// every exit, a panic in the commit included: an announcement
			// left standing would make the next process's commit at that
			// cookie pass for this one's.
			next := w.writeTx.DiskSchemaCookie() + 1
			w.db.announceCookie(next)
			defer w.db.endAnnouncement(next)
		}
		w.commonTx.schemaChange = schemaChange
		if schemaChange || len(w.commonTx.sketches) > 0 {
			w.writeTx.OnCommitted(w.commonTx.committed)
		}
		if gate := w.db.commitBeforeClose; gate != nil {
			gate.Lock()
			defer gate.Unlock()
			if w.db.closed.Load() {
				if err := w.unwind(); err != nil {
					return err
				}
				return ErrDBIsClosed
			}
		}
		if testHookBeforeBtreeCommit != nil {
			testHookBeforeBtreeCommit(w.writeTx)
		}
		err := w.writeTx.Commit()
		if testHookAfterBtreeCommit != nil {
			testHookAfterBtreeCommit()
		}
		if err == nil && w.modified.Load() {
			w.db.recoveryController.OnWriteEvent()
		}
		// A log the commit did not publish is discarded, as after a rollback.
		if !t.installed {
			w.db.discardLog(t, 0)
		}
		return err
	}
	return nil
}

var savepointPool = &sync.Pool{
	New: func() any {
		return &savepointTx{}
	},
}

// newSavepointTx opens a savepoint on parent, inside a call on it, for a
// call made with ctx. A savepoint handed out (db.WriteTx) opens outside
// any callback. held marks a savepoint of an enclosing call's scope
// (enterWriteTx), opened inside a callback when the call is a modifier's
// write: its own methods begin no call, and the context it hands out
// marks the transaction as held for the calls made through it.
//
// flush: the buffered full-text writes are flushed BEFORE the savepoint is
// created, so their btree writes land outside its scope and the savepoint
// opens over empty buffers — for a savepoint handed out, as FTS5 flushes
// in xSavepoint (fts5_main.c fts5SavepointMethod), and for a schema
// change's scope (enterWriteTx). The flush is atomic: a failed one leaves
// the transaction as it was (flushFtsPendingAtomic). The scope of a
// document write opens without it, but for the buffers it would pin a
// second generation of (flushFtsBeforeStmt). Either way the buffers take the
// savepoint's mark (ftsSavepointOpened): its rollback leaves in them what
// was buffered before it, and nothing of what was buffered inside — the
// postings of a document go with the seq/docmap writes the btree reverts,
// or a later document reusing the IntDocID would inherit them.
func newSavepointTx(ctx context.Context, parent WriteTx, held, flush bool) (WriteTx, error) {
	btWtx := parent.btreeWriteTx()
	db := parent.dbRef()
	if flush {
		if err := db.flushFtsPendingAtomic(btWtx); err != nil {
			return nil, err
		}
	} else if err := db.flushFtsBeforeStmt(btWtx); err != nil {
		return nil, err
	}
	spId, err := btWtx.Savepoint()
	if err != nil {
		return nil, err
	}
	sp := savepointPool.Get().(*savepointTx)
	version := sp.reset(spId, len(parent.schemaLog().log))
	parent.savepointOpened(sp)
	db.ftsSavepointOpened(sp.mark)
	return savepointWrapper{WriteTx: parent, sp: sp, version: version, held: held, ctx: ctx}, nil
}

// savepointTx is a savepoint's pooled state: what the parent's stack marks
// (commonTx.savepoints) and the version that tells a handle its savepoint
// from the one the state serves next.
type savepointTx struct {
	savepointId int
	// mark is the parent's savepoint mark as this savepoint opened
	// (commonTx.spSeq): the iterators its rollback trips are the ones
	// opened or moved since.
	mark uint64
	// logMark is the parent tx's schema log length at savepoint creation: a
	// rollback to this savepoint discards exactly the schema changes made
	// inside its scope (entries [logMark:]); a release keeps them on the
	// parent so an outer rollback still discards them.
	logMark int
	// images are the pre-images of the live sketches first written inside
	// this savepoint's scope (journalSketch), in creation order: a rollback
	// restores them (restoreImages), a release hands them to the enclosing
	// savepoint, or drops the ones it holds an older image of
	// (releaseImages). The statement journal of SQLite's pager keeps a
	// page's pre-image the same way — once per savepoint (pager.c
	// subjRequiresPage), kept by RELEASE for the savepoint enclosing it
	// unless that one has it (bTruncateOnRelease), played back by ROLLBACK
	// TO (pagerPlaybackSavepoint). Nothing is journaled outside a
	// savepoint: a full rollback is rebased at the next write-tx begin
	// (db.resetUncommittedSketches), and a savepoint open as its
	// transaction ends drops them (commonTx.release). Buffers stay with the
	// pooled state.
	images []sketchImage
	// scope is the version the savepoint was opened with, kept once a
	// handle claimed its end (version is zeroed then): what the images of
	// its scope are marked with (index.sketchImaged).
	scope   uint64
	version atomic.Uint64
	// ended: the savepoint, or one enclosing it, has ended
	// (commonTx.savepointEnded). Read by Done outside any call.
	ended atomic.Bool
}

func (sp *savepointTx) reset(spId, logMark int) uint64 {
	sp.savepointId = spId
	sp.logMark = logMark
	sp.ended.Store(false)
	version := newTxVersion()
	sp.scope = version
	sp.version.Store(version)
	return version
}

// sketchImage is the pre-image of an index's live sketch, taken as a
// savepoint's scope first wrote it: the counters, and the flag and the
// marker the index had, all put back by the scope's rollback.
type sketchImage struct {
	idx *index
	// prev is idx.sketchImaged at the image: the version of the savepoint
	// holding the next older image, 0 for none.
	prev uint64
	// modified is idx.sketchModified at the image.
	modified bool
	buf      []uint64
}

// journalSketch takes the pre-image of idx's live sketch into this
// savepoint, unless its scope holds one already (idx.sketchImaged).
func (sp *savepointTx) journalSketch(idx *index) {
	if idx.sketchImaged == sp.scope {
		return
	}
	n := len(sp.images)
	if n < cap(sp.images) {
		sp.images = sp.images[:n+1]
	} else {
		sp.images = append(sp.images, sketchImage{})
	}
	img := &sp.images[n]
	img.idx = idx
	img.prev = idx.sketchImaged
	img.modified = idx.sketchModified
	img.buf = idx.sketch.Snapshot(img.buf)
	idx.sketchImaged = sp.scope
}

// restoreImages puts the live sketches back as the scope found them, newest
// image first: of two images of one sketch — a handle clone sharing the
// sketch (index.cloneWithNs) can leave an older one behind a newer — the
// older wins. The images stay in creation order: a savepoint takes one only
// while no savepoint is open inside it, and the nested ones hand theirs
// down as they end.
func (sp *savepointTx) restoreImages() {
	for i := len(sp.images) - 1; i >= 0; i-- {
		img := &sp.images[i]
		if img.idx.sketch.Restore(img.buf) {
			img.idx.sketchModified = img.modified
		} else {
			// Bytes of another shape, not restored: the deltas stay and
			// the flag keeps them for the next begin's rebase.
			img.idx.sketchModified = true
		}
		img.idx.sketchImaged = img.prev
		img.idx = nil
	}
	sp.images = sp.images[:0]
}

// releaseImages hands the images to the savepoint enclosing this one, which
// keeps the older image it holds of the same index (prev names it) and
// adopts the rest: nothing wrote that index between the two savepoints'
// creation, or the enclosing one would hold an image. With no enclosing
// savepoint the images are dropped. The marker follows the image that
// stays.
func (sp *savepointTx) releaseImages(enclosing *savepointTx) {
	for i := range sp.images {
		img := &sp.images[i]
		if enclosing != nil && img.prev != enclosing.scope {
			img.idx.sketchImaged = enclosing.scope
			enclosing.images = append(enclosing.images, *img)
			img.buf = nil
		} else {
			img.idx.sketchImaged = img.prev
		}
		img.idx = nil
	}
	sp.images = sp.images[:0]
}

// savepointWrapper is a savepoint's handle: the parent it was opened on —
// the pooled state and the call counters are reached through it — and
// what is this handle's own, immutable: the savepoint's version, whether
// the handle is a held one (newSavepointTx), and the context it was
// opened with.
type savepointWrapper struct {
	WriteTx
	sp      *savepointTx
	version uint64
	held    bool
	ctx     context.Context
}

// Context is the context the savepoint was opened with: for a held
// savepoint, carrying the transaction as held (heldTx), so that the calls
// a callback makes through it nest in the enclosing call.
func (w savepointWrapper) Context() context.Context {
	if w.held {
		return context.WithValue(w.ctx, ctxKeyTx, heldTx{w.WriteTx})
	}
	return w.ctx
}

// orphaned reports that the savepoint no longer exists: the transaction it
// belongs to has ended, or a savepoint enclosing it has. SQLite frees every
// savepoint when the transaction ends (sqlite3CloseSavepoints) and the nested
// ones when a savepoint ends (see commonTx.savepoints); a later RELEASE or
// ROLLBACK TO fails with "no such savepoint". The parent's pooled state, the
// btree tx and the writer's buffers may already serve another transaction,
// and the btree savepoint id another savepoint: touch nothing.
func (w savepointWrapper) orphaned() bool {
	return w.WriteTx.Done() || w.sp.ended.Load()
}

// SetModified marks the parent modified: a call on it, unless held.
func (w savepointWrapper) SetModified() {
	if w.held {
		if !w.orphaned() {
			w.markModified()
		}
		return
	}
	w.enter()
	defer w.exit()
	if !w.Done() {
		w.markModified()
	}
}

// Commit is the call that ends the savepoint (enterEnd), begun before it
// claims the savepoint.
func (w savepointWrapper) Commit() error {
	if !w.held {
		if err := w.enterEnd(); err != nil {
			return err
		}
		defer w.exit()
	}
	if !w.sp.version.CompareAndSwap(w.version, 0) {
		return nil
	}
	if w.orphaned() {
		savepointPool.Put(w.sp)
		return ErrTxIsUsed
	}
	w.sp.releaseImages(w.savepointEnded(w.sp))
	w.dbRef().ftsSavepointReleased(w.sp.mark)
	if err := w.btreeWriteTx().ReleaseSavepoint(w.sp.savepointId); err != nil {
		w.fail(err)
		return err
	}
	savepointPool.Put(w.sp)
	// The transaction may have failed inside the scope, in a write whose
	// error the caller dropped: nothing of the scope will be committed.
	return w.failure()
}

func (w savepointWrapper) Rollback() error {
	if !w.held {
		if err := w.enterEnd(); err != nil {
			return err
		}
		defer w.exit()
	}
	if !w.sp.version.CompareAndSwap(w.version, 0) {
		return nil
	}
	if w.orphaned() {
		savepointPool.Put(w.sp)
		return ErrTxIsUsed
	}
	w.savepointEnded(w.sp)
	btWtx := w.btreeWriteTx()
	db := w.dbRef()
	// The savepoint is this call's from here, and no second rollback
	// reaches it: a panic before the fts pending buffers are put back —
	// the btree's, a storage layer's — leaves the btree and the buffers in
	// no known relation to each other, and is a failed rollback
	// (txHandle.fail).
	restored := false
	defer func() {
		if !restored {
			w.fail(errSavepointRollbackPanicked)
		}
	}()
	// The iterators opened or moved inside the scope stand on pages the
	// rollback discards or restores: tripped first, as SQLite trips the
	// write cursors of a ROLLBACK TO and saves the read ones before the
	// pager plays the savepoint back (vdbe.c OP_Savepoint,
	// sqlite3BtreeSavepoint).
	w.tripItersFrom(w.sp.mark)
	var err error
	if testHookRollbackToSavepoint != nil {
		err = testHookRollbackToSavepoint()
	}
	if err == nil {
		err = btWtx.RollbackToSavepoint(w.sp.savepointId)
	}
	if err == nil {
		if testHookSavepointRolledBack != nil {
			testHookSavepointRolledBack()
		}
		// The savepoint is gone with its rollback (savepointEnded above):
		// the btree level it rolled back to is released with it. Left on
		// the pager's stack, the level would hold a copy of every page
		// written until the transaction or an enclosing savepoint ended.
		// SQLite's statement journal closes the same way: rollback to,
		// then release (vdbeCloseStatement).
		err = btWtx.ReleaseSavepoint(w.sp.savepointId)
	}
	if err != nil {
		w.fail(err)
	}
	// The btree state the scope's writes were derived from has just been
	// reverted: put the sketches the scope wrote back, discard the scope's
	// schema log (after the sketches: the flags the discard propagates are
	// the restored ones), and put the fts pending buffers back as the
	// savepoint found them (after the log: the indexes are again the ones
	// the savepoint opened over). All three run even when the rollback or
	// the release fails: RollbackToSavepoint's error returns happen before
	// any mutation, and matching the in-memory schema state to the last
	// committed disk state is the conservative choice: the transaction has
	// failed, and its rollback is all that is left of it.
	// RollbackToSavepoint keeps the write lock in all cases, so the
	// discard runs inside the critical section.
	w.sp.restoreImages()
	db.discardLog(w.schemaLog(), w.sp.logMark)
	db.ftsSavepointRolledBack(w.sp.mark)
	restored = true
	if err != nil {
		return err
	}
	savepointPool.Put(w.sp)
	return nil
}

// Done begins no call: a savepoint ends inside a call on its parent, and
// marks its pooled state (savepointTx.ended) as it does.
func (w savepointWrapper) Done() bool {
	return w.sp.version.Load() != w.version || w.sp.ended.Load() || w.WriteTx.Done()
}

// noOpTx is the transaction a context carries as an operation gets it
// (getReadTx) inside an enclosing call: Commit leaves the transaction open
// and does nothing. callTx is the same for an operation that began a call
// of its own: Commit ends the call.
type noOpTx struct {
	ReadTx
}

func (noOpTx) Commit() error {
	return nil
}

type callTx struct {
	ReadTx
}

func (tx callTx) Commit() error {
	tx.exit()
	return nil
}
