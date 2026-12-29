package btree

import (
	"cmp"
	"context"
	"errors"
)

// vacuum.go is vacuum.c: a database is copied into a new one without its free pages
// (vacuum_build.go), and the copy takes its place.

// errVacuumStopped is the error of a transaction in which a panic ended a vacuum.
var errVacuumStopped = errors.New("btree: a vacuum did not finish")

// VacuumRecord is a record whose value depends on the schema cookie, which a
// vacuum changes: the copy gets Value in place of the one the database holds. A
// key the namespace does not hold changes nothing.
type VacuumRecord struct {
	Namespace  string
	Key, Value []byte
}

// Vacuum replaces the content of the database with a compact copy of it, inside
// tx: every tree is built anew in a temporary database, whose pages then replace
// this one's. The caller commits. rec may be nil. The space in the file is given
// back by the next checkpoint that copies the whole log.
//
// The trees move to other root pages. Once Vacuum has returned nil, tx and the
// transactions that begin after its commit need every Namespace anew. When tx is
// rolled back, those got in it since are void and the old ones good.
//
// tx can write on. MarkSchemaChanged would raise the schema cookie a second time,
// and rec's value is for the cookie the vacuum has set.
//
// It needs a new transaction (ErrVacuumInTransaction) and runs until it is done,
// ctx ends or the database is closed. After an error or a panic the transaction
// can still be rolled back, and a commit commits nothing.
// ~ sqlite3RunVacuum with pOut==0 (vacuum.c:140-427)
// DRIFT: a vacuum is a call inside a write transaction, which the caller commits, and can be interrupted; in SQLite it is a statement that begins and commits its own. See docs/btree/NOTES.md#drift-2026-12-25-3-vacuum-is-a-call-in-a-write-transaction
func (tx *WriteTx) Vacuum(ctx context.Context, rec *VacuumRecord) error {
	if tx.closed {
		return ErrTxClosed
	}
	// Held for the whole call, the close of the temporary database included:
	// DB.Close waits for it, and poll ends it.
	if err := tx.pager.wgate.enter(); err != nil {
		return err
	}
	defer tx.pager.wgate.leave()
	return tx.halt(tx.vacuum(ctx, rec))
}

func (tx *WriteTx) vacuum(ctx context.Context, rec *VacuumRecord) error {
	if err := tx.requireNew(); err != nil {
		return err
	}
	poll := vacuumPoll(ctx, tx.db)
	m, end, err := tx.openImage()
	if err != nil {
		return err
	}
	defer end()
	view, release := tx.sourceView()
	defer release()
	if err := buildImage(m, view, rec, poll); err != nil {
		return err
	}
	release() // its cache is not kept beside the ones the copy back fills
	if err := m.setMeta(&tx.pager.header, tx.snapSchemaCookie+1, true); err != nil {
		return err
	}
	if err := tx.copyFrom(m, poll); err != nil {
		return err
	}
	tx.MarkDataChanged()
	return nil
}

// requireNew returns why tx's database cannot be replaced: tx is over or
// failed, or it is not new.
func (tx *WriteTx) requireNew() error {
	p := tx.pager
	if pagerState(p.state.Load()) != pagerWriter {
		return p.writeStateErr()
	}
	if tx.schemaChanged || p.hasChanges() || len(p.savepoints) > 0 || p.cursors != nil {
		return ErrVacuumInTransaction
	}
	return nil
}

// copyFrom replaces tx's database with m's, uncommitted; m's schema cookie is
// tx's plus one. Once it has replaced a page, an error or a panic leaves tx in
// the error state (failVacuum): what the cache and the log then hold is a mixture
// of the two databases.
// ~ sqlite3BtreeCopyFile (backup.c:718-767)
// DRIFT: a failed copy leaves the transaction in the error state for its caller to end; SQLite rolls it back (backup.c:600). See docs/btree/NOTES.md#drift-2026-12-25-3-vacuum-is-a-call-in-a-write-transaction
func (tx *WriteTx) copyFrom(m *image, poll func() error) (err error) {
	if err = tx.requireNew(); err != nil {
		return err
	}
	b := &Backup{dst: tx.db, src: m.tx.db, iDstSchema: tx.snapSchemaCookie, dstLocked: true, noRead: true}
	begun, done := false, false
	defer func() {
		if begun && !done {
			tx.failVacuum(err)
		}
	}()
	n := m.size()
	for pgno := uint32(1); pgno <= n; pgno++ {
		if err = poll(); err != nil {
			return err
		}
		pg, err := m.page(pgno)
		if err != nil {
			return err
		}
		begun = true
		err = b.onePage(pgno, pg.data, false, n)
		m.release(pg)
		if err != nil {
			return err
		}
	}
	if err = b.finalize(n); err != nil {
		return err
	}
	done = true
	return nil
}

// failVacuum puts tx, which has a part of what a vacuum writes, into the error
// state, as a failed spill does (pagerStress), with err or, for a panic, with
// errVacuumStopped: no savepoint, write or commit gets past that state.
func (tx *WriteTx) failVacuum(err error) {
	p := tx.pager
	if p.state.CompareAndSwap(int32(pagerWriter), int32(pagerError)) {
		p.errCode = cmp.Or(err, errVacuumStopped)
	}
}

// openImage opens an empty image for a vacuum of tx's database. end closes it; whatever becomes of a temporary database does not change
// what the vacuum has done (vacuum.c:416-420, pager.c:4171-4233).
func (tx *ReadTx) openImage() (m *image, end func(), err error) {
	tmp, err := tx.db.openTemp()
	if err != nil {
		return nil, nil, imageErr(err)
	}
	ttx, err := tmp.BeginWrite()
	if err != nil {
		_ = tmp.Close()
		return nil, nil, imageErr(err)
	}
	return &image{tx: ttx}, func() {
		_ = ttx.Rollback()
		_ = tmp.Close()
	}, nil
}

// vacuumPoll returns what a vacuum calls again and again while it runs, the poll of
// buildImage and copyFrom: the first and then every backupCtxPages-th call
// returns ErrClosed once db is closing, and ctx's error once it has ended.
func vacuumPoll(ctx context.Context, db *DB) func() error {
	n := 0
	return func() error {
		n++
		if n%backupCtxPages != 1 {
			return nil
		}
		if db.closing.Load() {
			return ErrClosed
		}
		return ctx.Err()
	}
}
