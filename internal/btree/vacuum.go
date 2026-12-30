package btree

import (
	"cmp"
	"context"
	"errors"
	"io/fs"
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
	m, end, err := tx.openImage(nil)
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

// VacuumInto writes a compact copy of what tx, a read transaction, sees into a
// new database file at path: the trees, the meta values with the schema cookie
// raised by one, and rec's value for its record, if rec is not nil. The file is a
// database of the options tx's gives a backup (BackupDestinationOptions).
//
// What is at path must be no database (wouldCreate), else it is
// ErrDatabaseExists. The file is written as the one transaction of a creation
// (createFilled), under the exclusive DB-file lock, and closed. Its pages are
// synced whatever Options.NoCommitSync says, as SQLite syncs a rollback-journal
// commit with synchronous=NORMAL too.
//
// The call runs until it is done, ctx ends or tx's database is closing, whose
// Close waits for tx. After an error there is no copy: the file is empty again, or
// its journal is hot and the next open, or VacuumInto, empties it. The whole copy
// stays only if the last step failed (a sync, or the delete of an emptied journal)
// and the file could not be emptied then. An error that matches ErrCorrupt is
// damage of tx's database.
// ~ sqlite3RunVacuum with pOut!=0 (vacuum.c:140-427)
// DRIFT: VACUUM INTO is a call on the caller's read transaction, and its output is synced whatever NoCommitSync says. See docs/btree/NOTES.md#drift-2026-12-25-3-vacuum-is-a-call-in-a-write-transaction
func (tx *ReadTx) VacuumInto(ctx context.Context, path string, rec *VacuumRecord) error {
	if tx.closed {
		return ErrTxClosed
	}
	if tx.writable {
		return ErrVacuumInTransaction
	}
	poll := vacuumPoll(ctx, tx.db)
	if err := poll(); err != nil { // before a file is made or deleted
		return err
	}
	free, err := wouldCreate(path)
	if err != nil {
		return imageErr(err)
	}
	if !free {
		return ErrDatabaseExists
	}
	opts := tx.db.BackupDestinationOptions()
	out, _, err := preparePager(path, &opts)
	if err != nil {
		return err
	}
	copyFailed := false // with an error that says itself whose it is
	out.fill = func() error {
		err := tx.vacuumInto(out, rec, vacuumPoll(ctx, tx.db))
		copyFailed = err != nil
		return err
	}
	if err = out.open(); !copyFailed {
		err = imageErr(err)
	}
	return err
}

func (tx *ReadTx) vacuumInto(out *pager, rec *VacuumRecord, poll func() error) error {
	m, end, err := tx.openImage(out)
	if err != nil {
		return err
	}
	defer end()
	view, release := tx.sourceView()
	defer release()
	if err = buildImage(m, view, rec, poll); err != nil {
		return err
	}
	// The header of the snapshot. The pager's is that of the last commit, and
	// the writer's.
	h, err := view.snapshotHeader()
	if err != nil {
		return err
	}
	if err = m.setMeta(&h, tx.snapSchemaCookie+1, false); err != nil {
		return err
	}
	return m.writeOut(poll)
}

// openImage opens an empty image for a vacuum of tx's database, see openTemp for
// out. end closes it; whatever becomes of a temporary database does not change
// what the vacuum has done (vacuum.c:416-420, pager.c:4171-4233).
func (tx *ReadTx) openImage(out *pager) (m *image, end func(), err error) {
	tmp, err := tx.db.openTemp(out)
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
// buildImage, copyFrom and writeOut: the first and then every backupCtxPages-th call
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

// wouldCreate reports whether an open of path would create a database there: no
// file is there, or an empty one, or a creation that was not committed, whose
// journal is hot. It is false for what is not a regular file: the open of a named
// pipe can wait for its other end, and the journal of a creation through a link lies
// beside the link, where an open by the file's own name does not look. It looks
// where the open would, also under a VFS, without a lock: when the open comes there
// can be a database.
// ~ the look at the output file of VACUUM INTO (vacuum.c:236-242). The file is open
// there: what is no file has failed by then, and a hot journal is rolled back
// (sqlite3Init, attach.c:238)
// DRIFT: the path is looked at before it is opened, and a link is refused; SQLite opens the file a link leads to. See docs/btree/NOTES.md#drift-2026-12-25-3-vacuum-is-a-call-in-a-write-transaction
func wouldCreate(path string) (bool, error) {
	fi, err := osLstat(path)
	if errors.Is(err, fs.ErrNotExist) {
		return true, nil
	}
	if err != nil || !fi.Mode().IsRegular() {
		return false, err
	}
	if fi.Size() == 0 {
		return true, nil
	}
	return (&pager{path: path}).hasHotCreationJournal()
}
