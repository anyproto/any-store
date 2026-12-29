package anystore

import (
	"context"
	"errors"
	"strings"

	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-store/v2/internal/btree"
)

// indexFormatVersion is the current format of a range index: how a document's
// values map to the entries the index holds. Every range index's catalog
// record carries the version it was built under ("v"); a record without it
// predates versioning and reads as 0.
//
// Bump it, and append an entry to indexFormatChanges, whenever a change alters
// the entries an existing index would hold for the same documents. Open
// compares each range index's stamp against the table and rebuilds the
// indexes an intervening change affects (upgradeIndexFormats); the bump also
// retires the settled record every file carries (formatSettledKey).
const indexFormatVersion = 1

// indexFormatChanges describes every key-derivation change, oldest first: the
// entry at i introduced format version i+1 and reports whether an index
// definition is affected by it. An index stamped below the current version is
// rebuilt when at least one later entry reports it affected; otherwise its
// entries already match what the current code writes and it is left alone,
// stamp included.
var indexFormatChanges = [...]func(info IndexInfo) bool{
	// v1: a sparse index holds explicit nulls; a dotted path fans out through
	// arrays of objects, and fields sharing an array key each element, nested
	// arrays one level deeper included. A non-sparse index over top-level
	// fields only derives the same entries as before.
	func(info IndexInfo) bool {
		if info.Sparse {
			return true
		}
		for _, f := range info.Fields {
			if strings.Contains(f, ".") {
				return true
			}
		}
		return false
	},
}

// indexFormatOutdated reports whether a range index stamped at stored must be
// rebuilt for the current format. A stamp above the current version was
// written by a newer build: this build cannot know which changes lie between,
// so the index is rebuilt into this build's format and restamped, and the
// newer build rebuilds it back when it runs again.
func indexFormatOutdated(stored int, info IndexInfo) bool {
	if stored > indexFormatVersion {
		return true
	}
	for v := max(stored, 0); v < len(indexFormatChanges); v++ {
		if indexFormatChanges[v](info) {
			return true
		}
	}
	return false
}

// indexFormatRecord returns the stamps of a catalog record: the format its
// entries were built under ("v", 0 when the record predates versioning) and
// the format a rebuild last failed at ("vq", 0 when none; see
// upgradeIndexFormats). A record that does not parse reads as 0, 0.
func indexFormatRecord(raw []byte) (format, quarantined int) {
	var p anyenc.Parser
	v, err := p.Parse(raw)
	if err != nil {
		return 0, 0
	}
	return v.GetInt("v"), v.GetInt("vq")
}

// indexFormatOf returns the format stamp of a catalog record.
func indexFormatOf(raw []byte) int {
	format, _ := indexFormatRecord(raw)
	return format
}

// readIndexFormat returns the format stamp of an index's catalog record: 0
// when the record predates versioning, ErrIndexNotFound when there is none.
func (db *db) readIndexFormat(tx *btree.ReadTx, collName, indexName string) (int, error) {
	raw, err := tx.AppendValue(db.systemNS, indexKey(collName, indexName), nil)
	if err != nil {
		if errors.Is(err, btree.ErrKeyNotFound) {
			return 0, ErrIndexNotFound
		}
		return 0, err
	}
	return indexFormatOf(raw), nil
}

// formatSettledKey is the system-namespace key of the settled record, the
// database-wide {"v": indexFormatVersion, "sc": schemaCookie} that says the
// catalog at that schema cookie holds no range index left to rebuild for
// that format. upgradeIndexFormats writes it once a pass settles the whole
// catalog and skips its catalog walk while the record holds the current
// version and the schema cookie of the catalog it reads. Every
// schema-changing commit of this build moves "sc" along with the commit
// (advanceFormatSettled), so the record stays valid across this build's own
// DDL; once a build that does not maintain the record commits DDL, the
// cookie moves past the record and the next Open walks the catalog once and
// writes it again.
var formatSettledKey = []byte("idx_format")

// readFormatSettled returns the settled record: ok is false when there is
// none or it does not parse.
func (db *db) readFormatSettled(tx *btree.ReadTx) (format int, cookie uint32, ok bool, err error) {
	raw, err := tx.AppendValue(db.systemNS, formatSettledKey, nil)
	if err != nil {
		if errors.Is(err, btree.ErrKeyNotFound) {
			return 0, 0, false, nil
		}
		return 0, 0, false, err
	}
	var p anyenc.Parser
	v, err := p.Parse(raw)
	if err != nil {
		return 0, 0, false, nil
	}
	return v.GetInt("v"), uint32(v.GetInt("sc")), true, nil
}

// writeFormatSettled records that the catalog at the given schema cookie
// holds no range index left to rebuild (an outdated one is quarantined).
func (db *db) writeFormatSettled(tx *btree.WriteTx, cookie uint32) error {
	return tx.Put(db.systemNS, formatSettledKey, formatSettled(cookie))
}

// formatSettled is the value of the settled record for a schema cookie.
func formatSettled(cookie uint32) []byte {
	var a anyenc.Arena
	obj := a.NewObject()
	obj.Set("v", a.NewNumberInt(indexFormatVersion))
	obj.Set("sc", a.NewNumberInt(int(cookie)))
	return obj.MarshalTo(nil)
}

// advanceFormatSettled runs in every schema-changing commit of this build
// that has changes to write (an empty commit bumps no cookie) and moves the
// settled record's cookie along with the commit, which advances it by
// exactly one. The record is rewritten only while it still carries this
// tx's begin cookie (see formatSettledKey).
func (db *db) advanceFormatSettled(tx *btree.WriteTx) error {
	if settled, err := db.settledAtBegin(&tx.ReadTx); err != nil || !settled {
		return err
	}
	return db.writeFormatSettled(tx, tx.SnapshotSchemaCookie()+1)
}

// settledAtBegin reports that the settled record speaks for the catalog tx
// began with.
func (db *db) settledAtBegin(tx *btree.ReadTx) (bool, error) {
	format, cookie, ok, err := db.readFormatSettled(tx)
	return ok && format == indexFormatVersion && cookie == tx.SnapshotSchemaCookie(), err
}

// settledRecord is the settled record as a vacuum of the database tx sees
// carries it, for the cookie after tx's: advanceFormatSettled's rule. nil when
// the one there does not speak for that catalog: it is copied as it is, and the
// next Open walks the catalog as it would have.
func (db *db) settledRecord(tx *btree.ReadTx) (*btree.VacuumRecord, error) {
	if settled, err := db.settledAtBegin(tx); err != nil || !settled {
		return nil, err
	}
	return &btree.VacuumRecord{
		Namespace: systemNamespace,
		Key:       formatSettledKey,
		Value:     formatSettled(tx.SnapshotSchemaCookie() + 1),
	}, nil
}

// editIndexRecord rewrites an index's catalog record through edit, keeping
// every field edit leaves alone as stored.
func (db *db) editIndexRecord(tx *btree.WriteTx, collName, indexName string, edit func(v *anyenc.Value, a *anyenc.Arena)) error {
	key := indexKey(collName, indexName)
	raw, err := tx.AppendValue(db.systemNS, key, nil)
	if err != nil {
		return err
	}
	var p anyenc.Parser
	v, err := p.Parse(raw)
	if err != nil {
		return err
	}
	var a anyenc.Arena
	edit(v, &a)
	return tx.Put(db.systemNS, key, v.MarshalTo(nil))
}

// stampIndexFormat marks an index's catalog record as built under the
// current format and clears a failed attempt recorded by another format.
func (db *db) stampIndexFormat(tx *btree.WriteTx, collName, indexName string) error {
	return db.editIndexRecord(tx, collName, indexName, func(v *anyenc.Value, a *anyenc.Arena) {
		v.Set("v", a.NewNumberInt(indexFormatVersion))
		v.Del("vq")
	})
}

// quarantineIndex records on an index's catalog record that a rebuild for
// the current format failed, so no later Open retries it.
func (db *db) quarantineIndex(tx *btree.WriteTx, collName, indexName string) error {
	return db.editIndexRecord(tx, collName, indexName, func(v *anyenc.Value, a *anyenc.Arena) {
		v.Set("vq", a.NewNumberInt(indexFormatVersion))
	})
}

// dropFormatSettled removes the settled record from a database this process
// holds but does not serve: a backup destination. The copy carries the
// source's record while its schema cookie restarts, so cookie bumps of a
// build that does not maintain the record could meet it again; dropped, the
// copy's first Open walks the catalog once and writes its own.
func dropFormatSettled(dst *btree.DB) error {
	tx, err := dst.BeginWrite()
	if err != nil {
		return err
	}
	ns, err := tx.GetNamespace(systemNamespace)
	if err != nil {
		_ = tx.Rollback()
		if errors.Is(err, btree.ErrNamespaceNotFound) {
			return nil
		}
		return err
	}
	if err = tx.Delete(ns, formatSettledKey); err != nil && !errors.Is(err, btree.ErrKeyNotFound) {
		_ = tx.Rollback()
		return err
	}
	return tx.Commit()
}

// contentError marks an error as a verdict on what the file holds: a
// document that does not parse or that this release rejects, an index
// definition this release rejects. The step that raised it read no page and
// took no lock, so the same content gives the same verdict however often the
// step is repeated. It is raised where the step runs (buildIndex,
// buildRangeIndex), not recognised by its text or its value: an error such a
// step returns in a later release is covered without a list to extend. It
// is transparent to errors.Is and errors.As and keeps the message.
type contentError struct{ err error }

func (e *contentError) Error() string { return e.err.Error() }
func (e *contentError) Unwrap() error { return e.err }

// rejectedContent marks a non-nil err as a contentError.
func rejectedContent(err error) error {
	if err == nil {
		return nil
	}
	return &contentError{err}
}

// rebuildDefeatedByContent reports whether a rebuild failed on what the file
// holds, so that no retry can succeed while the content is what it is: a
// step of the rebuild that only looks at content rejected a document or the
// definition (contentError), or the index write gave one of its verdicts on
// the entry it was handed: a unique index the current format finds
// duplicate, an entry over the record size limit (Put tests the size before
// it touches a page). Every other failure of a rebuild comes from the
// storage below it (a read, a write, a lock) and is not the content's: see
// upgradeIndexFormats.
func rebuildDefeatedByContent(err error) bool {
	var content *contentError
	return errors.As(err, &content) || errors.Is(err, ErrUniqueConstraint) ||
		errors.Is(err, ErrKeyTooLarge) || errors.Is(err, ErrValueTooLarge)
}

// outdatedIndexes lists the range indexes of a collection whose stamp an
// intervening format change leaves outdated, as the catalog describes them
// in this view, leaving out those a rebuild already failed at this format.
func (db *db) outdatedIndexes(tx *btree.ReadTx, collName string) ([]IndexInfo, error) {
	infos, err := db.getIndexInfos(tx, collName)
	if err != nil {
		return nil, err
	}
	var outdated []IndexInfo
	for _, info := range infos {
		if info.Kind != IndexKindRange {
			continue
		}
		raw, err := tx.AppendValue(db.systemNS, indexKey(collName, info.Name), nil)
		if err != nil {
			return nil, err
		}
		format, quarantined := indexFormatRecord(raw)
		if indexFormatOutdated(format, info) && quarantined != indexFormatVersion {
			outdated = append(outdated, info)
		}
	}
	return outdated, nil
}

// upgradeIndexFormats runs from Open, before any collection handle or user
// transaction exists, and rebuilds every range index whose stamp an
// intervening format change leaves outdated. A read pass finds the work; a
// file whose settled record (formatSettledKey) is current skips the walk
// outright, so a settled file costs one point read, and the first Open under
// a build that keeps the record writes it once.
//
// Each index rebuilds in its own write transaction, re-reading its record
// through the writer's view since a peer may have rebuilt, redefined or
// dropped it in between: progress survives a crash or a cancelled ctx, and
// peer writers interleave.
//
// SQLite has no rebuild at open; its rebuild is a statement, REINDEX
// (sqlite3RefillIndex, build.c:3771). What a failed one leaves behind is the
// model here: the statement fails and rolls back, the index keeps its old
// contents, the database stays usable, and nothing runs the rebuild again on
// its own. That holds for a duplicate under a unique index (build.c:3835,
// OE_Abort) and for an indexed expression that fails on a row
// (build.c:3838-3845). An index SQLite cannot use is not a failed open
// either: one with an unknown collation is taken out of planning (bNoQuery,
// build.c:5687-5698, where.c:4125) and refused only by the statements that
// need it. SQLite never drops an index on its own. The one thing added here
// is the retry at Open, so a failure has three outcomes, by where it came
// from:
//
//   - The content defeats the rebuild (rebuildDefeatedByContent): a unique
//     index whose documents the current format finds duplicate (explicit
//     nulls under a sparse index, elements fanned out under a dotted path),
//     a document that does not parse or that this release rejects, a
//     definition this release rejects, an entry over the record size limit.
//     Retrying cannot succeed, and a file that held such content would fail
//     every Open if the error were returned, its other collections with it.
//     The rebuild rolls back and a second transaction marks the record with
//     the format it failed at ("vq"): the index stays as it was, the planner
//     never plans an outdated index (plannableIndexes), writes that change a
//     document's keys keep maintaining it, Stats and Explain report it, and
//     no Open retries until the index is dropped and recreated or the format
//     changes again (a successful rebuild under any format clears the mark).
//     The mark is what "nothing runs the rebuild again" takes in a library
//     that retries at Open. It is written only if the writer's view still
//     holds the index outdated: a peer may have dropped, rebuilt or marked
//     it since the rollback.
//   - Damage (upgradeLeavesAlone). The Open must succeed on a file whose
//     damage only a later operation reports (a corrupt page under a
//     collection): a catalog the read pass cannot read, and a rebuild that
//     meets a damaged page or a catalog record that does not decode, are
//     left alone, unmarked.
//   - Everything else stops the upgrade and fails the Open with its error: a
//     transaction that could not begin or commit (a busy database,
//     ErrProtocol, a ctx that ended), a read or a write of the storage that
//     failed (I/O, the wal-index could not be mapped), a mark that could not
//     be recorded. None of them says anything about the file, the caller can
//     open again, and a handle returned over an index that a retry would
//     have rebuilt would probe that index for uniqueness on every insert,
//     where the old format may lack the entries the probe needs (a sparse
//     unique index that omitted explicit nulls). SQLite fails a schema load
//     on any error and loads again for the next statement (sqlite3InitOne,
//     prepare.c:262-265, 423), and returns a failed lock to the caller
//     (wal.c:3715-3717).
//
// The first and the last are told apart by the step that failed, not by a
// list of errors. The steps of a rebuild that only look at content mark
// their errors (contentError), the index write has three verdicts of its
// own, and whatever else a rebuild returns came from a storage call. An
// error nobody classified is then on the right side by where it was raised:
// a new check on a document quarantines, a new storage error fails the Open.
//
// Not chosen: dropping the index. It is derived data, but a unique index is
// also a constraint, and a dropped one would stop refusing duplicates with
// nothing left to report it; the application's EnsureIndex would then build
// it again and fail on the same content at every start.
//
// A busy database is first asked whether the work is still there: another
// process may have done it and gone on to hold the write lock for something
// else. If a fresh snapshot holds none of the remaining indexes outdated
// (upgradeDoneNow), there is nothing left to do.
//
// The settled record is written only when the pass settled the whole
// catalog it read: every collection was read, every rebuild committed or was
// quarantined, and the schema cookie moved only by this pass's own rebuilds
// — a peer's DDL in between may have added indexes the read pass never saw,
// and then the next Open walks again.
func (db *db) upgradeIndexFormats(ctx context.Context) error {
	var (
		todo    []upgradeWork
		stamped bool
		cookie  uint32 // the schema cookie of the catalog read, moved along with each rebuild
		settled = true
	)
	err := db.doReadTx(ctx, func(tx *btree.ReadTx) error {
		cookie = tx.SnapshotSchemaCookie()
		format, at, ok, err := db.readFormatSettled(tx)
		if err != nil {
			return err
		}
		if stamped = ok && format == indexFormatVersion && at == cookie; stamped {
			return nil
		}
		names, err := db.collectionNames(tx)
		if err != nil {
			return err
		}
		for _, name := range names {
			outdated, err := db.outdatedIndexes(tx, name)
			if err != nil {
				if !upgradeLeavesAlone(err) {
					return err
				}
				settled = false
				continue
			}
			for _, info := range outdated {
				todo = append(todo, upgradeWork{name, info.Name})
			}
		}
		return nil
	})
	if err != nil {
		if upgradeLeavesAlone(err) {
			return nil
		}
		return err
	}
	if stamped {
		return nil
	}
	for i, w := range todo {
		if err = ctx.Err(); err != nil {
			return err
		}
		if testHookUpgradeStep != nil {
			testHookUpgradeStep(db, "rebuild", w.coll, w.index)
		}
		var (
			rebuildErr error
			rebuilt    bool
		)
		err = db.doWriteTx(ctx, func(tx *btree.WriteTx) error {
			if tx.SnapshotSchemaCookie() != cookie {
				settled = false
			}
			rebuildErr = db.rebuildOutdatedIndex(tx, w.coll, w.index)
			rebuilt = rebuildErr == nil && tx.SchemaChanged()
			return rebuildErr
		})
		if err != nil && rebuildDefeatedByContent(rebuildErr) {
			if testHookUpgradeStep != nil {
				testHookUpgradeStep(db, "quarantine", w.coll, w.index)
			}
			err = db.doWriteTx(ctx, func(tx *btree.WriteTx) error {
				return db.quarantineOutdatedIndex(tx, w.coll, w.index)
			})
		}
		switch {
		case err == nil:
			if rebuilt {
				cookie++
			}
		case upgradeLeavesAlone(err):
			settled = false
		case isBusyErr(err):
			if db.upgradeDoneNow(ctx, todo[i:]) {
				return nil
			}
			return err
		default:
			return err
		}
	}
	if !settled {
		return nil
	}
	// Best effort: without the record the next Open walks again.
	_ = db.doWriteTx(ctx, func(tx *btree.WriteTx) error {
		if tx.SnapshotSchemaCookie() != cookie {
			return nil
		}
		return db.writeFormatSettled(tx, cookie)
	})
	return nil
}

// upgradeWork names one index the open-time upgrade has to rebuild.
type upgradeWork struct{ coll, index string }

// testHookUpgradeStep, when set, runs in upgradeIndexFormats before the
// write transaction of each step: "rebuild" before an index's rebuild,
// "quarantine" between a rebuild the content defeated and the transaction
// that marks the index. Tests only.
var testHookUpgradeStep func(db *db, step, coll, index string)

// quarantineOutdatedIndex marks an index whose rebuild the content defeated,
// if the writer's view still holds it outdated and unmarked. Between the
// rebuild's rollback and this transaction a peer may have dropped the index
// or its collection, rebuilt it after the content changed, or marked it
// itself: then there is nothing to mark.
func (db *db) quarantineOutdatedIndex(tx *btree.WriteTx, collName, indexName string) error {
	outdated, err := db.outdatedIndexes(&tx.ReadTx, collName)
	if err != nil {
		return err
	}
	for _, info := range outdated {
		if info.Name == indexName {
			return db.quarantineIndex(tx, collName, indexName)
		}
	}
	return nil
}

// upgradeLeavesAlone reports whether a failure of the open-time upgrade is
// the file's own damage, which the upgrade leaves for the operation that
// meets it to report: a page or a structure that is corrupt, or a catalog
// record that was read and does not decode.
func upgradeLeavesAlone(err error) bool {
	var undecoded *recordDecodeError
	return errors.Is(err, ErrCorrupt) || errors.As(err, &undecoded)
}

// upgradeDoneNow reports whether a fresh snapshot holds none of the given
// indexes outdated and unmarked: each was rebuilt, marked or dropped by
// another process, so the upgrade that could not take the write lock has
// nothing left to do. A current settled record answers for the whole
// catalog in one point read. Without one (it is never written for a file
// whose catalog the read pass could not read in full) each remaining index
// is asked about. A read that fails reports false.
func (db *db) upgradeDoneNow(ctx context.Context, rest []upgradeWork) (done bool) {
	_ = db.doReadTx(ctx, func(tx *btree.ReadTx) error {
		if format, at, ok, err := db.readFormatSettled(tx); err == nil && ok &&
			format == indexFormatVersion && at == tx.SnapshotSchemaCookie() {
			done = true
			return nil
		}
		var (
			coll     string
			outdated []IndexInfo
			err      error
		)
		for i, w := range rest {
			// rest is in catalog order: a collection's indexes are adjacent.
			if i == 0 || w.coll != coll {
				coll = w.coll
				if outdated, err = db.outdatedIndexes(tx, coll); err != nil {
					return nil
				}
			}
			for _, info := range outdated {
				if info.Name == w.index {
					return nil
				}
			}
		}
		done = true
		return nil
	})
	return done
}

// rebuildOutdatedIndex rebuilds one range index through the write tx if the
// catalog, read through the writer's view, still holds it outdated (see
// upgradeIndexFormats). The collection handle it builds is private to the
// rebuild: nothing is published.
func (db *db) rebuildOutdatedIndex(tx *btree.WriteTx, collName, indexName string) error {
	outdated, err := db.outdatedIndexes(&tx.ReadTx, collName)
	if err != nil {
		return err
	}
	var info *IndexInfo
	for i := range outdated {
		if outdated[i].Name == indexName {
			info = &outdated[i]
		}
	}
	if info == nil {
		return nil
	}
	ns, err := tx.GetNamespace(collName)
	if err != nil {
		if errors.Is(err, btree.ErrNamespaceNotFound) {
			return nil
		}
		return err
	}
	cfg, err := db.loadCollConfig(&tx.ReadTx, collName)
	if err != nil {
		return err
	}
	c := &collection{db: db, primaryKey: cfg.PrimaryKey}
	if c.primaryKey == "" {
		c.primaryKey = "id"
	}
	return c.rebuildIndex(tx, &collSchema{name: collName, ns: ns}, *info)
}

// rebuildIndex drops the index namespace and builds it again from the
// collection's documents under the current format, restamping the catalog
// record.
func (c *collection) rebuildIndex(tx *btree.WriteTx, s *collSchema, info IndexInfo) (err error) {
	tx.MarkSchemaChanged()
	if err = tx.DeleteNamespace(indexNsName(s.name, info.Name)); err != nil && !errors.Is(err, btree.ErrNamespaceNotFound) {
		return err
	}
	if err = c.db.stampIndexFormat(tx, s.name, info.Name); err != nil {
		return err
	}
	_, err = c.buildRangeIndex(tx, s, info)
	return err
}
