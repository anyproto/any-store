package anystore

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log"
	"math"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-store/v2/internal/btree"
	"github.com/anyproto/any-store/v2/internal/durability"
	"github.com/anyproto/any-store/v2/internal/durability/sentinel"
	"github.com/anyproto/any-store/v2/internal/qplanner"
	"github.com/anyproto/any-store/v2/syncpool"
)

const systemNamespace = "_system"

// DB represents a document-oriented database.
type DB interface {
	// CreateCollection creates a new collection with the specified name.
	// Returns the created Collection or an error if the collection already exists.
	// Possible errors:
	// - ErrCollectionExists: if the collection already exists.
	CreateCollection(ctx context.Context, collectionName string, opts ...CollectionOptions) (Collection, error)

	// OpenCollection opens an existing collection with the specified name.
	// With a transaction in ctx the collection is looked up in that
	// transaction's view.
	// Returns the opened Collection or an error if the collection does not exist.
	// Possible errors:
	// - ErrCollectionNotFound: if the collection does not exist.
	// - ErrCollectionClosedDuringOpen: the collection was there, but the
	//   handle each attempt found was closed before it could be returned,
	//   as by concurrent Close() calls. It does not match
	//   ErrCollectionNotFound; open again.
	OpenCollection(ctx context.Context, collectionName string) (Collection, error)

	// Collection is a convenience method to get or create a collection.
	// It first attempts to open the collection, and if it does not exist, it creates the collection.
	// Returns the Collection or an error if there is an issue creating or opening the collection.
	// Possible errors:
	// - ErrCollectionClosedDuringOpen: as for OpenCollection; nothing was
	//   created. Open again.
	Collection(ctx context.Context, collectionName string, opts ...CollectionOptions) (Collection, error)

	// GetCollectionNames returns a list of all collection names in the database.
	// Returns a slice of collection names or an error if there is an issue retrieving the names.
	GetCollectionNames(ctx context.Context) ([]string, error)

	// Stats returns the size of the database, how many of its pages are free,
	// which a Vacuum gives back, and how many collections and indexes it has.
	// With an error all of it is zero.
	Stats(ctx context.Context) (DBStats, error)

	// QuickCheck performs a quick integrity check. If result not ok returns error.
	QuickCheck(ctx context.Context) (err error)

	// IntegrityCheck runs the full structural btree integrity check:
	// reachable-page coverage, orphan detection, freelist consistency,
	// overflow-chain validation, key ordering, and master-page consistency.
	// Returns nil if the database is structurally consistent, or an error
	// aggregating up to 100 issues found, one per line of its text. More
	// expensive than QuickCheck — intended for stress tests and offline
	// diagnostics, not normal opens. One kind of damage passes, as in SQLite: a page
	// that has a sound header and has lost all of its entries. A read that meets
	// it returns ErrCorrupt.
	//
	// The check reads one snapshot: that of the read transaction ctx
	// carries, which it uses without waiting for a reader slot, or else that
	// of a read transaction of its own, whose wait for a slot ends with ctx.
	// A write transaction that ctx carries is not checked: the check reads
	// the committed state, in a read transaction of its own, which does not
	// wait for a reader slot: with every slot held (one may be the caller's
	// own) the check returns an error matching ErrBusy at once. The walk of
	// the btree does not consult ctx: a ctx that ends while it runs ends the
	// check after it, with ctx's error.
	//
	// The error matches ErrCorrupt when the check found damage: a broken
	// structure, a page that fails its checksum or authentication, or a
	// collection in the catalog that has no data. With
	// Config.ContinueOnIntegrityError on, checksums are not verified: a page
	// that fails its checksum is found only when what it holds breaks the
	// structure (Config.OnIntegrityError is still called for it). It does not match
	// ErrCorrupt when the check could not run or could not read: a closed
	// database (ErrDBIsClosed), a cancelled ctx, a busy error (ErrBusy), or a report
	// that lists a page that failed to read with an I/O error or a short
	// read of the write-ahead log (ErrWALShortRead). Such a report matches
	// that error, and what else it lists is inconclusive (the pages below
	// an unread page are listed as never used): run the check again, for
	// ErrWALShortRead once every handle has closed the file.
	IntegrityCheck(ctx context.Context) (err error)

	// Flush perform checkpoint on the btree database
	// When waitIdleDuration > 0, wait for waitIdleTime since the last write tx got released
	Flush(ctx context.Context, waitIdleDuration time.Duration, mode FlushMode) error

	// Backup copies the database into the database file at path, which is
	// created if it does not exist and replaced, as one transaction, if it
	// does. The copy is one committed state of the source; commits made
	// while it runs, by this process or another, do not break that.
	//
	// The copy advances between this process's write transactions. If one is
	// open, or no reader slot is free, for longer than the busy timeout,
	// Backup returns an error that matches ErrBusy, and can be called again.
	// A ctx that carries a write transaction of this database returns it at
	// once: the backup would wait for the caller. Two backups in opposite
	// directions between the same two databases are busy for each other
	// until one has ended.
	//
	// The ctx is consulted between the batches of the copy, not inside one.
	// A batch begins a transaction on the source and, the first time, on the
	// destination, each with the ordinary waits behind another process: up
	// to the busy timeout for a lock, and up to about ten seconds for each
	// attempt that finds the shared index being written. Backup can
	// therefore return later than the busy timeout after it last copied;
	// the bound is worked out in docs/btree/NOTES.md, "How Long A Backup Can
	// Wait".
	//
	// The copy is a database of the source's kind: checksummed, encrypted
	// with the same passphrase or key, or plain when the source is
	// plain. An in-memory database has no checksums, so its copy is plain,
	// or encrypted when it was opened with Encryption. An encrypted copy
	// keeps the KDF salt of the file at path, or draws one when it creates
	// the file, so a new copy of a passphrase database has a key of its
	// own. A file at path that already holds a database of another kind is
	// not replaced: Backup returns an error and leaves its content as it
	// was. The error matches ErrBackupIntegrityModeMismatch for a database
	// whose pages are sealed another way (plain, checksummed, encrypted),
	// ErrBackupFormatMismatch for one of another schema format, and, for one
	// whose encryption does not fit the source's, ErrEncryptionKeyRequired,
	// ErrNotEncrypted or ErrWrongKey.
	//
	// Backup returns the destination's errors as well as the source's: a
	// file at path that is damaged can give an error that matches
	// ErrCorrupt while this database is sound. Rule that out before
	// discarding this database. A file at path encrypted with another key
	// is ErrWrongKey, as at Open, and one that is renamed or removed while
	// Backup opens it ErrDatabaseMoved.
	//
	// Backup never removes the file at path. A rollback before commit leaves
	// an existing destination as it was and a new destination empty. The
	// copy commits in one step. Subsequent bookkeeping errors leave that
	// transaction committed. An I/O error committing or closing the
	// destination can leave the persistence of the copy uncertain.
	Backup(ctx context.Context, path string) (err error)

	// Vacuum writes the database anew without its free pages, one
	// collection or index after the other, so that its file can get smaller:
	// SQLite's VACUUM. With long keys, in ids or indexes, the new one can have
	// a few free pages, or be larger; with thousands of collections it can be a
	// few pages larger. The file keeps its format; CopyToLatestFormat writes a
	// copy in the latest one. The package never calls Vacuum by itself.
	//
	// After an error, or a crash before the commit, the database is as it
	// was. Only after an I/O error of the commit can the next Open find the
	// new one, with the same documents.
	//
	// It is one write transaction. Writers wait until it is done, seconds for
	// a large database: those of this process until their ctx ends, those of
	// another process for 5 seconds, then they get ErrBusy. Vacuum waits in
	// the same way for a write transaction that is open when it is called. If
	// the caller holds that one itself, it waits until ctx ends, or for ever.
	// Readers go on.
	//
	// Open collections, iterators and read transactions stay usable.
	// GetIndexes can list the indexes in another order afterwards, and a query
	// its rows where its sort leaves the order open.
	//
	// The file gets smaller at a checkpoint, not before:
	// Flush(ctx, 0, FlushModeCheckpointTruncate) runs one at once, empties
	// the WAL too and returns the error if it fails. The README, "Reclaiming
	// space", says when one runs without that, and how much disk space and
	// memory the vacuum needs.
	//
	// In a database with checksums or encryption every page is verified
	// before it is copied, whatever Config.ContinueOnIntegrityError says.
	// Damage ends the call with an error that matches ErrCorrupt; the README,
	// "Integrity", says how to save the documents then. Damage that breaks no
	// checksum is copied as it is, and IntegrityCheck may not find it
	// afterwards: check a database in doubt before.
	//
	// A ctx that carries a transaction is refused with ErrTxInContext. The
	// end of ctx or Close ends the call soon, unless it has reached its
	// commit.
	Vacuum(ctx context.Context) error

	// VacuumInto writes a copy of the database without its free pages into a
	// new file at path: SQLite's VACUUM INTO. The copy is one committed state
	// of the database, which is only read: writers go on while the call runs,
	// and what they commit is not in the copy. It is a database of the same
	// kind and format, with the same encryption, and opens with the same
	// Config; Backup says more of that. An in-memory database gets a file too,
	// which opens without Config.InMemory. The pages are laid out and
	// verified, and queries planned on them, as after Vacuum. When to take
	// Backup or CopyToLatestFormat instead is in the README, "Reclaiming
	// space".
	//
	// Nothing is replaced: whatever is at path is refused with
	// ErrDestinationExists, unless it is an empty file, or what is left of a
	// copy or a database whose creation did not end. A link is refused whatever
	// it leads to. path+"-wal", path+"-wal-shm" and path+"-journal" belong to the
	// file at path: without a database there, what is under these names is
	// discarded, another database too. Only a symbolic link to nothing at
	// path+"-journal" makes the call fail, until it is removed. So let nothing
	// else create files under the name of path while the call runs.
	//
	// Refused with ErrDestinationExists is also a path that is the name of a
	// file another database keeps beside its own: "a-wal", "a-wal-shm",
	// "a.lock" or "a-journal", in any case of letters, while there is an "a".
	// So is the reverse, "a" for a copy of the database at "a-wal". This
	// database counts as being at the name it was opened by and at the one its
	// file has now, and another name of its file, its WAL or its wal-index is
	// refused too. Nothing is made or changed then.
	//
	// The call holds one read transaction until it ends. No checkpoint passes
	// its snapshot until then, and the WAL can grow; a Flush that truncates it
	// waits, and can end in ErrBusy, as beside any long reader. The copy is
	// written into the file at path itself, so it needs its own size on the
	// disk, and it takes up to two page caches (Config.CacheSize) of memory.
	//
	// When it returns nil, path alone is the complete copy, closed, and synced
	// whatever Config.CommitSync says. Where the directory of path cannot be
	// synced, because its file system has no such sync or because it cannot be
	// opened, as when this process may not read it, it is up to the file system
	// whether the copy survives a power loss soon after.
	//
	// After an error there is no copy, and nothing to remove: if the call has
	// made the file, it is empty, and the next call takes it. There are two
	// exceptions. A process that is killed, files that cannot be written any
	// more, or a journal that cannot be deleted leave path+"-journal" beside a
	// part of the copy or an empty file. The next call, or an Open of path, then
	// empties the file at path, also when you have put another database there:
	// remove path+"-journal" before you do that. And when the call failed at its
	// last step and the file could not be emptied, the complete copy is there: a
	// power loss can still empty it, and the next call refuses it. After a failure
	// at that step, the sync of the directory, a power loss can also bring back
	// the path+"-journal" that the call has deleted.
	//
	// An Open of path by another process, or its VacuumInto, waits while the
	// copy is written, for the busy timeout at the most, and ends in ErrBusy
	// then. Where a database is used by one process only, both end in
	// ErrDBOpenInOtherProcess at once. In this process both end in
	// ErrDBAlreadyOpen at once. An Open that has waited ends in ErrDatabaseMoved
	// when the copy has been renamed or removed by then.
	//
	// An error that matches ErrCorrupt means damage of this database, never of
	// the copy. ErrBusy is returned when the read transaction cannot begin, and
	// when another process has the file at path locked. The end of ctx or Close
	// ends the call soon, unless it has written all pages, or waits for such a
	// lock. Close waits for it until then.
	VacuumInto(ctx context.Context, path string) error

	// ReadTx starts a new read-only transaction.
	// Returns a ReadTx or an error if there is an issue starting the transaction.
	ReadTx(ctx context.Context) (ReadTx, error)

	// WriteTx starts a new read-write transaction.
	// Returns a WriteTx or an error if there is an issue starting the transaction.
	WriteTx(ctx context.Context) (WriteTx, error)

	// Close closes the database connection.
	// Returns an error if there is an issue closing the connection.
	//
	// Close waits, with no timeout and no context to end the wait, for
	// every read transaction of this DB to end. A ReadTx ends with its Commit. An Iterator opened with a
	// context that carries no transaction can hold a read transaction of
	// its own until its Close. An Iterator opened inside a transaction
	// holds none, and ends with that transaction. A read transaction that
	// is never ended makes Close block forever, and Close called by the
	// goroutine that still holds one deadlocks on itself (a
	// `defer it.Close()` that runs after `db.Close()`, or a return out of
	// an iteration loop into it). While Close waits the database is
	// already closing: an operation on a collection fails with
	// ErrDBIsClosed, inside an open transaction too. An open iterator's
	// Next and Doc go on until it is closed. A call on the DB itself
	// through an open read transaction may go on too (GetCollectionNames
	// does) or fail with ErrDBIsClosed.
	//
	// Close does not wait for a write transaction to end. It waits for the
	// one step of storage work the transaction is in, however long that
	// step is (a count walks its whole tree; a Vacuum ends soon), and then
	// rolls the transaction back: what it wrote is discarded, an operation
	// that was running ends with ErrDBIsClosed unless it was already in or
	// past its last step, every later one fails with ErrDBIsClosed and so does
	// an iterator opened in the transaction that reads through it, its Commit
	// fails with ErrDBIsClosed and its Rollback returns nil; the Rollback
	// of a WriteTx opened inside it returns ErrDBIsClosed. A Commit that
	// runs while Close does may commit the transaction or fail with
	// ErrDBIsClosed. On a file-backed DB with Durability.Sentinel enabled,
	// if the commit enters publication first, Close waits for it to report
	// the write to the sentinel tracker. If Close wins, the commit rolls back.
	//
	// Close must not be called from code that runs inside a step of storage
	// work, on the goroutine doing that step: it would wait for itself.
	// That is Config.OnIntegrityError, the methods of a custom VFS, and the
	// methods of a context passed to an operation. A query.Modifier runs
	// between two steps and may call it.
	//
	// A second Close returns ErrDBIsClosed.
	Close() error

	// IntegrityMode reports the page-level integrity mode of this database
	// (none / checksum / AEAD).
	IntegrityMode() IntegrityMode

	// VerifyIntegrity walks every page and verifies its per-page integrity
	// tag (XXH3-128 trailer for cksum mode, AEAD auth tag for encrypted mode).
	// Plain and in-memory DBs return IntegrityNone with zero pages scanned.
	// Mismatches and pages that cannot be read are returned in
	// IntegrityReport.Errors; the function errors when the sweep cannot
	// start, cannot establish the page count, or is cancelled.
	VerifyIntegrity(ctx context.Context) (IntegrityReport, error)
}

// DBStats represents the statistics of the database. A size that an int does not
// hold, of 2 GiB and more in a 32-bit process, is the largest int.
type DBStats struct {
	// CollectionsCount is the total number of collections in the database.
	CollectionsCount int

	// IndexesCount is the total number of indexes across all collections in the database.
	IndexesCount int

	// TotalSizeBytes is the size of the database file, 0 for an in-memory
	// database. The WAL is not part of it: while commits are in the WAL only
	// it can be smaller than the data, and it stays as it was after pages
	// have gone, until a checkpoint cuts the file.
	TotalSizeBytes int

	// DataSizeBytes is the size of the pages in use, in the database file or
	// the WAL, without the free ones: (PageCount - FreePageCount) * PageSize.
	DataSizeBytes int

	// PageCount is the number of pages of the database, FreePageCount how
	// many of them are free: deletes and drops leave these, later writes use
	// them, and until then they are part of the file. In a transaction both
	// are those of its view.
	PageCount, FreePageCount int
	// PageSize is the size of a page in bytes.
	PageSize int

	DirtyOnOpen             bool          // indicates we have sentinel file on open
	DirtyQuickCheckDuration time.Duration // time spent in quickcheck if dirty
}

// Open opens a database at the specified path with the given configuration.
// The config parameter can be nil for default settings.
// Returns a DB instance or an error.
//
// The path is resolved to a full name once, when the database is opened
// (btree.FullPathname), and the database file, its WAL and its sentinel file
// are named from it. On Unix a relative path is joined to the working
// directory, on Windows the name is GetFullPathNameW's, and on js/wasm and
// wasip1 it is the path as given.
//
// When the file is renamed or removed while Open waits for it, or runs, the
// error is ErrDatabaseMoved.
func Open(ctx context.Context, path string, config *Config) (DB, error) {
	ds, err := open(ctx, path, config, 0)
	if err != nil {
		return nil, err
	}
	return ds, nil
}

// open is Open with the schema format a file it creates gets: 0 for the
// default, or a format the btree writes (btree.Options.SchemaFormat). An
// existing file keeps its own. Every busy error it returns matches ErrBusy:
// the btree's busy errors (a peer's recovery, a snapshot a peer's commit
// overtook) are kinds of it, as SQLITE_BUSY_RECOVERY and
// SQLITE_BUSY_SNAPSHOT are of SQLITE_BUSY. Every version refusal matches
// ErrIncompatibleVersion, also one met after btree.Open has returned.
func open(ctx context.Context, path string, config *Config, createFormat uint32) (_ *db, err error) {
	defer func() { err = busyErr(versionErr(err)) }()
	if config == nil {
		config = &Config{}
	}
	if err := config.validate(); err != nil {
		return nil, err
	}
	config.setDefaults()

	// One name for the database file, its WAL and its sentinel file, as
	// SQLite resolves the name once and opens every file by it
	// (pager.c:4792, pager.c:4929, pager.c:4948).
	if !config.InMemory {
		if path, err = btree.FullPathname(path); err != nil {
			return nil, fmt.Errorf("cannot resolve the database path: %w", err)
		}
	}

	sPool := syncpool.NewSyncPool(config.SyncPoolElementMaxSize)

	ds := &db{
		instanceId:        anyenc.NewObjectID().Hex(),
		config:            config,
		syncPool:          sPool,
		openedCollections: make(map[string]Collection),
		byIdentity:        make(map[string]*collection),
	}
	// The open's cleanup is armed until it returns the handle, not only on
	// its error returns: a panic out of it (Config.OnIntegrityError is the
	// caller's code, and the open's reads call it, in the write begin of
	// init and in the quick check of a dirty open) would otherwise leave the
	// file held by this process, and a caller that recovers would get
	// ErrDBAlreadyOpen from every later Open of it. Closing a btree handle
	// an error return closed already does nothing.
	opened := false
	defer func() {
		if opened || ds.btreeDB == nil {
			return
		}
		if ds.recoveryController != nil {
			_ = ds.recoveryController.Stop()
		}
		_ = ds.btreeDB.Close()
	}()

	var quickCheckNeeded bool
	ds.recoveryController, quickCheckNeeded = ds.createRecoveryController(ctx, path)

	cacheSize, readConcurrency := config.cacheSizes()
	// The btree keeps a copy of the caller's passphrase and key, which the
	// caller may clear once Open returns: Backup opens its destination with
	// them (BackupDestinationOptions), and a cleared buffer would encrypt
	// the copy with another key. nil stays nil, and an empty passphrase
	// stays empty.
	passphrase := bytes.Clone(config.Encryption.Passphrase)
	key := bytes.Clone(config.Encryption.Key)

	// Page-level integrity is on by default for non-encrypted databases.
	// XXH3-128 trailer per page costs <1% on writes and is invisible on
	// reads. Encrypted databases get stronger integrity from the
	// cipher's AEAD tag, so the cksum codec is skipped there. File-state
	// is authoritative on reopen — existing plain DBs stay plain
	// regardless of this default.
	opts := btree.Options{
		PageSize:                 4096,
		CacheSize:                cacheSize,
		MaxReaders:               readConcurrency,
		InProcess:                false,
		NoCommitSync:             !config.CommitSync,
		InMemory:                 config.InMemory,
		DisableAutoCheckpoint:    config.DisableAutoCheckpoint,
		DisableCheckpointOnClose: config.DisableCheckpointOnClose,
		AutoCheckpointAfter:      config.AutoCheckpointAfter,
		UsePageSlab:              config.UseGlobalPageBuffer,
		Passphrase:               passphrase,
		Key:                      key,
		KDFIterations:            config.Encryption.KDFIterations,
		CipherType:               config.Encryption.CipherType,
		MmapSize:                 config.MmapSize,
		Checksum:                 !config.Encryption.Enabled() && !config.InMemory,
		SchemaFormat:             createFormat,
	}
	if cb := config.OnIntegrityError; cb != nil {
		// Determine the kind discriminator at Open time. The actual codec
		// won't have been installed yet, so we compute mode from config:
		// encrypted → AEAD, otherwise → checksum (the cksum codec is the
		// only non-AEAD codec we install). InMemory has no on-disk codec.
		kind := IntegrityChecksumMismatch
		if config.Encryption.Enabled() {
			kind = IntegrityAEADAuthFail
		}
		opts.OnIntegrityError = func(pgno uint32, inner error) {
			cb(IntegrityError{PageNo: pgno, Kind: kind, Inner: inner})
		}
	}

	if testHookBeforeBtreeOpen != nil {
		testHookBeforeBtreeOpen()
	}
	if ds.btreeDB, err = btree.Open(path, opts); err != nil {
		return nil, openErr(err)
	}
	if testHookAfterBtreeOpen != nil {
		testHookAfterBtreeOpen(ds.btreeDB)
	}
	// ContinueOnIntegrityError only applies to checksum mode. AEAD mode
	// ignores it by design (disabling AEAD verification would return
	// unauthenticated plaintext); plain mode has nothing to verify.
	if config.ContinueOnIntegrityError {
		if c := ds.btreeDB.CksumCodec(); c != nil {
			c.SetVerify(false)
		}
	}
	cookie := ds.btreeDB.LocalSchemaCookie()
	ds.epoch.Store(&schemaEpoch{gen: 1, start: cookie, known: cookie})

	if err = ds.init(ctx); err != nil {
		_ = ds.recoveryController.Stop()
		_ = ds.btreeDB.Close()
		// init resolves the catalog's root, which the quick check of a
		// dirty open then reads: damage init meets there is what the
		// check would have met, and the open reports it as the check's.
		if quickCheckNeeded && errors.Is(err, ErrCorrupt) {
			return nil, fmt.Errorf("%w: %w", ErrQuickCheckFailed, err)
		}
		return nil, err
	}

	// Run QuickCheck if database was dirty
	if quickCheckNeeded {
		ds.dirtyOnOpen = true
		start := time.Now()
		quickCheckCtx, cancel := context.WithTimeout(ctx, 5*time.Minute)
		defer cancel()
		err := ds.QuickCheck(quickCheckCtx)
		if err == nil {
			// The read does not consult the ctx once it has begun: a check
			// that ended after its ctx did (cancelled, or past its five
			// minutes) did not finish in time, and does not mark the
			// database clean.
			err = quickCheckCtx.Err()
		}
		if err != nil {
			if ds.recoveryController != nil {
				_ = ds.recoveryController.Stop()
			}
			_ = ds.btreeDB.Close()
			// Only a check that met damage is ErrQuickCheckFailed, and so
			// ErrCorrupt. One that did not finish (a cancelled ctx, its
			// own time limit, a busy lock, an I/O error) says nothing
			// about the file, and returns that error; the sentinel
			// stays, so the next open checks again.
			if errors.Is(err, ErrCorrupt) {
				return nil, fmt.Errorf("%w: %w", ErrQuickCheckFailed, err)
			}
			return nil, fmt.Errorf("any-store: quick check on db open did not complete: %w", busyErr(err))
		}
		ds.dirtyQuickCheckDuration = time.Since(start)
		if ds.recoveryController != nil {
			ds.recoveryController.MarkCleanAfterCheck()
		}
	}

	// Start recovery controller after initialization
	if ds.recoveryController != nil {
		if err = ds.recoveryController.Start(); err != nil {
			_ = ds.btreeDB.Close()
			return nil, err
		}
	}

	// Bring range indexes older releases built up to the current format
	// before any handle exists (see upgradeIndexFormats); a settled file
	// skips the catalog walk. Runs with the recovery controller started: its
	// writes arm the dirty sentinel like any other. What fails here is
	// what says nothing about the file: a ctx that ended, a busy database,
	// a read or a write that failed.
	if err = ds.upgradeIndexFormats(ctx); err != nil {
		if ds.recoveryController != nil {
			_ = ds.recoveryController.Stop()
		}
		_ = ds.closeBtree()
		return nil, err
	}

	opened = true
	return ds, nil
}

type db struct {
	instanceId string

	config *Config

	btreeDB            *btree.DB
	systemNS           *btree.Namespace
	recoveryController *durability.Controller

	// A publishing commit reports its write before Close stops tracking.
	// Even a handle with the default close policy can leave the WAL to a peer.
	commitBeforeClose *sync.Mutex

	syncPool *syncpool.SyncPool

	// schemaGate serializes the end of a schema-changing commit against the
	// next write tx. btree WriteTx.Commit releases the global write lock
	// before it returns, and only then does the commit withdraw the cookie
	// it announced (observeCookie) when it published nothing, or discard
	// the schema log it did not publish: a writer beginning in that gap
	// would take another process's commit at the announced cookie for this
	// one's, or race the discard on the handles' marks. A tx that announced
	// or logged holds the gate across btree Commit + that; newWriteTx
	// passes through it once after acquiring the write lock. A tx whose log
	// is empty — no schema change, no modifier run (runModifier pins) —
	// skips it.
	// The rollback and savepoint paths need no gate: they discard the log
	// while the btree write lock is still held.
	schemaGate sync.Mutex

	// txPool holds the pooled state of this db's transactions (commonTx):
	// per db, so that a state's db never changes and a handle reads it
	// unsynchronized (usable).
	txPool sync.Pool

	openedCollections map[string]Collection
	// byIdentity holds the registered handles by the collection they stand
	// for (collection.identity): one collection has one handle, whatever
	// names transactions at different snapshots know it by — the one of an
	// older snapshot, or the one the open write tx just gave it. Under mu,
	// like openedCollections.
	byIdentity map[string]*collection

	// epoch is what this process knows of the schema cookie's history, and
	// ownCookie the cookie a commit of this process is producing right now
	// (flag in the high half); see schemaEpoch and observeCookie. settling
	// is that cookie (flag likewise) from the commit's first change to a
	// handle until the epoch is past it (commonTx.schemaCommitted); see
	// sinceNow.
	epoch     atomic.Pointer[schemaEpoch]
	ownCookie atomic.Uint64
	settling  atomic.Uint64
	// sketchDirty and ftsDirty list the collections whose writer state the
	// end of a transaction has to visit: an index whose live sketch may hold
	// unpersisted deltas (index.sketchModified), and buffered full-text
	// postings (ftsIndex.pending). A collection joins when that state is
	// created, so begin, commit, rollback and savepoints visit only what was
	// written — the analog of SQLite's db->aVTrans, the virtual tables that
	// joined the transaction (vtab.c).
	//
	// ftsDirty is emptied at transaction end, as aVTrans is: a flush inside
	// the transaction leaves a collection listed, because a savepoint open
	// over the flush may still bring its buffer back (ftsPending.flushed),
	// and the savepoints of the transaction go on marking the buffers of
	// the listed collections (ftsSavepointOpened).
	//
	// sketchDirty is a superset: a commit persists the listed collections
	// and removes none; a collection leaves at the next write-tx begin,
	// which also rebases what a rollback left. SQLite drops such state at
	// rollback; here the committed sketch bytes are readable only once the
	// btree rollback has released the write lock.
	//
	// Writer-owned, no mutex: every access holds the btree write lock, or
	// schemaGate while a failed commit discards its log (newWriteTx passes
	// the gate before reading them). Nothing touches them after a btree
	// commit succeeded. A closed collection stays listed: postings buffered
	// before a Close() in mid-tx still flush at commit (guarded by
	// TestFtsPendingSurvivesCollectionCloseMidTx).
	sketchDirty []*collection
	ftsDirty    []*collection
	// ftsFlushErr is the error of a full-text flush whose undo failed
	// (flushFtsPendingAtomic): the B-tree may hold part of the buffers, so
	// every later flush of the write transaction, its commit included,
	// fails with it. Also errFtsPendingLost. Writer state, cleared as a
	// write transaction begins.
	ftsFlushErr error
	// ftsUsed: the open write transaction has buffered full-text postings
	// at some point (collection.markFtsDirty), whatever db.ftsDirty lists
	// now — a rollback can empty the list. Writer state, cleared with
	// ftsFlushErr.
	ftsUsed bool

	closed atomic.Bool

	dirtyOnOpen             bool
	dirtyQuickCheckDuration time.Duration
	mu                      sync.Mutex
}

func collKey(name string) []byte {
	return []byte("coll:" + name)
}

// catalogIDLen is the length of a token of newCatalogID.
const catalogIDLen = 8

// newCatalogID returns a fresh identity token stored as the coll: record
// value and cached on the handle at init. It distinguishes a recreated
// same-named collection from the one a cached handle was opened against —
// the data-namespace root page is unreliable for that (an immediate
// drop+recreate typically gets the same root back from the freelist, and a
// vacuum moves the root of a collection that stays).
// renameCollection moves the value verbatim, so identity survives a rename.
// Every release from v2.0.0 on writes one of this length; a collection with
// another is refused (loadSchema).
func newCatalogID() []byte {
	id := make([]byte, catalogIDLen)
	_, _ = rand.Read(id) // crypto/rand never fails on supported platforms
	return id
}

func collConfigKey(name string) []byte {
	return []byte("collcfg:" + name)
}

type collConfig struct {
	Compression Compression
	PrimaryKey  string
}

func indexKey(collName, indexName string) []byte {
	return []byte("idx:" + collName + ":" + indexName)
}

func sketchKey(collName, indexName string) []byte {
	return []byte("stat_data:" + collName + ":" + indexName)
}

// sketchCompressedFormat is the schema format from which the stat_data rows
// of a file hold sketches in the compressed encoding. A file of an earlier
// format keeps the V2 encoding: the releases that open it read any other
// bytes as legacy bucket counts.
const sketchCompressedFormat = 6

// marshalSketch encodes sk into dst the way this file stores it. The encoding
// is chosen where a row is saved and nowhere else: a load reads either, and
// in memory a sketch is plain counters.
func (db *db) marshalSketch(sk *qplanner.IndexSketch, dst []byte) []byte {
	if db.btreeDB.SchemaFormat() >= sketchCompressedFormat {
		return sk.MarshalCompressed(dst)
	}
	return sk.MarshalBinary(dst)
}

// multikeyKey is the system-namespace key of an index's sticky multikey flag.
// Unlike the advisory sketch, this record is ANSWER-DETERMINING: it gates
// whether the planner may seek with tight (intersected) bounds, which silently
// drops docs if the index actually holds fan-out entries. It therefore lives
// in its own record (never inside the sketch blob), is written transactionally
// with the entries it describes, and defaults to "assume multikey" when
// absent (files created before the flag existed).
//
// Keyed by the index NAMESPACE name, unique among live namespaces.
// renameCollection re-keys this record in the SAME tx that renames the
// namespace itself, so key and namespace can never diverge — a rollback
// reverts both together, and because the re-key moves (delete+put) rather
// than copies, a rename cycle can never resurrect a stale record.
// createIndex overwrites the record for the namespace it just created, so
// even an orphan left by an incomplete cleanup can never be adopted by a new
// index.
func multikeyKey(nsName string) []byte {
	return []byte("idx_mk:" + nsName)
}

// multikeyKey record values. One byte: scalar-so-far (written at index
// creation, before backfill) or multikey (flipped by the first fan-out write,
// one-way — deletes never clear it because older snapshots may still hold the
// fanned-out entries; drop+recreate is the reset).
var (
	mkValScalar   = []byte{1}
	mkValMultiKey = []byte{2}
)

func indexKeyPrefix(collName string) string {
	return "idx:" + collName + ":"
}

// validateCollectionName rejects names that collide with the system namespace
// or a reserved namespace family — the collection's data namespace IS the raw
// name, so a name like "ix:x:y" could alias a derived index namespace.
//
// ":" inside a name is allowed: every catalog key family is prefixed
// ("coll:", "collcfg:", "idx:", "stat_data:", "idx_mk:"; "idx_format" is a
// single record) so families can't cross-collide. Within a family one key can
// stand for two pairs: collection "A:b" index "c" and collection "A" index
// "b:c" both derive idx:A:b:c and ix:A:b:c. Creating the second of the two
// finds the first one's catalog record, which stores the first one's index
// name: registerIndex refuses it with ErrNamespaceExists, for
// CreateIndex and EnsureIndex alike and whatever the definition, since the
// record's index is the other collection's. The scan of collection "A"'s
// prefix "idx:A:" also meets the records of "A:b"; getIndexInfos takes a
// record only under the key its own name derives, and it is the one reader
// of that prefix: Drop and Rename delete and move the records of the indexes
// it lists, by their derived keys. A rename is the other way to arrive at
// such a pair, and renameCollection refuses the new name the same way
// registerIndex does. Rejecting ":" would also strand pre-validation
// files whose collection names legally contain it.
// maxNameLen caps collection and index names. Derived namespace names embed
// both plus a family prefix/suffix (widest: fts "ftx:"+coll+":"+index+":vocab",
// +11 bytes), and a master-table cell must keep its 4-byte root value within
// maxLocalPayload(4096) = 1002, i.e. len(coll)+len(index) <= 987. 255 each
// leaves ample margin and matches common identifier limits.
const maxNameLen = 255

func validateCollectionName(name string) error {
	if name == "" {
		return fmt.Errorf("%w: name must not be empty", ErrInvalidCollectionName)
	}
	if len(name) > maxNameLen {
		return fmt.Errorf("%w: name exceeds %d bytes", ErrInvalidCollectionName, maxNameLen)
	}
	if name == systemNamespace {
		return fmt.Errorf("%w: %q is reserved", ErrInvalidCollectionName, name)
	}
	for _, prefix := range []string{"ix:", "ftx:", "vix:"} {
		if strings.HasPrefix(name, prefix) {
			return fmt.Errorf("%w: prefix %q is reserved for index namespaces", ErrInvalidCollectionName, prefix)
		}
	}
	return nil
}

// validateIndexName caps the index name AFTER createName() defaulting — a long
// field list can synthesize a name past the cap just as easily as a caller can
// pass one.
func validateIndexName(name string) error {
	if len(name) > maxNameLen {
		return fmt.Errorf("%w: name exceeds %d bytes", ErrInvalidIndexName, maxNameLen)
	}
	return nil
}

// init resolves the system namespace, creating it in a database that has
// none: a new file, or one whose creator ended before its first commit.
//
// The lookup is a read: a database that has the namespace is opened without
// a write transaction, so an open does not wait behind another process's
// write transaction (nor fail with ErrBusy when that one outlasts the busy
// timeout). A connection is opened without the write lock in SQLite too; a
// handle here needs only the namespace's root, which no commit moves, a
// vacuum's included (systemRoot).
//
// Only when the read finds none does init take a write transaction, and it
// looks again inside it: another process that opened the same new file may
// have created the namespace in between, and the lookup under the write lock
// sees that commit.
//
// The read goes through ctx like every operation on the database: a ctx
// that has ended, or that carries a transaction of another database
// (ErrTxOtherInstance), opens nothing.
func (db *db) init(ctx context.Context) error {
	var ns *btree.Namespace
	err := db.doReadTx(ctx, func(tx *btree.ReadTx) (err error) {
		ns, err = tx.GetNamespace(systemNamespace)
		return err
	})
	if err == nil {
		db.systemNS = ns
		return nil
	}
	if !errors.Is(err, btree.ErrNamespaceNotFound) {
		return err
	}
	return db.doWriteTx(ctx, func(tx *btree.WriteTx) error {
		ns, err := tx.GetNamespace(systemNamespace)
		if err != nil {
			if errors.Is(err, btree.ErrNamespaceNotFound) {
				ns, err = tx.CreateNamespace(systemNamespace)
				if err != nil {
					return err
				}
			} else {
				return err
			}
		}
		db.systemNS = ns
		return nil
	})
}

func (db *db) newWriteTx(ctx context.Context) (WriteTx, error) {
	btWtx, err := db.btreeDB.BeginWriteContext(ctx)
	if err != nil {
		return nil, err
	}

	// Pass the schema gate (see its field comment): a prior schema-changing
	// tx may still be settling its log after the write lock was released;
	// block until the registry is consistent with the catalog.
	db.schemaGate.Lock()
	db.schemaGate.Unlock() //lint:ignore SA2001 gate pass-through, not a critical section

	version := newTxVersion()
	tx := db.pooledTx()
	tx.readTx = &btWtx.ReadTx
	tx.writeTx = btWtx
	tx.modified.Store(false)
	tx.sketchTx = version
	btWtx.SetAux(tx)

	db.checkStale(&btWtx.ReadTx)
	db.resetUncommittedSketches(&btWtx.ReadTx)
	db.resetAllFtsPending()
	db.ftsFlushErr = nil
	db.ftsUsed = false

	tx.version.Store(version)
	wTx := writeTx{&txHandle{commonTx: tx, version: version}}
	wTx.ctx = context.WithValue(ctx, ctxKeyTx, wTx)
	return wTx, nil
}

// pooledTx is a transaction's state from the pool, with no savepoint and no
// iterator open on it.
func (db *db) pooledTx() *commonTx {
	tx, _ := db.txPool.Get().(*commonTx)
	if tx == nil {
		tx = &commonTx{db: db}
		tx.committed = tx.onCommitted
		return tx
	}
	clear(tx.savepoints)
	tx.savepoints = tx.savepoints[:0]
	clear(tx.iters)
	tx.iters = tx.iters[:0]
	return tx
}

func (db *db) ReadTx(ctx context.Context) (ReadTx, error) {
	btRtx, err := db.btreeDB.BeginReadContext(ctx)
	if err != nil {
		return nil, err
	}

	db.checkStale(btRtx)

	version := newTxVersion()
	tx := db.pooledTx()
	tx.readTx = btRtx
	tx.writeTx = nil
	tx.version.Store(version)
	btRtx.SetAux(tx)
	rTx := readTx{&txHandle{commonTx: tx, version: version}}
	rTx.ctx = context.WithValue(ctx, ctxKeyTx, rTx)
	return rTx, nil
}

// checkStale brings what this process keeps in memory up to the snapshot a
// transaction begins at. It runs at the start of every top-level read and
// write transaction (the analog of SQLite verifying the schema cookie in
// OP_Transaction before a statement runs).
//
// Two tiers, mirroring SQLite's sqlite3InitOne (structure) running before
// sqlite3AnalysisLoad (statistics):
//
//	STRUCTURAL (correctness): a schema cookie this process did not produce is
//	  another process's schema change. observeCookie starts a new generation
//	  for it, and that is all: which collection changed the cookie does not
//	  say, so each handle is verified against the catalog by the first
//	  transaction of the generation that uses it (collection.resolve). A
//	  stale schema is never used; nothing is read for the handles nobody
//	  touches.
//
//	STATISTICAL (advisory): a commit of another process may have moved the
//	  selectivity sketches of any collection. The btree counts such commits
//	  as it finds them, in whatever transaction of this process begins first
//	  after one (btree.ReadTx.ChangeEpoch), and each handle reloads its
//	  sketches when a transaction next plans with them or writes through it
//	  and the count has moved (collection.refreshSketches). Nothing is done
//	  for it here: a transaction that never comes this way (a point lookup, a
//	  backup step, an integrity sweep) counts the commit just the same.
//	  A stale sketch only affects which index the planner CHOOSES, never
//	  query RESULTS (the any-store analog of sqlite_stat1).
//
// Neither tier reads anything here: what a begin costs does not depend on how
// many collections are open.
func (db *db) checkStale(tx *btree.ReadTx) {
	db.observeCookie(tx)
}

// resetUncommittedSketches discards leftover, never-committed sketch deltas at
// write-tx begin. putEntries/deleteEntries mutate the live sketch in place and set
// sketchModified; a tx whose commit became visible clears that flag
// (settleSketches), but a ROLLED-BACK or FAILED tx does not — so a still-set
// sketchModified at the start of a new write tx means a prior tx incremented
// the sketch and then did not commit. Left alone, those phantom deltas would
// accumulate across rolled-back txs (and be persisted on the next commit),
// drifting the planner's cardinality estimate (advisory only — never query
// results). Here we rebase any such index's live sketch to the last committed
// on-disk state before the new tx applies its own deltas — the in-methodology
// analog of resetting to the committed snapshot at tx begin, with zero cost
// on the all-commit happy path (sketchModified is false there, so the reload
// is skipped). Write-tx only: the caller holds the btree write lock, so the
// live sketch has a single mutator. A savepoint's rollback restores the
// sketches it wrote itself (savepointTx.images).
//
// Only db.sketchDirty is visited, and this is where a collection leaves it:
// once closed, or once none of its indexes is flagged. An index whose row
// could not be read keeps its flag through the rebase, and the collection
// stays listed.
func (db *db) resetUncommittedSketches(tx *btree.ReadTx) {
	kept := db.sketchDirty[:0]
	gen := db.epoch.Load().gen
	for _, c := range db.sketchDirty {
		flagged := false
		// Only a head verified for the present is rebased: another
		// process may have redefined the index whose bytes the stale name
		// finds, and the live object is shared with the readers' versions.
		if s := c.cur(); !c.closed.Load() && s != nil && s.gen.Load() == gen {
			c.mu.Lock()
			for _, idx := range s.indexes {
				if idx.sketchModified {
					// reloadLiveSketch rebases live to the committed bytes, or
					// to an empty sketch if there are none, and clears
					// sketchModified.
					// A read that fails leaves the index flagged: the first
					// use of the collection loads it again, and may fail the
					// operation for it (refreshLiveSketches).
					_ = c.reloadLiveSketch(tx, s.name, idx)
					flagged = flagged || idx.sketchModified
				}
			}
			c.mu.Unlock()
		} else if s != nil && !c.closed.Load() {
			for _, idx := range s.indexes {
				flagged = flagged || idx.sketchModified
			}
		}
		if flagged {
			kept = append(kept, c)
		} else {
			c.sketchDirty = false
		}
	}
	clear(db.sketchDirty[len(kept):])
	db.sketchDirty = kept
}

func mergeCollOpts(opts []CollectionOptions) CollectionOptions {
	var merged CollectionOptions
	for _, o := range opts {
		if o.Compression != 0 {
			merged.Compression = o.Compression
		}
		if o.PrimaryKey != "" {
			merged.PrimaryKey = o.PrimaryKey
		}
	}
	return merged
}

func (db *db) CreateCollection(ctx context.Context, collectionName string, opts ...CollectionOptions) (Collection, error) {
	if err := validateCollectionName(collectionName); err != nil {
		return nil, err
	}
	if ctx.Value(ctxKeyTx) == nil {
		// A live handle whose head is verified for the present — the
		// current generation, under this name — answers for the name at
		// once. One without a head (opened through an old snapshot, see
		// resolveSlow), one another process's change left unverified, or
		// one a commit renamed and not yet re-keyed (settleLog) proves
		// nothing: the catalog check inside the tx decides. Inside a write
		// tx the catalog alone decides: the registry holds the committed
		// names, and the tx may have dropped or renamed the collection
		// under this one.
		db.mu.Lock()
		if existing, ok := db.openedCollections[collectionName]; ok && existing.(*collection).answersFor(collectionName) {
			db.mu.Unlock()
			return nil, ErrCollectionExists
		}
		db.mu.Unlock()
	}
	merged := mergeCollOpts(opts)
	pk := merged.PrimaryKey
	if pk == "" {
		pk = "id"
	}
	if err := validatePrimaryKey(pk); err != nil {
		return nil, err
	}
	var coll Collection
	err := db.doDDLTxW(ctx, func(wtx WriteTx, tx *btree.WriteTx) error {
		tx.MarkSchemaChanged()

		// Check if collection already exists in system namespace
		key := collKey(collectionName)
		_, err := tx.Get(db.systemNS, key)
		if err == nil {
			return ErrCollectionExists
		}
		if !errors.Is(err, btree.ErrKeyNotFound) {
			return err
		}

		// Create namespace for the collection
		_, err = tx.CreateNamespace(collectionName)
		if err != nil {
			if errors.Is(err, btree.ErrNamespaceExists) {
				return ErrCollectionExists
			}
			return err
		}

		// Register in system namespace under a fresh identity token.
		if err = tx.Put(db.systemNS, key, newCatalogID()); err != nil {
			return err
		}

		// Persist per-collection config when any setting is non-default.
		if merged.Compression != 0 || pk != "id" {
			var a anyenc.Arena
			obj := a.NewObject()
			if merged.Compression != 0 {
				obj.Set("compression", a.NewNumberInt(int(merged.Compression)))
			}
			if pk != "id" {
				obj.Set("primaryKey", a.NewString(pk))
			}
			if err = tx.Put(db.systemNS, collConfigKey(collectionName), obj.MarshalTo(nil)); err != nil {
				return err
			}
		}

		c, schema, err := newCollection(db, collectionName, &tx.ReadTx)
		if err != nil {
			return err
		}
		// The collection exists from the cookie this tx commits with, and
		// so does its handle: in the transaction's log until then, where
		// the writer finds it by name, out of the registry (settleLog puts
		// it there; a rollback closes it).
		c.logCreate(wtx, schema)
		coll = c
		return nil
	})
	if err != nil {
		return nil, err
	}
	return coll, nil
}

func (db *db) OpenCollection(ctx context.Context, collectionName string) (Collection, error) {
	for attempt := 0; ; attempt++ {
		coll, err := db.openCollection(ctx, collectionName)
		if err != nil {
			return nil, err
		}
		if db.handOut(coll.(*collection)) {
			return coll, nil
		}
		if attempt == handOutAttempts-1 {
			return nil, ErrCollectionClosedDuringOpen
		}
	}
}

// handOutAttempts bounds the opens one call makes for a handle to hand out:
// each one more needs another Close() to land between an open and its
// hand-out. The same bound as openCollection has for a handle gone while it
// was resolved. Out of attempts, the call returns
// ErrCollectionClosedDuringOpen, the error of the race: the collection was
// there each time, and the error must not match ErrCollectionNotFound,
// which a caller takes for a collection that is missing.
const handOutAttempts = 3

// testHookBeforeHandOut, when set, runs between an open that found its
// handle and the hand-out of it. Tests only.
var testHookBeforeHandOut func(c *collection)

// handOut gives c to a caller that keeps it, and reports false when c was
// closed since the open found it: the caller opens again and gets the handle
// the collection has now, never a closed one. Handing out cancels a Close()
// the open write transaction deferred (see collection.closePending): the
// handle has a user again. The check and the cancellation are one critical
// section of db.mu, as the end of that transaction is (unpinLocked): either
// the close is cancelled before the last pin goes, or it took effect and the
// open is made again. An open the library makes for itself, or one that ends
// in an error, hands nothing out.
//
// Without db.mu when there is nothing to cancel: no close is pending and
// the handle is open. unpinLocked closes the handle before it clears the
// pending close, so the two reads, in this order, cannot both miss a
// deferred close that took effect. A Close() that arrives after them came
// after the hand-out.
func (db *db) handOut(c *collection) bool {
	if testHookBeforeHandOut != nil {
		testHookBeforeHandOut(c)
	}
	if !c.closePending.Load() && !c.closed.Load() {
		return true
	}
	db.mu.Lock()
	defer db.mu.Unlock()
	if c.closed.Load() {
		return false
	}
	c.closePending.Store(false)
	return true
}

// registered returns the live handle the registry holds under name. The
// registry is keyed by committed names: a collection renamed by the open
// write tx stays under its old name until the commit, which is right for
// every caller but that tx — for it the old name is gone, as a table's old
// name is after ALTER TABLE RENAME in the same SQLite transaction, which the
// name check of resolveIn answers (the version the writer resolves has the
// new name).
func (db *db) registered(name string) (Collection, bool) {
	db.mu.Lock()
	defer db.mu.Unlock()
	return db.liveLocked(name)
}

// openCollection returns the handle of the collection as the caller of ctx
// has it: with a transaction in ctx, the collection must be in that
// transaction's view under that name. The handle is the one the open write
// tx has under the name in its log, the registered one, or a new one loaded
// through the caller's view — its own transaction or a short read of the
// newest state.
func (db *db) openCollection(ctx context.Context, collectionName string) (Collection, error) {
	for attempt := 0; ; attempt++ {
		coll, err := db.openCollectionOnce(ctx, collectionName)
		if err != errHandleGone {
			return coll, err
		}
		// The registered handle was closed or retired while it was resolved
		// for this caller: the name is free for the collection that has it
		// now, if any. Out of attempts, the error of the race, as out of
		// hand-outs (handOutAttempts).
		if attempt == 2 {
			return nil, ErrCollectionClosedDuringOpen
		}
	}
}

// testHookBeforeRegister, when set, runs between the load of a new handle and
// its registration. Tests only.
var testHookBeforeRegister func(name string)

// testHookRegistered, when set, runs right after a new handle entered the
// registry, where any transaction can find it. Tests only.
var testHookRegistered func(name string)

// testHookFoundRegistered, when set, runs when an open found a handle in the
// registry, before it resolves the handle. Tests only.
var testHookFoundRegistered func(c *collection)

// testHookBeforeBtreeOpen, when set, runs in open after the path is resolved
// and the sentinel is set up, just before btree.Open. Tests only.
var testHookBeforeBtreeOpen func()

// testHookAfterBtreeOpen, when set, runs in open with the btree handle it
// has just opened, before the initialization that follows. Tests only.
var testHookAfterBtreeOpen func(*btree.DB)

// errHandleGone tells openCollection that the handle it found registered is
// not live any more.
var errHandleGone = errors.New("any-store: registered handle is gone")

func (db *db) openCollectionOnce(ctx context.Context, collectionName string) (Collection, error) {
	// One call for the whole open: the log, the registry and the catalog
	// are read inside it (heldCtx).
	tx, entered, err := db.enterCtxTx(ctx)
	if err != nil {
		return nil, err
	}
	if entered != nil {
		defer entered.exit()
		ctx = heldCtx(ctx, tx)
	}
	// The write tx's own uncommitted DDL first: a collection it created
	// or renamed to the name has its handle in the log and nowhere else;
	// one it dropped under the name is gone for it.
	if coll, err := db.loggedCollection(ctx, collectionName); coll != nil || err != nil {
		return coll, err
	}
	if coll, ok := db.registered(collectionName); ok {
		if testHookFoundRegistered != nil {
			testHookFoundRegistered(coll.(*collection))
		}
		return coll, db.resolveOpened(ctx, coll.(*collection), collectionName)
	}

	var opened Collection
	err = db.doReadTx(ctx, func(tx *btree.ReadTx) error {
		// Through an ambient write tx this is the WRITER'S view: the tx's own
		// uncommitted DDL is visible only there.
		c, schema, err := newCollection(db, collectionName, tx)
		if err != nil {
			return err
		}
		if testHookBeforeRegister != nil {
			testHookBeforeRegister(collectionName)
		}
		db.mu.Lock()
		if live, ok := db.liveLocked(collectionName); ok {
			db.mu.Unlock()
			opened = live
			return db.resolveIn(tx, live.(*collection), collectionName)
		}
		// The collection tx has under this name has a handle already, under
		// another name: the one the newest state gives it, or the open write
		// tx. That is its handle; a second one would not follow the schema
		// changes made through the first.
		if other := db.byIdentity[c.identity]; other != nil && !other.closed.Load() {
			db.mu.Unlock()
			opened = other
			return db.resolveIn(tx, other, collectionName)
		}
		if existing, ok := db.openedCollections[collectionName]; ok {
			// A closed handle still in the slot: a drop that is published
			// but not settled (settleLog). A caller whose snapshot still
			// has that collection gets the closed handle (fail-safe: its
			// operations fail), not a second one; a caller that has
			// another collection under the name takes the slot.
			if existing.(*collection).identity == c.identity {
				db.mu.Unlock()
				opened = existing
				return nil
			}
			db.forgetLocked(existing.(*collection))
		}
		// A write transaction that loaded the handle has its sketches from
		// here on (newCollection stamped them as its own): it pins the
		// handle in the same critical section that registers it, as its
		// first use of a registered handle does (refreshLiveSketches). A
		// Close() between the open and that use then waits for the
		// transaction like any other, and an open by name inside it returns
		// this handle.
		wt, _ := tx.Aux().(*commonTx)
		if !tx.IsWriteTx() {
			wt = nil
		}
		if wt != nil {
			c.pinned++
		}
		c.since = db.sinceNow()
		// The version is settled before the handle can be found. The
		// handle's sketch stamps speak for the index objects of this
		// version (newCollection): were the handle registered first,
		// another transaction could install a head it loaded at an older
		// snapshot, and a write transaction that opened the handle would
		// put its deltas on sketches it never loaded. Nothing else has
		// the handle yet, so its lock is free under db.mu.
		c.adopt(tx, schema)
		db.openedCollections[collectionName] = c
		c.regName = collectionName
		db.byIdentity[c.identity] = c
		db.mu.Unlock()
		if wt != nil {
			wt.schema.pin(c)
		}
		if testHookRegistered != nil {
			testHookRegistered(collectionName)
		}
		opened = c
		return nil
	})
	if err != nil {
		return nil, err
	}
	return opened, nil
}

// loggedCollection answers an open for name from the uncommitted DDL of the
// write transaction ctx carries: the handle of a collection it created or
// renamed to the name, ErrCollectionNotFound for one it dropped under it,
// and (nil, nil) when it logged nothing under the name or ctx carries no
// write transaction. The log is the writer's state, read inside a call on it.
func (db *db) loggedCollection(ctx context.Context, name string) (Collection, error) {
	tx, entered, err := db.enterCtxTx(ctx)
	if err != nil || tx == nil {
		return nil, err
	}
	if entered != nil {
		defer entered.exit()
	}
	wtx, ok := tx.(WriteTx)
	if !ok {
		return nil, nil
	}
	e := wtx.schemaLog().byName(name)
	if e == nil {
		return nil, nil
	}
	if e.kind == logDrop {
		return nil, ErrCollectionNotFound
	}
	if err := e.c.alive(); err != nil {
		return nil, err
	}
	return e.c, nil
}

// resolveOpened answers an open that found c registered. With a transaction
// in ctx the collection must be in its view under name. Without one a handle
// whose head is verified for the present under the name is the answer as it
// is; any other — none installed yet, unverified since another process's
// change, renamed by a commit not yet settled — is resolved through a short
// read first, so a handle left behind never answers for a collection that
// is gone or called otherwise.
func (db *db) resolveOpened(ctx context.Context, c *collection, name string) error {
	if ctx.Value(ctxKeyTx) == nil && c.answersFor(name) {
		return nil
	}
	return db.doReadTx(ctx, func(tx *btree.ReadTx) error {
		return db.resolveIn(tx, c, name)
	})
}

// resolveIn reports whether tx has the collection of c under name. The name
// is also where a transaction older than the handle looks the collection up
// when the handle itself does not know what it was called then.
func (db *db) resolveIn(tx *btree.ReadTx, c *collection, name string) error {
	if tx.IsWriteTx() {
		// Dropped by the write tx itself: not under this name, or any.
		if e := c.logged(tx); e != nil && e.kind == logDrop {
			return ErrCollectionNotFound
		}
	}
	s, err := c.resolveAs(tx, name)
	if err != nil {
		if c.closed.Load() && !db.closed.Load() {
			return errHandleGone
		}
		return err
	}
	if s.name != name {
		// The collection had another name at this snapshot.
		return ErrCollectionNotFound
	}
	return nil
}

// liveLocked returns the live handle registered under name. The caller holds
// db.mu.
func (db *db) liveLocked(name string) (Collection, bool) {
	coll, ok := db.openedCollections[name]
	if !ok || coll.(*collection).closed.Load() {
		return nil, false
	}
	return coll, true
}

func (db *db) Collection(ctx context.Context, collectionName string, opts ...CollectionOptions) (Collection, error) {
	for attempt := 0; ; attempt++ {
		coll, err := db.collection(ctx, collectionName, opts...)
		if err != nil {
			return nil, err
		}
		if db.handOut(coll.(*collection)) {
			return coll, nil
		}
		if attempt == handOutAttempts-1 {
			return nil, ErrCollectionClosedDuringOpen
		}
	}
}

// collection opens or creates the collection without handing it out (see
// handOut): for a caller inside the library that keeps no handle.
func (db *db) collection(ctx context.Context, collectionName string, opts ...CollectionOptions) (Collection, error) {
	// One call for the open and the create (heldCtx).
	tx, entered, err := db.enterCtxTx(ctx)
	if err != nil {
		return nil, err
	}
	if entered != nil {
		defer entered.exit()
		ctx = heldCtx(ctx, tx)
	}
	coll, err := db.openCollection(ctx, collectionName)
	if err == nil {
		// Existing collection: a conflicting PrimaryKey option is a misuse, not a
		// silent no-op — the primary key is immutable after creation.
		if merged := mergeCollOpts(opts); merged.PrimaryKey != "" && merged.PrimaryKey != coll.PrimaryKey() {
			return nil, ErrPrimaryKeyMismatch
		}
		return coll, nil
	}
	if !errors.Is(err, ErrCollectionNotFound) {
		return nil, err
	}
	coll, err = db.CreateCollection(ctx, collectionName, opts...)
	if err == nil {
		return coll, nil
	}
	if !errors.Is(err, ErrCollectionExists) {
		return nil, err
	}
	return db.openCollection(ctx, collectionName)
}

func (db *db) GetCollectionNames(ctx context.Context) (collectionNames []string, err error) {
	err = db.doReadTx(ctx, func(tx *btree.ReadTx) (err error) {
		collectionNames, err = db.collectionNames(tx)
		return err
	})
	return
}

// collectionNames lists the collections the catalog holds in this view. A
// Seek error is a read failure, not an empty catalog (an empty or
// non-matching prefix leaves the cursor invalid with a nil error).
func (db *db) collectionNames(tx *btree.ReadTx) (collectionNames []string, err error) {
	cursor := tx.NewCursor(db.systemNS)
	defer cursor.Close()
	prefix := []byte("coll:")
	if err = cursor.Seek(prefix); err != nil {
		return nil, err
	}
	for cursor.Valid() {
		key, err := cursor.Key()
		if err != nil {
			return nil, err
		}
		if !strings.HasPrefix(string(key), "coll:") {
			break
		}
		collectionNames = append(collectionNames, string(key[5:]))
		if err = cursor.Next(); err != nil {
			return nil, err
		}
	}
	return collectionNames, nil
}

func (db *db) Stats(ctx context.Context) (stats DBStats, err error) {
	fits := func(size int64) int { return int(min(size, math.MaxInt)) }
	err = db.doReadTx(ctx, func(tx *btree.ReadTx) error {
		cursor := tx.NewCursor(db.systemNS)
		defer cursor.Close()
		if err := cursor.Seek([]byte("coll:")); err == nil {
			for cursor.Valid() {
				key, err := cursor.Key()
				if err != nil {
					return err
				}
				if !strings.HasPrefix(string(key), "coll:") {
					break
				}
				stats.CollectionsCount++
				if err := cursor.Next(); err != nil {
					return err
				}
			}
		} else {
			// A read failure, not an empty catalog: a prefix nothing
			// matches leaves the cursor on the next key, or invalid past
			// the last one, with a nil error.
			return err
		}
		if err := cursor.Seek([]byte("idx:")); err == nil {
			for cursor.Valid() {
				key, err := cursor.Key()
				if err != nil {
					return err
				}
				if !strings.HasPrefix(string(key), "idx:") {
					break
				}
				stats.IndexesCount++
				if err := cursor.Next(); err != nil {
					return err
				}
			}
		} else {
			// A read failure, not an empty catalog: a prefix nothing
			// matches leaves the cursor on the next key, or invalid past
			// the last one, with a nil error.
			return err
		}
		pages, err := tx.DatabaseSize()
		if err != nil {
			return err
		}
		free, err := tx.FreelistCount()
		if err != nil {
			return err
		}
		pageSize := db.btreeDB.PageSize()
		stats.PageCount, stats.FreePageCount = fits(int64(pages)), fits(int64(free))
		stats.PageSize = int(pageSize)
		stats.DataSizeBytes = fits(int64(pages-free) * int64(pageSize))
		return nil
	})
	if err != nil {
		return DBStats{}, err
	}

	if fi, fErr := osStat(db.btreeDB.Path()); fErr == nil {
		stats.TotalSizeBytes = fits(fi.Size())
	}

	stats.DirtyOnOpen = db.dirtyOnOpen
	stats.DirtyQuickCheckDuration = db.dirtyQuickCheckDuration
	return
}

// testQuickCheckReadHook, when set, is called inside the quick check's read
// transaction; an error from it is the check's failure.
var testQuickCheckReadHook func() error

func (db *db) QuickCheck(ctx context.Context) (err error) {
	// btree doesn't have a built-in quick check, just verify we can read
	return db.doReadTx(ctx, func(tx *btree.ReadTx) error {
		if f := testQuickCheckReadHook; f != nil {
			if err := f(); err != nil {
				return err
			}
		}
		cursor := tx.NewCursor(db.systemNS)
		defer cursor.Close()
		if err := cursor.First(); err != nil {
			return err
		}
		return nil
	})
}

func (db *db) IntegrityCheck(ctx context.Context) (err error) {
	// A busy error of the check's read begin matches ErrBusy, as every
	// busy error of this package does.
	defer func() { err = busyErr(err) }()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	// Both checks run in one read transaction, as sqlite3BtreeIntegrityCheck
	// runs inside the transaction of its connection (btree.c:11156): the
	// one ctx carries, which the check waits for nothing to use, or one of
	// its own, whose wait for a reader slot ends with ctx. A Close waits for
	// the whole check. A write transaction that ctx carries is not checked:
	// the check reads a committed snapshot, through a read transaction of
	// its own, which does not wait for a reader slot: its caller holds the
	// writer, and may hold the slot it would wait for in a read transaction
	// it releases only once the check returns. With every slot held the
	// check is busy (ErrBusy).
	return db.doReadTx(ctx, func(tx *btree.ReadTx) error {
		if tx.IsWriteTx() {
			rtx, err := db.btreeDB.TryBeginRead()
			if err != nil {
				return err
			}
			defer func() { _ = rtx.Rollback() }()
			tx = rtx
		}
		if err := tx.IntegrityCheck(); err != nil {
			return err
		}
		// The walk does not consult ctx: a ctx that ended while it ran
		// ends the check here, and one that ends in the catalog's check
		// ends it before it can return success.
		if testIntegrityCheckWalkedHook != nil {
			testIntegrityCheckWalkedHook()
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := db.checkCatalog(tx); err != nil {
			return err
		}
		return ctx.Err()
	})
}

// testIntegrityCheckWalkedHook runs in IntegrityCheck once the btree's walk
// has passed, before the check of the catalog. Nil outside tests.
var testIntegrityCheckWalkedHook func()

// checkCatalog is IntegrityCheck's check of the catalog in tx: every
// cataloged collection must have its data namespace. A missing one is the
// signature of a rename performed by a pre-fix version (catalog re-keyed to
// the new name, data left under the old); its data survives as an orphan
// namespace but the collection is unopenable until manually repaired.
func (db *db) checkCatalog(tx *btree.ReadTx) error {
	names, err := db.listCollectionNames(tx)
	if err != nil {
		return err
	}
	for _, name := range names {
		if _, nsErr := tx.GetNamespace(name); nsErr != nil {
			if errors.Is(nsErr, btree.ErrNamespaceNotFound) {
				return dataNamespaceMissing(name)
			}
			// Any other failure to resolve the namespace is itself an
			// integrity problem — never mask it as a clean result.
			return fmt.Errorf("collection %q: resolving data namespace: %w", name, nsErr)
		}
	}
	return nil
}

// dataNamespaceMissing is the error of a collection that the catalog lists
// and whose data namespace the same snapshot does not hold: damage, which
// matches ErrCorrupt.
func dataNamespaceMissing(name string) error {
	return fmt.Errorf("%w: collection %q: data namespace missing (renamed by a pre-fix version); its data survives under the pre-rename namespace name", ErrCorrupt, name)
}

func (db *db) Backup(ctx context.Context, path string) (err error) {
	// Whatever busy error ends the backup, at any step of it, is the one
	// the caller matches, and so is a version refusal met after the
	// destination's open (a peer's wal-index of another version).
	defer func() { err = busyErr(versionErr(err)) }()

	// ~ backup.c:337-344: "If the source pager is currently in a
	// write-transaction, return SQLITE_BUSY immediately." A Step would say
	// so at every retry until the budget is spent; the caller holds the
	// transaction and cannot end it meanwhile.
	if db.carriesOwnWriteTx(ctx) {
		return ErrBusy
	}

	// ~ SQLite's recommended online-backup pattern (see backup.c header
	// comment at lines 11-13 and the sqlite3_backup_init/step/finish
	// sequence). The destination is opened as a file with the page geometry
	// of the source file as it is (page size, checksum mode, schema format),
	// not as this handle's Config asked for it: a plain file opened with
	// defaults is still plain, and so is its backup; a backup of a database
	// created before v2.5.0 is such a database too. A destination that
	// exists keeps its own geometry, and BackupInit refuses it if that is
	// not the source's, before the copy writes a page: its content is
	// unchanged, though closing it may checkpoint its WAL, as closing any
	// database may.
	dstOpts := db.btreeDB.BackupDestinationOptions()

	if testBackupOpenHook != nil {
		testBackupOpenHook(nil)
	}
	dstDB, err := btree.Open(path, dstOpts)
	if err != nil {
		return fmt.Errorf("open backup destination: %w", openErr(err))
	}
	if testBackupOpenHook != nil {
		testBackupOpenHook(dstDB)
	}
	// The destination is closed and never removed: sqlite3_backup_finish
	// rolls an unfinished destination back and leaves the file
	// (backup.c:599-600). Whether this call created the file cannot be
	// known (the open creates without O_EXCL, and another process may have
	// created and filled it since), and a destination that existed keeps its
	// content through the rollback.
	defer func() {
		if cerr := dstDB.Close(); cerr != nil && err == nil {
			err = cerr
		}
	}()

	b, err := dstDB.BackupInit(db.btreeDB)
	if err != nil {
		return err
	}
	defer func() {
		if ferr := b.Finish(); ferr != nil && err == nil && !errors.Is(ferr, btree.ErrBackupFinished) {
			err = ferr
		}
	}()

	// Copy in bounded batches so ctx cancellation is responsive.
	// SQLite's sqlite3BtreeCopyFile (backup.c:751) uses 0x7FFFFFFF in one
	// shot; we prefer yielding.
	//
	// A Step that is busy did nothing and can be tried again (btree
	// Backup.Step): this process has a write transaction open on the source,
	// or no reader slot is free, or a begin's own busy wait ran out. It is
	// retried here, with nothing of the source held in between, on the
	// busy handler's schedule, until the busy timeout has passed since the
	// last Step that copied. One loop and one clock: a Step that copies
	// starts the clock again, nothing else does. A Step may itself wait
	// inside its begins, as any transaction begin does, so the time until
	// Backup gives up is this timeout plus the waits of the last Step's
	// begins, not the timeout alone.
	//
	// Batches alone do not bound the copy. Between two Steps the source is
	// free, and whatever changes it other than a commit of this process
	// sends the copy back to page 1: a rollback of this process that undid
	// anything (sqlite3BackupRestart from pagerUndoCallback and
	// pagerRollbackWal, pager.c:3139, 3147-3168), a commit by another
	// process (pager_reset, pager.c:1774). A Step that copies after such a
	// restart returns nil like any other and starts the clock again, so a
	// process that keeps rolling back (every write that fails after touching
	// a page does) would keep the copy from ever reaching the last page.
	// Once the copy has been restarted backupRestartLimit times, the rest
	// goes in one Step, the way sqlite3_backup_step(p, -1) copies every
	// remaining page in one call (backup.c:390). That Step holds this
	// process's write lock on the source from start to end (btree
	// Backup.Step), so no write transaction of this process, and no
	// rollback, runs inside it: the writers wait for it instead, and a
	// restart that landed before it only makes it start at page 1. It ends
	// with the copy done, or busy, which is retried as above, or with the
	// ctx's error if the ctx ends while it copies.
	const batch = 256
	lastCopied := time.Now()
	for busy := 0; ; {
		if cerr := ctx.Err(); cerr != nil {
			return cerr
		}
		nPage := batch
		if b.Restarts() >= backupRestartLimit {
			nPage = -1
		}
		serr := b.Step(ctx, nPage)
		if errors.Is(serr, btree.ErrBackupDone) {
			break
		}
		if serr == nil {
			lastCopied, busy = time.Now(), 0
			if testBackupSteppedHook != nil {
				testBackupSteppedHook()
			}
			continue
		}
		if !isBusyErr(serr) || time.Since(lastCopied) >= backupBusyTimeout {
			return serr
		}
		if testBackupBusyWaitHook != nil {
			testBackupBusyWaitHook()
		}
		if werr := backupBusyWait(ctx, busy); werr != nil {
			return werr
		}
		busy++
	}
	if err = b.Finish(); err != nil {
		return err
	}
	if testBackupCopiedHook != nil {
		testBackupCopiedHook()
	}
	// This bookkeeping runs after the transaction that committed the copy.
	//
	// The copy is a database of its own for the format settled record (see
	// dropFormatSettled).
	return dropFormatSettled(dstDB)
}

// Test hooks of Backup. testBackupOpenHook runs twice: with nil right before
// the destination is opened, and with the destination once it is open.
// testBackupBusyWaitHook runs each time Backup is about to wait before it
// retries a busy Step. testBackupSteppedHook runs after each Step that copied
// and left pages to copy, with nothing of the source held.
// testBackupCopiedHook runs once the copy is committed, before the
// bookkeeping on it.
var (
	testBackupOpenHook     func(dst *btree.DB)
	testBackupBusyWaitHook func()
	testBackupSteppedHook  func()
	testBackupCopiedHook   func()
)

// backupRestartLimit is how many times Backup lets its copy be restarted
// before it copies the rest in one Step (see the loop). Batches are the
// polite way to copy, with writers of this process running in between, and
// a restart or two is what an occasional failed write or a peer's commit
// costs; a copy restarted this many times is not converging, and each
// further attempt throws away up to the whole database's worth of copying.
// A small fixed number: the one Step costs the writers of this process one
// wait of a full copy, no more than the batches had already spent.
const backupRestartLimit = 3

// backupBusyTimeout is how long Backup retries busy Steps after the last one
// that copied: the busy timeout of a transaction begin. A variable for tests.
var backupBusyTimeout = btree.BusyTimeout

// backupBusyWait sleeps before the busy-th retry of a busy Step, on the
// schedule of the busy handler (SQLite's delays[], main.c:1717-1720), or
// until ctx ends.
func backupBusyWait(ctx context.Context, busy int) error {
	delays := [...]time.Duration{1, 2, 5, 10, 15, 20, 25, 25, 25, 50, 50, 100}
	d := delays[len(delays)-1]
	if busy < len(delays) {
		d = delays[busy]
	}
	t := time.NewTimer(d * time.Millisecond)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// carriesOwnWriteTx reports that ctx carries a write transaction of this
// database that has not ended.
func (db *db) carriesOwnWriteTx(ctx context.Context) bool {
	v := ctx.Value(ctxKeyTx)
	if h, ok := v.(heldTx); ok {
		v = h.ReadTx
	}
	w, ok := v.(WriteTx)
	return ok && db.usable(w) == nil
}

func (db *db) WriteTx(ctx context.Context) (tx WriteTx, err error) {
	wtx, held, err := db.ctxWriteTx(ctx)
	if err != nil {
		return nil, err
	}
	if wtx == nil {
		return db.newWriteTx(ctx)
	}
	if err = db.usable(wtx); err != nil {
		return nil, err
	}
	// From inside a modifier the savepoint is refused: it would sit above
	// the scope of the operation running the modifier, and that operation's
	// later writes would land inside it — a rollback of it from a later
	// call of the modifier undid them. SQLite refuses the same: "cannot
	// open savepoint - SQL statements in progress" (vdbe.c OP_Savepoint).
	if wtx.callbackDepth() > 0 {
		return nil, ErrSavepointInModifier
	}
	// The savepoint is handed out: this call ends with the method, and
	// the savepoint's methods are calls of their own.
	if !held {
		wtx.enter()
		defer wtx.exit()
	}
	if err = db.usable(wtx); err != nil {
		return nil, err
	}
	return newSavepointTx(ctx, wtx, held, true)
}

// ctxWriteTx returns the write transaction ctx carries — nil when it
// carries none, ErrTxIsReadOnly when it carries a read transaction —
// unwrapped from heldTx, with held reporting that wrapper: the call runs
// inside another call on the transaction.
func (db *db) ctxWriteTx(ctx context.Context) (wtx WriteTx, held bool, err error) {
	ctxTx := ctx.Value(ctxKeyTx)
	if ctxTx == nil {
		return nil, false, nil
	}
	// A ctx that has ended begins nothing, inside a transaction as well:
	// the begin of an own transaction checks the same (btree.beginRead,
	// lockWriter), as SQLite checks isInterrupted before a statement's
	// first opcode (vdbe.c:902).
	if err = ctx.Err(); err != nil {
		return nil, false, err
	}
	if h, ok := ctxTx.(heldTx); ok {
		ctxTx, held = h.ReadTx, true
	}
	wtx, ok := ctxTx.(WriteTx)
	if !ok {
		return nil, false, ErrTxIsReadOnly
	}
	return wtx, held, nil
}

// usable is the error that rejects a transaction ctx carries: another
// instance's (a state's db never changes, txPool) or ended.
func (db *db) usable(tx ReadTx) error {
	if tx.instanceId() != db.instanceId {
		return ErrTxOtherInstance
	}
	if tx.Done() {
		return ErrTxIsUsed
	}
	return nil
}

// ctxTxUsable is usable for the transaction ctx carries, a read one too; nil
// when ctx carries none.
func (db *db) ctxTxUsable(ctx context.Context) error {
	v := ctx.Value(ctxKeyTx)
	if h, ok := v.(heldTx); ok {
		v = h.ReadTx
	}
	if tx, ok := v.(ReadTx); ok {
		return db.usable(tx)
	}
	return nil
}

// enterCtxTx begins this call on the transaction ctx carries: tx is that
// transaction, nil when ctx carries none; entered is the transaction to
// exit when this call ends, nil when an enclosing call holds it. The
// transaction is checked usable inside the call.
func (db *db) enterCtxTx(ctx context.Context) (tx, entered ReadTx, err error) {
	ctxTx := ctx.Value(ctxKeyTx)
	if ctxTx == nil {
		return nil, nil, nil
	}
	// A ctx that has ended begins nothing; see ctxWriteTx.
	if err = ctx.Err(); err != nil {
		return nil, nil, err
	}
	held := false
	if h, ok := ctxTx.(heldTx); ok {
		ctxTx, held = h.ReadTx, true
	}
	tx, ok := ctxTx.(ReadTx)
	if !ok {
		return nil, nil, ErrTxIsReadOnly
	}
	if tx.instanceId() != db.instanceId {
		return nil, nil, ErrTxOtherInstance
	}
	if !held {
		tx.enter()
		entered = tx
	}
	if err = db.usable(tx); err != nil {
		if entered != nil {
			entered.exit()
		}
		return nil, nil, err
	}
	return tx, entered, nil
}

// heldCtx is ctx with the transaction it carries marked as held (heldTx):
// for a call that runs helpers which would begin calls of their own — and
// refuse themselves as a second call (txHandle.enter).
func heldCtx(ctx context.Context, tx ReadTx) context.Context {
	return context.WithValue(ctx, ctxKeyTx, heldTx{tx})
}

// enterWriteTx begins a write scope for ctx: a fresh write transaction
// when ctx carries none, else a savepoint on the transaction it carries,
// as a call on it — entered is the transaction to exit once the scope has
// ended with the savepoint's commit or rollback, nil when the transaction
// is fresh or an enclosing call holds it. The savepoint is a held one
// (newSavepointTx): its methods, and the calls made through its Context,
// nest in this call.
//
// ddl: the scope is a schema change's. The full-text buffers are flushed
// before its savepoint opens, as before one handed out (db.WriteTx), so
// the change finds them empty: it may drop the trees a buffer would be
// flushed into, or build an index from the documents alone. The scope of a
// document write is not flushed for: the buffers are journaled across it
// (fulltext_pending.go).
func (db *db) enterWriteTx(ctx context.Context, ddl bool) (tx WriteTx, entered ReadTx, err error) {
	wtx, held, err := db.ctxWriteTx(ctx)
	if err != nil {
		return nil, nil, err
	}
	if wtx == nil {
		tx, err = db.newWriteTx(ctx)
		return tx, nil, err
	}
	if err = db.usable(wtx); err != nil {
		return nil, nil, err
	}
	// call is the call this function began (a local: the named result is
	// zeroed by an error return before the defer runs). It is open until
	// the caller defers the exit: an error or a panic before then (the
	// full-text flush, the btree savepoint) ends it on the way out, so the
	// caller's rollback can begin a call of its own.
	var call ReadTx
	if !held {
		wtx.enter()
		call = wtx
	}
	defer func() {
		r := recover()
		if (err != nil || r != nil) && call != nil {
			call.exit()
		}
		if r != nil {
			panic(r)
		}
	}()
	if err = db.usable(wtx); err != nil {
		return nil, nil, err
	}
	if tx, err = newSavepointTx(ctx, wtx, true, ddl); err != nil {
		return nil, nil, err
	}
	return tx, call, nil
}

func (db *db) doWriteTx(ctx context.Context, do func(tx *btree.WriteTx) error) error {
	return db.doWriteTxW(ctx, func(_ WriteTx, tx *btree.WriteTx) error {
		return do(tx)
	})
}

// doWriteTxW is doWriteTx for DDL callbacks, which log their schema changes
// on the wrapper tx (txSchema.log) so a rollback of this scope — or of any
// enclosing tx — discards them with the reverted on-disk catalog.
func (db *db) doWriteTxW(ctx context.Context, do func(wtx WriteTx, tx *btree.WriteTx) error) error {
	return db.doWriteTxModifiedW(ctx, func(wtx WriteTx, tx *btree.WriteTx) (bool, error) {
		return true, do(wtx, tx)
	})
}

// doWriteTxModifiedW is doWriteTxW whose callback also reports whether it
// modified data (SetModified is skipped otherwise).
func (db *db) doWriteTxModifiedW(ctx context.Context, do func(wtx WriteTx, tx *btree.WriteTx) (bool, error)) error {
	return db.doWriteScope(ctx, false, do)
}

// doDDLTxW and doDDLTxModifiedW are doWriteTxW and doWriteTxModifiedW for
// a schema change: its scope begins with the full-text buffers flushed
// (enterWriteTx).
func (db *db) doDDLTxW(ctx context.Context, do func(wtx WriteTx, tx *btree.WriteTx) error) error {
	return db.doDDLTxModifiedW(ctx, func(wtx WriteTx, tx *btree.WriteTx) (bool, error) {
		return true, do(wtx, tx)
	})
}

func (db *db) doDDLTxModifiedW(ctx context.Context, do func(wtx WriteTx, tx *btree.WriteTx) (bool, error)) error {
	return db.doWriteScope(ctx, true, do)
}

func (db *db) doWriteScope(ctx context.Context, ddl bool, do func(wtx WriteTx, tx *btree.WriteTx) (bool, error)) error {
	tx, entered, err := db.enterWriteTx(ctx, ddl)
	if err != nil {
		return err
	}
	// Registered first: the call ends after the commit or rollback below.
	if entered != nil {
		defer entered.exit()
	}
	// User code runs inside this tx (a query.Modifier — UpdateId/UpsertId call
	// mod.Modify inside the callback — or a DDL callback). A panic must not
	// escape holding the btree write lock: every later write would wait for
	// its context to end or for Close, which rolls the abandoned transaction
	// back. Roll back here, then re-panic so the caller still sees their bug.
	// Guarded by TestTxPanic_UpdateIdDoesNotWedgeDB and
	// TestTxPanic_UpsertIdDoesNotWedgeDB in any-store-tests:apitest.
	//
	// Deliberately not armed across Commit: both commit layers mark themselves
	// done before doing any work (writeTx.Commit consumes the version CAS on
	// entry and pools the commonTx; btree.WriteTx.Commit sets closed before
	// pager.commit), so a rollback once commit has begun is a silent no-op on an
	// already-recycled tx. A commit-time panic still leaks the lock — that needs
	// the release moved into a defer inside btree.WriteTx.Commit (the abandoned-tx
	// case is guarded by btree's TestWriteTxAbandonedDoesNotDeadlockClose).
	//
	// The rollback discards the schema log under db.mu: a callback must not
	// panic while holding it with an explicit (non-defer) unlock, or the
	// unwind deadlocks here.
	committing := false
	defer func() {
		if r := recover(); r != nil {
			if !committing {
				_ = tx.Rollback()
			}
			panic(r)
		}
	}()
	var modified bool
	if modified, err = do(tx, tx.btreeWriteTx()); err != nil {
		return errors.Join(err, tx.Rollback())
	}
	if modified {
		tx.SetModified()
	}
	committing = true
	return tx.Commit()
}

func (db *db) doWriteTxModified(ctx context.Context, do func(tx *btree.WriteTx) (bool, error)) error {
	return db.doWriteTxModifiedW(ctx, func(_ WriteTx, tx *btree.WriteTx) (bool, error) {
		return do(tx)
	})
}

// getReadTx is the transaction an operation run with ctx reads through: the
// one ctx carries, as a call on it — its Commit ends the call and leaves
// the transaction open (callTx), or does nothing inside an enclosing call
// (noOpTx) — else a fresh read transaction, which Commit ends.
func (db *db) getReadTx(ctx context.Context) (tx ReadTx, err error) {
	tx, entered, err := db.enterCtxTx(ctx)
	if err != nil {
		return nil, err
	}
	if tx == nil {
		return db.ReadTx(ctx)
	}
	if entered != nil {
		return callTx{ReadTx: tx}, nil
	}
	return noOpTx{ReadTx: tx}, nil
}

func (db *db) doReadTx(ctx context.Context, do func(tx *btree.ReadTx) error) error {
	tx, err := db.getReadTx(ctx)
	if err != nil {
		return err
	}
	// Rollback-on-panic, read side: Commit is a read tx's release path
	// (readTx.Commit rolls back the underlying btree tx) — ReadTx has no
	// Rollback. Left unreleased, a panic strands the reader-sem slot and
	// db.mu.RLock; after MaxReaders of them every read blocks and Close() hangs.
	// See doWriteTxW.
	committing := false
	defer func() {
		if r := recover(); r != nil {
			if !committing {
				_ = tx.Commit()
			}
			panic(r)
		}
	}()
	if err = do(tx.btreeReadTx()); err != nil {
		_ = tx.Commit()
		return err
	}
	committing = true
	return tx.Commit()
}

// testHookCloseWaitingCommit runs when Close reaches the sentinel commit gate.
var testHookCloseWaitingCommit func()

func (db *db) Close() error {
	if !db.closed.CompareAndSwap(false, true) {
		return ErrDBIsClosed
	}

	// Signal btree to reject new transactions early
	db.btreeDB.SetClosing()

	var collToClose []Collection
	db.mu.Lock()
	for _, c := range db.openedCollections {
		collToClose = append(collToClose, c)
	}
	db.mu.Unlock()
	for _, c := range collToClose {
		if cErr := c.(*collection).close(true); cErr != nil {
			log.Printf("collection close error: %v", cErr)
		}
	}

	if gate := db.commitBeforeClose; gate != nil {
		// closed is already set. Later commits roll back at the gate.
		if testHookCloseWaitingCommit != nil {
			testHookCloseWaitingCommit()
		}
		gate.Lock()
		gate.Unlock()
	}
	if err := db.recoveryController.Stop(); err != nil {
		log.Printf("recovery controller stop error: %v", err)
	}

	return db.closeBtree()
}

// closeBtree clears the shared durability marker when the last handle
// checkpoints the whole WAL. The callback runs under the exclusive DB-file
// lock so another process cannot attach and commit before removal. A close
// that retains the WAL leaves the marker untouched. A flush or a successful
// quick check can already have cleared it.
func (db *db) closeBtree() error {
	var onCheckpointed func()
	if db.recoveryController != nil {
		onCheckpointed = db.recoveryController.MarkCleanAfterClose
	}
	_, err := db.btreeDB.CloseCheckpointed(onCheckpointed)
	return err
}

func (db *db) createRecoveryController(ctx context.Context, path string) (*durability.Controller, bool) {
	flushFunc, err := durability.NewFlushFunc(db.config.Durability.FlushMode.toRecoveryFlushMode())
	if err != nil {
		return nil, false
	}

	opts := durability.Options{
		AutoFlushEnable:    db.config.Durability.AutoFlush,
		AutoFlushIdleAfter: db.config.Durability.IdleAfter,
		AcquireWrite: func(ctx context.Context, fn func(bdb *btree.DB) error) error {
			return fn(db.btreeDB)
		},
		AutoFlushFunc: flushFunc,
	}

	// An in-memory database has no files on disk, and no close of it
	// persists anything: it gets no sentinel file.
	if db.config.Durability.Sentinel && !db.config.InMemory {
		opts.Sentinel = sentinel.New(path)
		db.commitBeforeClose = new(sync.Mutex)
	}
	controller := durability.NewController(opts)

	ctx = context.WithValue(ctx, "dbPath", path)

	dirty, err := controller.OnOpen(ctx)
	if err != nil {
		return controller, false
	}

	return controller, dirty
}

func (db *db) Flush(ctx context.Context, waitIdleTime time.Duration, mode FlushMode) error {
	if db.recoveryController == nil {
		return fmt.Errorf("recovery is not enabled")
	}

	return db.recoveryController.Flush(ctx, waitIdleTime, mode.toRecoveryFlushMode())
}

// evictLocked removes c from the registry. By the name it was registered
// under (collection.regName), not the head's: the slot may be under an older
// name than that (a handle opened through an old snapshot, a rename being
// settled). The caller holds db.mu.
func (db *db) evictLocked(c *collection) {
	if testVisits != nil {
		testVisits.evict++
	}
	if cur, ok := db.openedCollections[c.regName]; ok && cur == Collection(c) {
		delete(db.openedCollections, c.regName)
	}
	db.forgetLocked(c)
}

// forgetLocked takes c out of byIdentity. The caller holds db.mu.
func (db *db) forgetLocked(c *collection) {
	if db.byIdentity[c.identity] == c {
		delete(db.byIdentity, c.identity)
	}
}

// persistAllDirtySketches writes the modified sketches of the collections in
// db.sketchDirty, each under the version the transaction has for it, and
// lists them on t for the settle (commonTx.settleSketches). Called once per
// write transaction commit to batch sketch persistence. It removes nothing
// from the list: the next write-tx begin does (resetUncommittedSketches).
//
// Only the collections whose live sketches are this transaction's
// (collection.sketchTx) are written. One the transaction never used has
// none of its deltas: what is flagged there is left over from a transaction
// that did not commit, on counts no writer loaded since, and storing it
// would put them over a row another process may have written meanwhile. It
// stays listed for a begin to rebase.
//
// A closed handle is skipped. One the transaction wrote through is not
// closed before the transaction ends: it is pinned from its first use, a
// Close() waits for the end, and an open returns the same handle
// (collection.pinned), so its documents commit with their counts. What is
// closed here has no collection to store for: its creation rolled back with
// a savepoint, or it was closed without a write of this transaction on it.
// One the transaction dropped is live until the install and told by the log.
func (db *db) persistAllDirtySketches(tx *btree.WriteTx, t *commonTx) error {
	gen := db.epoch.Load().gen
	for _, c := range db.sketchDirty {
		if c.closed.Load() || c.sketchTx != t.sketchTx {
			continue
		}
		var s *collSchema
		if e := c.logged(&tx.ReadTx); e != nil {
			// A version this transaction logged is its own, made from its
			// verified view; its generation is stamped at the install.
			// Dropped in this tx: the stat_data rows were deleted with the
			// collection — persisting the still-dirty sketches would
			// durably resurrect orphaned rows a later same-named index
			// would adopt.
			if e.kind == logDrop {
				continue
			}
			s = e.s
		} else if s = c.cur(); s == nil || s.gen.Load() != gen {
			// A head another process's change left unverified: its name
			// and indexes may be gone; the flags wait for the handle to be
			// verified.
			continue
		}
		if err := c.persistSketches(tx, s, t); err != nil {
			return err
		}
	}
	return nil
}

// flushFtsPendingFor flushes the buffered full-text postings before a read
// of the full-text trees through tx, when tx is the open write
// transaction: the read then sees the transaction's own writes, and sees
// them whole — the docmap, the docinfo and the counters are written as a
// document is, the postings and the df counts only by a flush, so a read
// between the two would pair the new document count with the old postings.
// A no-op for a read transaction: nothing of it is buffered.
//
// Called by every such read as it starts reading: the planner's statistics
// (compilePlan), the search and the probe as the iterator first moves
// (detectFtsQuery), Collection.Stats. FTS5 needs no flush for this — a
// query reads the pending hash as one more segment (fts5_index.c
// fts5MultiIterNew, fts5SegIterHashInit) — and gives the same view: a
// statement prepared before a write and stepped after it sees the write.
// Here the readers of the postings and the vocabulary (the search, the
// prefix walks, the prober, the plan statistics, the index statistics)
// read the B-tree alone, and the buffer is flushed under them instead.
//
// The transaction is taken from tx, not from the context of the call: a
// context derived from the transaction's and cancelled since carries the
// transaction no longer (ctxWriteTx), and the flush would be skipped
// without a word.
//
// The flush is atomic (flushFtsPendingAtomic): a read that fails in it
// leaves the transaction as it was.
//
// What it covers is the full-text state. The rest of a plan is compiled
// when the iterator is made: a write between Iter and the first Next that
// changes the bounds an index scan of the plan would have is not seen by
// that scan, and an iterator that goes on scanning after its first step
// scores what it meets with the statistics of that step.
// The flush WRITES the full-text trees of the transaction, and it can run
// between two steps of another $text iterator of the same transaction — a
// read started meanwhile, an iterator's first Next included. That iterator
// holds no cursor on those trees across its steps: the driver closes its
// term, phrase and prefix cursors as it collects its candidates at the
// first step, and the prober reads a posting chunk per candidate by key.
// What the other iterator is left with is the limit above, not a broken
// cursor: statistics of its own first step, postings of now.
func (db *db) flushFtsPendingFor(tx *btree.ReadTx) error {
	ct, ok := tx.Aux().(*commonTx)
	if !ok || ct.writeTx == nil || &ct.writeTx.ReadTx != tx {
		return nil
	}
	return db.flushFtsPendingAtomic(ct.writeTx)
}

// flushAllFtsPending flushes the full-text write-back buffers of the
// collections in db.ftsDirty into the B-tree: at the commit, BEFORE the
// btree commit, so the buffered postings land in the SAME atomic
// transaction as the document writes — preserving strong cross-process
// consistency (another process opening a read tx after commit sees a
// complete, consistent index; a crash leaves no doc without its postings).
// The buffer never survives the commit boundary (commitFtsPending).
//
// Two phases: every buffer is written, then every written buffer ends its
// generation (ftsPending.flushed). A flush that fails has changed no
// buffer; what it wrote is the caller's to undo — the commit unwinds the
// transaction, a flush inside an open transaction runs in a B-tree
// savepoint (flushFtsPendingAtomic).
//
// The indexes are the ones the transaction buffered into
// (collection.ftsTouched), not the ones of a schema version: an index or a
// collection the transaction dropped since is among them with an empty
// buffer — the DDL flushed it before it began (enterWriteTx) and nothing
// writes through a dropped handle.
func (db *db) flushAllFtsPending(tx *btree.WriteTx) error {
	return db.flushFtsPending(tx, false)
}

// flushFtsPending is flushAllFtsPending; with pinned, for the buffers alone
// that a savepoint opening now would pin a second generation of
// (ftsPending.wouldPinSecond).
func (db *db) flushFtsPending(tx *btree.WriteTx, pinned bool) error {
	// The error first: an emptied list must not hide it.
	if db.ftsFlushErr != nil {
		return db.ftsFlushErr
	}
	if len(db.ftsDirty) == 0 {
		return nil
	}
	for _, c := range db.ftsDirty {
		for _, fx := range c.ftsTouched {
			if pinned && !fx.pending.wouldPinSecond() {
				continue
			}
			if err := fx.writePending(tx); err != nil {
				return err
			}
		}
	}
	for _, c := range db.ftsDirty {
		for _, fx := range c.ftsTouched {
			if pinned && !fx.pending.wouldPinSecond() {
				continue
			}
			if !fx.pending.empty() {
				fx.pending.flushed()
			}
		}
	}
	return nil
}

// commitFtsPending is the commit's flush: the buffers are written and the
// transaction's full-text state is dropped, the lists with it.
func (db *db) commitFtsPending(tx *btree.WriteTx) error {
	if err := db.flushAllFtsPending(tx); err != nil {
		return err
	}
	db.resetAllFtsPending()
	return nil
}

// ftsPendingBuffered reports a non-empty full-text buffer; with pinned, one
// that a savepoint opening now would pin a second generation of.
func (db *db) ftsPendingBuffered(pinned bool) bool {
	for _, c := range db.ftsDirty {
		for _, fx := range c.ftsTouched {
			if pinned {
				if fx.pending.wouldPinSecond() {
					return true
				}
			} else if !fx.pending.empty() {
				return true
			}
		}
	}
	return false
}

// flushFtsBeforeStmt runs before the savepoint of a document write opens,
// which no flush precedes as a rule (newSavepointTx): the buffers the
// savepoint would pin a second generation of are flushed, atomically.
//
// A buffer has a parked generation only while a write is in progress whose
// savepoint found it non-empty, and a flush has happened inside that
// write: this write is then nested in that one — made by its modifier —
// and what the buffer holds now was all buffered inside it. A savepoint
// opened over that would pin it as the outer one pins the parked
// generation, and a spill inside this write would park it too: two parked
// generations and a live one, three caps. Flushed here instead, the live
// generation is written inside the outer write's scope, whose rollback
// un-writes it whole, so nothing has to keep it; this write's savepoint
// opens over an empty buffer and parks nothing. One parked generation and
// one live one are the most a buffer holds.
//
// This is FTS5's flush in xSavepoint (fts5_main.c fts5SavepointMethod),
// kept for the one case where the journal alone would not hold the bound.
func (db *db) flushFtsBeforeStmt(tx *btree.WriteTx) error {
	if len(db.ftsDirty) == 0 || !db.ftsPendingBuffered(true) {
		return nil
	}
	return db.flushFtsPendingAtomicOf(tx, true)
}

// flushFtsPendingAtomic is flushAllFtsPending for a flush the transaction
// outlives — before a savepoint, before a read: it runs inside a B-tree
// savepoint of its own. A flush that fails part way is rolled back to it,
// so the B-tree holds none of it and the buffers all of it: the error is
// the caller's, the transaction is as it was, and a later flush — the
// commit's — writes the buffers again. Without the savepoint the vocab
// deltas the failed flush had applied would be applied a second time (a df
// too high, or a term deleted from the vocabulary while documents hold it).
//
// FTS5 has no such undo and needs none: its flush writes a new segment and
// links it into the structure record last (fts5_index.c fts5FlushOneHash,
// fts5StructureWrite), so a failed flush leaves pages nothing refers to; it
// keeps the error instead, and every later flush fails with it until the
// pending data is discarded (Fts5Index.flushRc, fts5IndexFlush,
// fts5IndexDiscardData). The flush here rewrites chunks and df counts in
// place, so what a failed one wrote has to go — and once it is gone nothing
// is left to fail a retry for. Only if the undo itself fails is the error
// kept as FTS5 keeps it (db.ftsFlushErr): every later flush and the commit
// fail with it.
//
// The savepoint has a cost: until it is released the pager holds a copy of
// every existing page the flush rewrites (pager.getWritablePage) — measured
// for a near-cap buffer of 4 KiB documents at 618 pages (2.4 MiB) into an
// empty index and 5,316 pages (20.8 MiB) into one holding 5,000 such
// documents.
func (db *db) flushFtsPendingAtomic(tx *btree.WriteTx) error {
	return db.flushFtsPendingAtomicOf(tx, false)
}

// flushFtsPendingAtomicOf is flushFtsPendingAtomic of all the buffers, or
// of the pinned ones (flushFtsPending).
func (db *db) flushFtsPendingAtomicOf(tx *btree.WriteTx, pinned bool) (err error) {
	if db.ftsFlushErr != nil {
		return db.ftsFlushErr
	}
	if len(db.ftsDirty) == 0 || !db.ftsPendingBuffered(pinned) {
		return nil
	}
	sp, err := tx.Savepoint()
	if err != nil {
		return err
	}
	undo := func() error {
		if testHookFtsFlushUndo != nil {
			if err := testHookFtsFlushUndo(); err != nil {
				return err
			}
		}
		if err := tx.RollbackToSavepoint(sp); err != nil {
			return err
		}
		return tx.ReleaseSavepoint(sp)
	}
	// A panic out of the flush — the B-tree's, a storage layer's — leaves
	// it half written like an error does, and the caller may recover and go
	// on with the transaction: the flush is undone the same way, and the
	// panic goes on, as a write scope rolls its savepoint back on a panic of
	// its own and re-panics (doWriteScope). The guard is armed until the
	// savepoint is released or rolled back, by a flag, not by the panic's
	// value — a panic(nil) recovers as nil under GODEBUG=panicnil=1 — and it
	// recovers nothing: the panic goes on with its own value. The state is
	// doomed (db.ftsFlushErr) if the undo fails or panics in turn, or if the
	// panic is the undo's of a returned error, or the release's after a
	// flush that ended its buffers' generation, which nothing undoes. FTS5
	// keeps a failed flush's error the same way (Fts5Index.flushRc).
	returned, done := false, false
	defer func() {
		if done {
			return
		}
		undone := false
		if !returned {
			func() {
				defer func() { _ = recover() }()
				undone = undo() == nil
			}()
		}
		if !undone && db.ftsFlushErr == nil {
			db.ftsFlushErr = errors.Join(err, errFtsFlushPanicked)
		}
	}()
	err = db.flushFtsPending(tx, pinned)
	returned = true
	if err == nil {
		if testHookFtsFlushRelease != nil {
			testHookFtsFlushRelease()
		}
		err = tx.ReleaseSavepoint(sp)
		done = true
		return err
	}
	if undoErr := undo(); undoErr != nil {
		db.ftsFlushErr = errors.Join(err, undoErr)
	}
	done = true
	return err
}

// resetAllFtsPending drops the full-text state of the write transaction —
// the buffers of the indexes it buffered into, their savepoint marks and
// parked generations — and empties the lists: at its commit, once flushed,
// at its rollback, and at the start of every write tx, which finds the
// list empty unless a tx ended without either.
func (db *db) resetAllFtsPending() {
	for i, c := range db.ftsDirty {
		for j, fx := range c.ftsTouched {
			fx.pending.resetAll()
			fx.touched = false
			c.ftsTouched[j] = nil
		}
		c.ftsTouched = c.ftsTouched[:0]
		c.ftsDirty = false
		db.ftsDirty[i] = nil
	}
	db.ftsDirty = db.ftsDirty[:0]
}

// errFtsFlushPanicked fails the commit of a transaction in which a flush of
// the full-text buffers, or its undo, panicked, and the flush could not be
// undone.
var errFtsFlushPanicked = errors.New("any-store: a full-text flush panicked and was not undone")

// errFtsPendingLost fails the commit of a transaction whose savepoint
// rollback could not bring back a flushed generation of a full-text buffer
// (ftsPending.savepointRolledBack): an invariant of the buffer is broken,
// and postings buffered before the savepoint are in neither the B-tree nor
// the buffer.
var errFtsPendingLost = errors.New("any-store: full-text pending buffer lost a flushed generation")

// ftsSavepointOpened, ftsSavepointReleased and ftsSavepointRolledBack tell
// the full-text buffers of the transaction that the savepoint with mark sp
// (savepointTx.mark) opened, was released, was rolled back — the B-tree
// rollback done, and the schema log of the scope discarded. They visit the
// indexes the transaction has buffered into; one it first buffers into
// later has no mark of the savepoints open by then, and is reset whole by
// their rollback. These stand where FTS5's xSavepoint, xRelease and
// xRollbackTo do (fts5_main.c); what they do instead of flushing and
// discarding is in fulltext_pending.go.
func (db *db) ftsSavepointOpened(sp uint64) {
	for _, c := range db.ftsDirty {
		for _, fx := range c.ftsTouched {
			fx.pending.savepointOpened(sp)
		}
	}
}

func (db *db) ftsSavepointReleased(sp uint64) {
	for _, c := range db.ftsDirty {
		for _, fx := range c.ftsTouched {
			fx.pending.savepointReleased(sp)
		}
	}
}

func (db *db) ftsSavepointRolledBack(sp uint64) {
	listed := db.ftsDirty[:0]
	for _, c := range db.ftsDirty {
		kept := c.ftsTouched[:0]
		for _, fx := range c.ftsTouched {
			if !fx.pending.savepointRolledBack(sp) && db.ftsFlushErr == nil {
				db.ftsFlushErr = errFtsPendingLost
			}
			// An index the rollback leaves with nothing — no buffer, no
			// parked generation, no mark of a savepoint still open —
			// leaves the list: it joined inside the scope, or holds
			// nothing an enclosing scope would bring back. An index whose
			// build failed is unreachable but from here, and each retry
			// of the build would add another.
			if fx.pending.idle() {
				fx.pending.resetAll()
				fx.touched = false
				continue
			}
			kept = append(kept, fx)
		}
		clear(c.ftsTouched[len(kept):])
		c.ftsTouched = kept
		// A collection left with no index leaves db.ftsDirty: a handle
		// first used inside the scope is unpinned by its rollback, may be
		// closed and evicted, and the next open makes another — each
		// would stay listed.
		if len(kept) == 0 {
			c.ftsDirty = false
			continue
		}
		listed = append(listed, c)
	}
	clear(db.ftsDirty[len(listed):])
	db.ftsDirty = listed
}

// errSavepointRollbackPanicked dooms the full-text state of a transaction
// in which the rollback of a savepoint panicked (savepointWrapper.Rollback).
var errSavepointRollbackPanicked = errors.New("any-store: a savepoint rollback panicked")

// ftsRollbackFailed dooms the transaction's full-text state after the
// B-tree failed to roll a savepoint back: the B-tree may still hold what
// the scope wrote — a flush among it — while the buffers are put back as
// the savepoint found them, and a commit would write them a second time
// (a df counted twice). Every later flush and the commit fail with the
// error (db.ftsFlushErr). SQLite rolls the whole transaction back when it
// cannot close a statement's journal (vdbeaux.c sqlite3VdbeHalt,
// vdbeCloseStatement); this refuses the commit, for the transactions that
// have full-text state only.
func (db *db) ftsRollbackFailed(err error) {
	if db.ftsUsed && db.ftsFlushErr == nil {
		db.ftsFlushErr = err
	}
}

// getIndexInfos reads all index metadata for a collection from the system
// namespace. The scan of the key prefix "idx:<coll>:" also meets the records
// of a collection whose name begins with "<coll>:" — "idx:A:b:c" is index "c"
// of collection "A:b", and index "b:c" of "A" would have the same key — so a
// record is the collection's only when its key is the one its name derives.
func (db *db) getIndexInfos(tx *btree.ReadTx, collName string) ([]IndexInfo, error) {
	prefix := indexKeyPrefix(collName)
	cursor := tx.NewCursor(db.systemNS)
	defer cursor.Close()
	// A Seek error is a real read failure, not "no indexes" — an empty or
	// non-matching prefix leaves the cursor invalid with a nil error.
	if err := cursor.Seek([]byte(prefix)); err != nil {
		return nil, err
	}
	var (
		result []IndexInfo
		p      anyenc.Parser
	)
	for cursor.Valid() {
		key, err := cursor.Key()
		if err != nil {
			return nil, err
		}
		if !strings.HasPrefix(string(key), prefix) {
			break
		}
		val, err := cursor.Value()
		if err != nil {
			return nil, err
		}
		v, err := p.Parse(val)
		if err != nil {
			return nil, &recordDecodeError{err}
		}
		info := IndexInfo{
			Name:   v.GetString("name"),
			Sparse: v.GetBool("sparse"),
			Unique: v.GetBool("unique"),
			Kind:   IndexKind(v.GetInt("kind")),
		}
		if string(key[len(prefix):]) != info.Name {
			// Another collection's index (see above).
			if err := cursor.Next(); err != nil {
				return nil, err
			}
			continue
		}
		if info.Kind == IndexKindFulltext {
			info.Fulltext = &FulltextParams{}
			if fv := v.Get("fulltext"); fv != nil {
				info.Fulltext.B = fv.GetFloat64("b")
				info.Fulltext.K1 = fv.GetFloat64("k1")
				if wv := fv.Get("weights"); wv != nil {
					if wobj, oerr := wv.Object(); oerr == nil {
						weights := map[string]float64{}
						wobj.Visit(func(key []byte, val *anyenc.Value) {
							weights[string(key)] = val.GetFloat64()
						})
						if len(weights) > 0 {
							info.Fulltext.Weights = weights
						}
					}
				}
			}
		}
		for _, fv := range v.GetArray("fields") {
			info.Fields = append(info.Fields, string(fv.GetStringBytes()))
		}
		if IndexKind(v.GetInt("kind")) == IndexKindVector {
			if vv := v.Get("vector"); vv != nil {
				info.Kind = IndexKindVector
				info.Vector = &VectorParams{
					Field:              vv.GetString("field"),
					Dim:                vv.GetInt("dim"),
					Metric:             VectorMetric(vv.GetInt("metric")),
					M:                  vv.GetInt("m"),
					EfConstruction:     vv.GetInt("efc"),
					EfSearch:           vv.GetInt("efs"),
					Quantization:       VectorQuantization(vv.GetInt("quant")),
					Mode:               VectorMode(vv.GetInt("mode")),
					HybridCacheVectors: vv.GetInt("hvc") != 0,
					CompactRatio:       vv.GetFloat64("cr"),
					NList:              vv.GetInt("nlist"),
					NProbe:             vv.GetInt("nprobe"),
					Closure:            vv.GetInt("closure"),
				}
			}
		}
		result = append(result, info)
		if err := cursor.Next(); err != nil {
			return nil, err
		}
	}
	return result, nil
}

// persistedVectorModeRemoved reports that a catalog record describes a vector
// index in a mode this version removed (VectorMode.isRemoved).
func persistedVectorModeRemoved(persisted []byte) bool {
	var p anyenc.Parser
	v, err := p.Parse(persisted)
	if err != nil || IndexKind(v.GetInt("kind")) != IndexKindVector {
		return false
	}
	return VectorMode(v.GetInt("vector", "mode")).isRemoved()
}

// indexDefMatches reports whether a persisted index record (the system-namespace
// value bytes) describes the same definition as info: same fields (order
// significant), same unique and sparse flags. The name is implicitly equal —
// the record was fetched by name. Used to distinguish an idempotent
// EnsureIndex (identical definition) from a conflicting redefinition.
func indexDefMatches(persisted []byte, info IndexInfo) bool {
	var p anyenc.Parser
	v, err := p.Parse(persisted)
	if err != nil {
		return false
	}
	if v.GetBool("unique") != info.Unique || v.GetBool("sparse") != info.Sparse {
		return false
	}
	if IndexKind(v.GetInt("kind")) != info.Kind {
		return false
	}
	fields := v.GetArray("fields")
	if len(fields) != len(info.Fields) {
		return false
	}
	for i, fv := range fields {
		if string(fv.GetStringBytes()) != info.Fields[i] {
			return false
		}
	}
	// Kind-specific params are part of the definition too. Vector indexes have
	// empty Fields and fulltext scoring params don't appear in Fields either, so
	// without these checks ANY same-name redefinition (dim/metric/mode change,
	// different weights) would read as identical and EnsureIndex would silently
	// keep the old index.
	if info.Kind == IndexKindVector && !vectorDefMatches(v.Get("vector"), info.Vector) {
		return false
	}
	if info.Kind == IndexKindFulltext && !fulltextDefMatches(v.Get("fulltext"), info.Fulltext) {
		return false
	}
	return true
}

// vectorDefMatches compares a persisted vector-param record against the given
// VectorParams (nil-safe on both sides; absent numeric fields read as zero,
// matching how zero-valued params are omitted at write time).
func vectorDefMatches(vv *anyenc.Value, p *VectorParams) bool {
	if p == nil {
		p = &VectorParams{}
	}
	var (
		field                                 string
		dim, metric, m, efc, efs, quant, mode int
		hvc                                   bool
		cr                                    float64
		nlist, nprobe, closure                int
	)
	if vv != nil {
		field = vv.GetString("field")
		dim = vv.GetInt("dim")
		metric = vv.GetInt("metric")
		m = vv.GetInt("m")
		efc = vv.GetInt("efc")
		efs = vv.GetInt("efs")
		quant = vv.GetInt("quant")
		mode = vv.GetInt("mode")
		hvc = vv.GetInt("hvc") != 0
		cr = vv.GetFloat64("cr")
		nlist = vv.GetInt("nlist")
		nprobe = vv.GetInt("nprobe")
		closure = vv.GetInt("closure")
	}
	return field == p.Field &&
		dim == p.Dim &&
		metric == int(p.Metric) &&
		m == p.M &&
		efc == p.EfConstruction &&
		efs == p.EfSearch &&
		quant == int(p.Quantization) &&
		mode == int(p.Mode) &&
		hvc == p.HybridCacheVectors &&
		// A NaN ratio is refused for a new index, but an earlier release
		// stored it; NaN != NaN, so two NaNs are compared as the same value.
		(cr == p.CompactRatio || math.IsNaN(cr) && math.IsNaN(p.CompactRatio)) &&
		nlist == p.NList &&
		nprobe == p.NProbe &&
		closure == p.Closure
}

// fulltextDefMatches compares a persisted fulltext-param record against the
// given FulltextParams (nil-safe; absent fields read as zero, matching the
// omit-zero write side).
func fulltextDefMatches(fv *anyenc.Value, p *FulltextParams) bool {
	if p == nil {
		p = &FulltextParams{}
	}
	var b, k1 float64
	weights := map[string]float64{}
	if fv != nil {
		b = fv.GetFloat64("b")
		k1 = fv.GetFloat64("k1")
		if wv := fv.Get("weights"); wv != nil {
			if wobj, oerr := wv.Object(); oerr == nil {
				wobj.Visit(func(key []byte, val *anyenc.Value) {
					weights[string(key)] = val.GetFloat64()
				})
			}
		}
	}
	if b != p.B || k1 != p.K1 || len(weights) != len(p.Weights) {
		return false
	}
	for f, w := range p.Weights {
		pw, ok := weights[f]
		if !ok || pw != w {
			return false
		}
	}
	return true
}

// registerIndex stores index metadata in the system namespace.
//
// If an index with the same name already exists, the persisted definition is
// compared against info: an IDENTICAL definition returns ErrIndexExists (which
// EnsureIndex treats as an idempotent no-op), while a DIFFERENT definition
// (fields / unique / sparse) returns ErrIndexMismatch — a redefinition is never
// applied silently. This mirrors SQLite, where CREATE INDEX never mutates an
// existing object's definition in place; the caller must DROP then CREATE.
//
// A record under the key that stores another index name is not this
// collection's: the key is also the one of a collection whose name continues
// collName past a ":" (see validateCollectionName), and getIndexInfos gives
// the record to that collection alone. It is refused with
// ErrNamespaceExists whatever its definition: taking an identical one
// for this collection's index would let EnsureIndex report an index the
// collection does not have.
func (db *db) registerIndex(tx *btree.WriteTx, collName string, info IndexInfo) error {
	key := indexKey(collName, info.Name)
	// Check if already exists
	if existing, err := tx.Get(db.systemNS, key); err == nil {
		var p anyenc.Parser
		if v, perr := p.Parse(existing); perr == nil {
			if stored := v.GetString("name"); stored != info.Name {
				return fmt.Errorf("any-store: collection %q: index %q: the catalog key %q holds index %q of another collection: %w",
					collName, info.Name, key, stored, btree.ErrNamespaceExists)
			}
		}
		if indexDefMatches(existing, info) {
			return ErrIndexExists
		}
		if persistedVectorModeRemoved(existing) {
			// The likely upgrade path — EnsureIndex of the same name in a
			// supported mode — names the remedy, not just the mismatch.
			return fmt.Errorf("%w: %w", ErrIndexMismatch, ErrVectorIndexUnsupported)
		}
		return ErrIndexMismatch
	} else if !errors.Is(err, btree.ErrKeyNotFound) {
		return err
	}
	var a anyenc.Arena
	obj := a.NewObject()
	obj.Set("name", a.NewString(info.Name))
	fields := a.NewArray()
	for i, f := range info.Fields {
		fields.SetArrayItem(i, a.NewString(f))
	}
	obj.Set("fields", fields)
	if info.Sparse {
		obj.Set("sparse", a.NewTrue())
	}
	if info.Unique {
		obj.Set("unique", a.NewTrue())
	}
	if info.Kind != IndexKindRange {
		obj.Set("kind", a.NewNumberInt(int(info.Kind)))
	} else {
		// The format the entries are built under; see indexFormatVersion.
		obj.Set("v", a.NewNumberInt(indexFormatVersion))
	}
	if info.Kind == IndexKindVector && info.Vector != nil {
		vobj := a.NewObject()
		vobj.Set("field", a.NewString(info.Vector.Field))
		vobj.Set("dim", a.NewNumberInt(info.Vector.Dim))
		vobj.Set("metric", a.NewNumberInt(int(info.Vector.Metric)))
		vobj.Set("m", a.NewNumberInt(info.Vector.M))
		vobj.Set("efc", a.NewNumberInt(info.Vector.EfConstruction))
		vobj.Set("efs", a.NewNumberInt(info.Vector.EfSearch))
		vobj.Set("quant", a.NewNumberInt(int(info.Vector.Quantization)))
		vobj.Set("mode", a.NewNumberInt(int(info.Vector.Mode)))
		if info.Vector.HybridCacheVectors {
			vobj.Set("hvc", a.NewNumberInt(1))
		}
		if info.Vector.CompactRatio != 0 {
			vobj.Set("cr", a.NewNumberFloat64(info.Vector.CompactRatio))
		}
		if info.Vector.NList != 0 {
			vobj.Set("nlist", a.NewNumberInt(info.Vector.NList))
		}
		if info.Vector.NProbe != 0 {
			vobj.Set("nprobe", a.NewNumberInt(info.Vector.NProbe))
		}
		if info.Vector.Closure != 0 {
			vobj.Set("closure", a.NewNumberInt(info.Vector.Closure))
		}
		obj.Set("vector", vobj)
	}
	if info.Kind == IndexKindFulltext && info.Fulltext != nil {
		ft := info.Fulltext
		if ft.B != 0 || ft.K1 != 0 || len(ft.Weights) != 0 {
			fobj := a.NewObject()
			if ft.B != 0 {
				fobj.Set("b", a.NewNumberFloat64(ft.B))
			}
			if ft.K1 != 0 {
				fobj.Set("k1", a.NewNumberFloat64(ft.K1))
			}
			if len(ft.Weights) != 0 {
				wobj := a.NewObject()
				for field, w := range ft.Weights {
					wobj.Set(field, a.NewNumberFloat64(w))
				}
				fobj.Set("weights", wobj)
			}
			obj.Set("fulltext", fobj)
		}
	}
	return tx.Put(db.systemNS, key, obj.MarshalTo(nil))
}

// removeIndex removes index metadata from the system namespace. An already-absent
// key is not an error: a peer (or a racing same-process caller that committed
// between our staleness snapshot and now) may have removed it first. Callers
// rely on this so DropIndex never leaks a raw btree.ErrKeyNotFound.
func (db *db) removeIndex(tx *btree.WriteTx, collName, indexName string) error {
	key := indexKey(collName, indexName)
	if err := tx.Delete(db.systemNS, key); err != nil && !errors.Is(err, btree.ErrKeyNotFound) {
		return err
	}
	return nil
}

// deleteOptionalRecord deletes a record of the system namespace that a
// collection or an index may not have (its config, a sketch, a multikey
// flag). An absent record is not an error; every other error is the
// caller's, so the DDL transaction rolls back and no half of it commits.
func (db *db) deleteOptionalRecord(tx *btree.WriteTx, key []byte) error {
	if err := tx.Delete(db.systemNS, key); err != nil && !errors.Is(err, btree.ErrKeyNotFound) {
		return err
	}
	return nil
}

// moveOptionalRecord moves such a record from one key to another. A record
// that is absent stays absent; one that was read is moved or the error is
// returned: a failed read is not an absent record, and a record deleted
// under the old key and not written under the new one is lost.
func (db *db) moveOptionalRecord(tx *btree.WriteTx, from, to []byte) error {
	val, err := tx.AppendValue(db.systemNS, from, nil)
	if err != nil {
		if errors.Is(err, btree.ErrKeyNotFound) {
			return nil
		}
		return err
	}
	if err = tx.Delete(db.systemNS, from); err != nil {
		return err
	}
	return tx.Put(db.systemNS, to, val)
}

// removeCollection removes collection metadata from the system namespace:
// the collection's key and config, and the idx:, stat_data: and idx_mk:
// records of the indexes in infos. infos is what getIndexInfos returned for
// collName in this transaction, the list Drop deletes the index namespaces
// from: the records and the namespaces that go are those of one set of
// indexes, the collection's own. The key prefix "idx:<coll>:" is not that
// set, it also holds the records of a collection named "<coll>:..." (see
// validateCollectionName).
func (db *db) removeCollection(tx *btree.WriteTx, collName string, infos []IndexInfo) error {
	tx.MarkSchemaChanged()
	// Remove collection key
	if err := tx.Delete(db.systemNS, collKey(collName)); err != nil {
		return err
	}
	for _, info := range infos {
		if err := tx.Delete(db.systemNS, indexKey(collName, info.Name)); err != nil {
			return err
		}
		// The per-index sketch and multikey records too. The sketch is keyed
		// by collection name; the multikey flag is keyed by the namespace
		// name.
		if err := db.deleteOptionalRecord(tx, sketchKey(collName, info.Name)); err != nil {
			return err
		}
		if err := db.deleteOptionalRecord(tx, multikeyKey(indexNsName(collName, info.Name))); err != nil {
			return err
		}
	}
	// Remove collection config
	return db.deleteOptionalRecord(tx, collConfigKey(collName))
}

// renameCollection renames a collection: the catalog metadata in the system
// namespace AND every btree namespace derived from the collection name (data,
// per-index) are re-keyed in one transaction.
func (db *db) renameCollection(tx *btree.WriteTx, oldName, newName string) error {
	if oldName == newName {
		return nil
	}
	if err := validateCollectionName(newName); err != nil {
		return err
	}
	// Reject a rename onto an existing collection instead of silently
	// overwriting its catalog entry. Read-your-writes through the write tx
	// also covers a collection created earlier in the same tx.
	if _, err := tx.Get(db.systemNS, collKey(newName)); err == nil {
		return ErrCollectionExists
	} else if !errors.Is(err, btree.ErrKeyNotFound) {
		return err
	}

	// Enumerate the on-disk index metadata BEFORE the idx: keys move (the
	// same source Drop uses, for the same reason). The namespaces renamed and
	// the records moved below are those of this one list: the collection's
	// own indexes, not every record under the key prefix "idx:<oldName>:".
	infos, err := db.getIndexInfos(&tx.ReadTx, oldName)
	if err != nil {
		return err
	}
	// Refuse, before anything is renamed, a new name under which the catalog
	// key of one of the indexes is taken: idx:<newName>:<index> is also the
	// key of an index of a collection whose name continues newName past a
	// ":", or begins it up to one (see validateCollectionName). registerIndex
	// refuses to create such a pair; a rename must not build one by writing
	// over the other collection's record. The namespace renames below do not
	// catch it when the two indexes are of different kinds ("ix:", "ftx:",
	// "vix:"). The key can also hold another index of this same collection,
	// when one name continues the other past a ":" ("A" with indexes "c" and
	// "b:c" renamed to "A:b": "c" would move to the key "b:c" leaves). That
	// is refused too: the moves below are not ordered to free a key before
	// it is written, and in the wrong order an index's record would be lost.
	// The index's stat_data: and idx_mk: targets are read too. They derive
	// from the same "<coll>:<index>" string as its idx: key, and a healthy
	// file holds them only beside their idx: record, so one found where the
	// idx: key is free is left from damage: it is refused, not written over
	// or adopted (a stale "scalar" multikey flag would make tight seeks drop
	// documents). For the same reason a side target is a record of one of the
	// collection's own indexes only when its idx: target is, which the first
	// check refuses.
	for _, info := range infos {
		key := indexKey(newName, info.Name)
		for _, own := range infos {
			if string(key) == string(indexKey(oldName, own.Name)) {
				return fmt.Errorf("any-store: rename %q -> %q: index %q: the catalog key %q holds the collection's own index %q, which the rename would move to %q: %w",
					oldName, newName, info.Name, key, own.Name, indexKey(newName, own.Name), btree.ErrNamespaceExists)
			}
		}
		existing, gerr := tx.AppendValue(db.systemNS, key, nil)
		if gerr == nil {
			var p anyenc.Parser
			if v, perr := p.Parse(existing); perr == nil {
				return fmt.Errorf("any-store: rename %q -> %q: index %q: the catalog key %q holds index %q of another collection: %w",
					oldName, newName, info.Name, key, v.GetString("name"), btree.ErrNamespaceExists)
			}
			return fmt.Errorf("any-store: rename %q -> %q: index %q: the catalog key %q is taken: %w",
				oldName, newName, info.Name, key, btree.ErrNamespaceExists)
		}
		if !errors.Is(gerr, btree.ErrKeyNotFound) {
			return gerr
		}
		for _, side := range [][]byte{sketchKey(newName, info.Name), multikeyKey(indexNsName(newName, info.Name))} {
			taken, herr := tx.Has(db.systemNS, side)
			if herr != nil {
				return herr
			}
			if taken {
				return fmt.Errorf("any-store: rename %q -> %q: index %q: the catalog key %q is taken: %w",
					oldName, newName, info.Name, side, btree.ErrNamespaceExists)
			}
		}
	}
	tx.MarkSchemaChanged()

	// Data namespace: hard error if missing — "renaming" only the metadata of
	// a contents-less collection would recreate the pre-fix half-rename breakage.
	if err = tx.RenameNamespace(oldName, newName); err != nil {
		if errors.Is(err, btree.ErrNamespaceExists) {
			return fmt.Errorf("rename %q -> %q: target namespace already exists: %w", oldName, newName, ErrCollectionExists)
		}
		if errors.Is(err, btree.ErrNamespaceNotFound) {
			return fmt.Errorf("rename %q -> %q: data namespace missing (collection likely broken by a pre-fix rename): %w", oldName, newName, err)
		}
		return err
	}
	// Per-index namespaces. Absent ones are tolerated like Drop tolerates
	// them: a missing namespace means the index is already broken (legacy
	// pre-fix rename) or backend-dependent (HNSW has no :cb/:cell, IVF no
	// :adj); failing the whole rename wouldn't repair it.
	renameNs := func(from, to string) error {
		if nsErr := tx.RenameNamespace(from, to); nsErr != nil && !errors.Is(nsErr, btree.ErrNamespaceNotFound) {
			return nsErr
		}
		return nil
	}
	for _, info := range infos {
		switch {
		case isFulltext(info):
			fromNames := ftsIndexNames(oldName, info.Name)
			toNames := ftsIndexNames(newName, info.Name)
			for i := range fromNames {
				if err = renameNs(fromNames[i], toNames[i]); err != nil {
					return err
				}
			}
		case info.Kind == IndexKindVector:
			fromPrefix := vectorIndexNsPrefix(oldName, info.Name)
			toPrefix := vectorIndexNsPrefix(newName, info.Name)
			for _, suf := range vectorIndexNsSuffixes {
				if err = renameNs(fromPrefix+suf, toPrefix+suf); err != nil {
					return err
				}
			}
		default:
			if err = renameNs(indexNsName(oldName, info.Name), indexNsName(newName, info.Name)); err != nil {
				return err
			}
		}
	}

	// Move the collection key, preserving the identity token in its value —
	// cached handles (local and peer) recognise the renamed collection is a
	// different one than any later same-named creation.
	catalogID, err := tx.AppendValue(db.systemNS, collKey(oldName), nil)
	if err != nil {
		return err
	}
	if err = tx.Delete(db.systemNS, collKey(oldName)); err != nil {
		return err
	}
	if err = tx.Put(db.systemNS, collKey(newName), catalogID); err != nil {
		return err
	}

	// Rename collection config: it holds the primary key, and a collection
	// that lost it reopens under the default one.
	if err = db.moveOptionalRecord(tx, collConfigKey(oldName), collConfigKey(newName)); err != nil {
		return err
	}

	// Move the index records. Each is read under the key getIndexInfos found
	// it at, in this transaction: an absent one is an error, not skipped.
	for _, info := range infos {
		oldKey := indexKey(oldName, info.Name)
		val, err := tx.AppendValue(db.systemNS, oldKey, nil)
		if err != nil {
			return err
		}
		if err = tx.Delete(db.systemNS, oldKey); err != nil {
			return err
		}
		if err = tx.Put(db.systemNS, indexKey(newName, info.Name), val); err != nil {
			return err
		}
		// The per-index sketch and multikey records derive from the collection
		// name too; leaving them behind would orphan them AND let a later
		// rename back resurrect a stale record — for the multikey flag that
		// means tight seeks against an index that has since seen arrays,
		// i.e. silently dropped docs. Moved (delete+put), never copied.
		if err = db.moveOptionalRecord(tx, sketchKey(oldName, info.Name), sketchKey(newName, info.Name)); err != nil {
			return err
		}
		if err = db.moveOptionalRecord(tx, multikeyKey(indexNsName(oldName, info.Name)), multikeyKey(indexNsName(newName, info.Name))); err != nil {
			return err
		}
	}
	return nil
}

// recordDecodeError is the error of a record of the catalog (a
// collection's config, an index definition) that was read and does not
// decode. Its text and its chain are the parser's; it tells such a record
// from a read that failed (CopyToLatestFormat's verification of its copy).
type recordDecodeError struct{ err error }

func (e *recordDecodeError) Error() string { return e.err.Error() }
func (e *recordDecodeError) Unwrap() error { return e.err }

// loadCollConfig loads per-collection config from the system namespace.
func (db *db) loadCollConfig(tx *btree.ReadTx, collName string) (collConfig, error) {
	var cfg collConfig
	data, err := tx.AppendValue(db.systemNS, collConfigKey(collName), nil)
	if err != nil {
		if errors.Is(err, btree.ErrKeyNotFound) {
			return cfg, nil // no config stored — use defaults
		}
		return cfg, err
	}
	var p anyenc.Parser
	val, err := p.Parse(data)
	if err != nil {
		return cfg, &recordDecodeError{err}
	}
	cfg.Compression = Compression(val.GetInt("compression"))
	cfg.PrimaryKey = val.GetString("primaryKey")
	return cfg, nil
}

// listCollectionNames returns sorted collection names from system namespace
func (db *db) listCollectionNames(tx *btree.ReadTx) ([]string, error) {
	cursor := tx.NewCursor(db.systemNS)
	defer cursor.Close()
	prefix := []byte("coll:")
	if err := cursor.Seek(prefix); err != nil {
		return nil, err
	}
	var names []string
	for cursor.Valid() {
		key, err := cursor.Key()
		if err != nil {
			return nil, err
		}
		if !strings.HasPrefix(string(key), "coll:") {
			break
		}
		names = append(names, string(key[5:]))
		if err := cursor.Next(); err != nil {
			return nil, err
		}
	}
	sort.Strings(names)
	return names, nil
}
