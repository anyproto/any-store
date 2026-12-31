package btree

// Pager manages page I/O, the page cache, and coordinates with the WAL.
// Modeled after SQLite's pager.c.
//
// The pager is the layer between the B-tree and the file system. It provides:
//   - Reading pages from the database file or WAL
//   - Writing dirty pages through the WAL
//   - Page cache management
//   - Transaction commit/rollback coordination

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"
)

// pagerState represents the pager's state machine.
type pagerState int32

const (
	pagerOpen   pagerState = iota // File opened, no transaction
	pagerReader                   // Read transaction active
	pagerWriter                   // Write transaction active
	pagerError                    // Error state, requires rollback
)

// spillFlag constants control when the pagerStress callback is inhibited.
// Modeled after SQLite's SPILLFLAG_* constants (pager.c:447-449).
const (
	spillFlagOff      uint8 = 0x01 // Never spill cache (user request)
	spillFlagRollback uint8 = 0x02 // Currently rolling back, suppress spill
)

// masterStore is the authoritative page store for InMemory databases.
// It replaces the database file as the "disk" backing, holding checkpointed
// page data that has been flushed from the WAL. Protected by a RWMutex so
// readers can access checkpointed pages concurrently with checkpoint writes.
type masterStore struct {
	mu    sync.RWMutex
	pages map[uint32][]byte // pgno -> page data copy
	last  uint32            // no page above it is in pages
}

// readPageInto copies the page data for pgno into dst. Returns true if found.
func (ms *masterStore) readPageInto(pgno uint32, dst []byte) bool {
	ms.mu.RLock()
	src, ok := ms.pages[pgno]
	if ok {
		copy(dst, src)
	}
	ms.mu.RUnlock()
	return ok
}

// writePage stores a copy of src as the page data for pgno.
func (ms *masterStore) writePage(pgno uint32, src []byte) {
	ms.mu.Lock()
	if existing, ok := ms.pages[pgno]; ok {
		copy(existing, src)
	} else {
		data := make([]byte, len(src))
		copy(data, src)
		ms.pages[pgno] = data
		ms.last = max(ms.last, pgno)
	}
	ms.mu.Unlock()
}

// truncate drops the pages above nPage (~ the truncate of a checkpoint,
// wal.c:2322-2325). Nobody reads them any more.
// DRIFT: an in-memory database gives the pages it no longer has back at a checkpoint; SQLite drops them as the transaction ends (pager.c:2134). See docs/btree/NOTES.md#drift-122-inmemory-masterstore-disk-emulation-undocumented
func (ms *masterStore) truncate(nPage uint32) {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	for ; ms.last > nPage; ms.last-- {
		delete(ms.pages, ms.last)
	}
}

// pager manages database pages, cache, and WAL interaction.
type pager struct {
	mu          sync.RWMutex
	file        fileHandle
	wal         *wal
	writerCache *pcache

	// writerOpMu serializes pager write operations (commit, rollback) so
	// that DB.Close can safely force-rollback an abandoned transaction
	// without racing with a concurrent commit. Per-connection pcache has
	// no mutex, so this pager-level lock is the serialization point.
	writerOpMu sync.Mutex
	// wgate counts the write transaction's calls in flight, so that DB.Close
	// can wait for the one running before it ends the transaction and tears
	// the pager down. See writerGate.
	wgate writerGate
	// lentMu guards what is left of a write transaction that DB.Close ended
	// under its goroutine: the stacks of its cursors and lent, the page
	// buffers those cursors had lent out. See destroyEndedWriterCache.
	lentMu      sync.Mutex
	lent        map[*page]lentPage
	master      *masterStore // InMemory "disk" — holds checkpointed page data
	temp        *tempStore   // a temporary database's file, nil in any other (openTemp)
	header      dbHeader
	pageSize    uint32
	path        string // the database's full name once open has run (FullPathname)
	usableSize_ int    // pageSize - ReservedSpace; immutable after open, safe for concurrent reads
	// tableLeaf is the file's leaf-cell rule: set, leaf cells use the table-leaf
	// payload limit (schema format 6 and later); clear, the index rule. Fixed by
	// the header at open (setLeafRule); atomic because a backup into this
	// handle can replace the header while readers are open.
	tableLeaf atomic.Bool
	// schemaFormat is the header's schema format as of open, for DB.SchemaFormat.
	schemaFormat atomic.Uint32
	// createFormat is Options.SchemaFormat: the schema format newPage1 writes,
	// 0 for the current one.
	createFormat uint32
	dbSize       atomic.Uint32 // database size in pages (atomic: writer increments, readers bounds-check)
	state        atomic.Int32  // pagerState

	// noWalCommitSize memoizes the database file's size for readers whose
	// snapshot header carries no committed size. See effectiveReaderDbSize.
	noWalCommitSize atomic.Pointer[noWalCommitSize]

	// The balance counters are for tests; nothing depends on them.
	//
	// balanceQuickDispatchCount counts the calls of balanceQuick that wrote the
	// new page.
	balanceQuickDispatchCount atomic.Int64

	// balanceNonrootDispatchCount counts the calls of balanceNonroot,
	// deleteRebalanceDispatchCount those for an underfull page, that is, without
	// an overflow cell.
	balanceNonrootDispatchCount  atomic.Int64
	deleteRebalanceDispatchCount atomic.Int64

	// lastBalanceNOld and lastBalanceNNew are the number of pages before and
	// after the most recent balanceNonroot. After a cascade that is the topmost
	// level.
	lastBalanceNOld atomic.Int64
	lastBalanceNNew atomic.Int64

	// maxBalanceNUp is the largest number of cells one balance handed to a
	// parent without room for them.
	maxBalanceNUp atomic.Int64

	// Savepoint support: snapshots of dirty pages at savepoint boundaries
	savepoints []savepointState

	// cursors is the writer's open cursors (BtShared.pCursor, btreeInt.h):
	// the list saveAllCursors walks before a tree changes under them.
	// Writer-goroutine only, like the writer cache they pin; reset as the
	// write transaction ends. A reader's cursors are never on it.
	cursors *Cursor
	// schemaSeq counts the trees created and dropped in the write
	// transaction; createdRoots are the roots created, with the count as
	// they were. A savepoint records the count as it opens: its rollback
	// revives the cursors a later drop tripped and ends the cursors on a
	// later-created root (SQLite trips every cursor on the rollback of a
	// savepoint that changed the schema, vdbe.c OP_Savepoint).
	schemaSeq    uint64
	createdRoots []createdRoot

	// savedHeader is a snapshot of the database header at the start of the
	// write transaction, used to restore p.header on rollback (fix 5.2).
	savedHeader dbHeader

	// headerStale is set while a peer's commit or checkpoint has been
	// detected at write begin and p.header / p.dbSize have not yet been
	// re-read from the committed page 1. It stays set across a failed
	// refresh, so the next beginWrite retries the refresh whatever the WAL
	// layer's own change detection says. Owned by the writer (read and
	// written only under the WAL write lock, in beginWrite).
	headerStale bool

	// WAL snapshot for the current write transaction (set atomically).
	// Readers use per-tx walMaxFrame instead.
	walMaxFrame atomic.Uint32

	// savedWalFrame is the WAL frame count at beginWrite() time.
	// Used to roll back spilled frames on transaction rollback.
	// Atomic because rollbackForClose reads it without the writer lock
	// while beginWrite may be writing it concurrently.
	savedWalFrame atomic.Uint32

	// savedWalCksum1/2 are the WAL cumulative checksums at beginWrite() time.
	// Must be restored on rollback so the next transaction's frames have
	// correct checksums when overwriting spill positions.
	savedWalCksum1 uint32
	savedWalCksum2 uint32

	// savedWalGen is the log generation savedWalFrame and the checksums
	// were taken in (wal.pos). They are read through walBase and
	// walBaseFrame only: once the
	// writer has started the log over inside the transaction, they name
	// frames of the previous generation.
	savedWalGen atomic.Uint64

	// savedDbSize is p.dbSize at beginWrite() time: the page count the
	// transaction began with, which rollback and pagerError restore. It is
	// not always the header's DatabaseSize: an untrusted header size (0, or
	// a legacy VersionValidFor of 0) gives way to the pager's count
	// (lockBtreePageCount).
	savedDbSize uint32

	// dbFileVers is page 1's change counter (bytes 24..27) as last read from
	// the WAL or the database file, or restored by a savepoint rollback:
	// SQLite's Pager.dbFileVers (pager.c:670), set by readDbPage
	// (pager.c:3047-3065) and pager_playback_one_page (pager.c:2481-2484).
	// A schema format 6 commit that writes page 1 stores dbFileVers+1 in
	// the change counter and in VersionValidFor (pager_write_changecounter,
	// pager.c:3084-3097). Atomic: the writer owns it, but a page getter may
	// load page 1 from another goroutine.
	dbFileVers atomic.Uint32

	// savedCommitNPage is the committed size at beginWrite() time, the size
	// half of the committed position (walIndex.mxCommitFrame). A failed
	// commit restores the position as (walBase().frame, savedCommitNPage).
	savedCommitNPage uint32

	// doNotSpill is a bitmask of spillFlag* constants that inhibit the
	// pagerStress callback. Modeled after SQLite's Pager.doNotSpill (pager.c:648).
	doNotSpill uint8

	// inProcess uses heap-backed shm (faster, single-process only)
	inProcess bool

	disableCheckpointOnClose bool

	// closeCheckpointed is set by close when it was the last client's close
	// and its checkpoint completed: the arm of sqlite3WalClose that sets
	// isDelete (wal.c:2531-2540). Every commit is then in the synced database
	// file, and no other process was attached to add one. Read after close.
	// An in-memory pager never sets it: the branch that does is the one for
	// a database file.
	closeCheckpointed bool
	// onCloseCheckpointed, when set, is run by close once it has set
	// closeCheckpointed, while it still holds the exclusive lock on the
	// database file: no other process can attach, and so none can commit,
	// before it returns. DB.CloseCheckpointed sets it.
	onCloseCheckpointed func()

	// registryKey is the key this handle holds in openDBs from open until
	// close, "" when it holds none; registryPath is the absolute path the
	// key falls back to; unstableLocked is set while this open holds
	// unstableOpenMu.
	registryKey    string
	registryPath   string
	unstableLocked bool
	unstableVolume bool // emptyFileInodeUnstable of the file

	// secondFiles are descriptors of the file that its handle closes with its
	// own (closeSecond). openDBsMu guards them.
	secondFiles []fileHandle

	// look is set for a pager that is no handle, and only looks at a file under its
	// lock (headerErrorOfUnwritableFile, OpenAsDatabase). It is closed when the
	// look has ended: an open of the file waits for that, and is not refused.
	look chan struct{}

	// fill, if not nil, makes open a VACUUM INTO: it creates the database or
	// fails, fill writes all of its pages into file, and open returns with the
	// file closed again (createFilled). No WAL is opened.
	fill func() error

	// noCommitSync skips fdatasync on WAL commit (deferred durability)
	noCommitSync bool

	// inMemory keeps the entire database in memory with no files on disk
	inMemory bool

	// Reusable slice for collecting dirty pages during commit
	dirtyBuf []*page

	// leafBuf and leafCells are the memory of collectLeafCells: SQLite's
	// Pager.pTmpSpace. balScratch is the balancer's (takeBalanceScratch).
	leafBuf    []byte
	leafCells  []cellRef
	balScratch *balanceScratch

	// backups is the list of in-flight online backups reading from this
	// pager. ~ Pager.pBackup (singly-linked list head in SQLite). Go slice
	// is simpler since we never insert from callback context.
	backups   []*Backup
	backupsMu sync.Mutex

	// backupOwed is set while the open write transaction owes the attached
	// backups something: it sent them a spilled page, which is not committed
	// yet, or it is committing and has not sent them the commit's pages.
	// The commit clears it once every page is sent; any other way out of
	// the transaction restarts the backups instead (dischargeBackups).
	// SQLite needs no such flag: its rollback restarts the backups
	// (pager.c:3139), so does its error cleanup (pager_reset, pager.c:1912),
	// and nothing unwinds past a commit. Atomic: Close's rescue of an
	// abandoned writer reads it from the closing goroutine.
	backupOwed atomic.Bool
	spillBuf   [1]*page // pagerStress's argument to dispatchBackupUpdate

	// errCode is the error that put the open write transaction in
	// pagerError (Pager.errCode, pager.c:1947-1960): every page fetch, every
	// write operation and the commit return it until the rollback, which
	// clears it. Owned by the writer's goroutine, like the cache.
	errCode error

	// testOwner is the DB this pager belongs to, for the test seam's hooks.
	testOwner *DB

	// hasContent tracks pages that were freed as freelist leaf pages during
	// the current write transaction. When such a page is re-allocated from
	// the freelist, it must NOT use the NOCONTENT optimization because the
	// page's prior content may need to be preserved for savepoint rollback.
	// Matches SQLite's BtShared.pHasContent bitvec (btree.c:617-685).
	//
	// Without this, a page freed and re-allocated within the same transaction
	// after a savepoint would lose its original content: allocateFromFreelist
	// would use getPageNoContent (skipping savepoint journaling). On savepoint
	// rollback the page content is not restored, leading to corrupt overflow
	// chains.
	// This is the exact bug from SQLite ticket 7f7f8026eda387d544b.
	hasContent map[uint32]bool

	// pagePool recycles page objects with their data buffers for uncached
	// (MVCC snapshot) pages, avoiding per-read-transaction heap allocations.
	// Inspired by SQLite's pcache1 free-list recycling (pcache1.c:429-465).
	pagePool sync.Pool

	// openDev / openIno capture the (device, inode) identity of the live DB
	// file at open time. openIdentOK reports whether that identity could be
	// obtained from the OS (false on non-unix / VFS-injected files where no
	// real inode is available). databaseIsUnmoved compares the current
	// on-disk identity against these to detect a file renamed/unlinked/
	// relinked out from under the open fd, mirroring SQLite's
	// SQLITE_FCNTL_HAS_MOVED check (databaseIsUnmoved pager.c:4142-4159 →
	// fileHasMoved os_unix.c:1623-1632). Captured once in pager.open; never
	// mutated afterwards, so no synchronization is needed (close holds p.mu).
	openDev     uint64
	openIno     uint64
	openIdentOK bool

	// useSlab is set once by btree.Open from Options.UsePageSlab.
	// Local bool — no atomic/global reads on hot path.
	useSlab bool

	// closeInvalidated is set by rollbackForClose when DB.Close force-rolls
	// back an in-flight write transaction. Writer-state guards consult it via
	// writeStateErr so the abandoned writer goroutine observes ErrClosed
	// rather than ErrReadOnly. Never cleared: once Close has invalidated the
	// writer, the database is closing for good.
	closeInvalidated atomic.Bool

	// mmapSize caps the DB-file mmap region. 0 disables. Populated
	// from Options.MmapSize at open time; passed to newDBMmap. See
	// mmap_db.go.
	mmapSize int64

	// dbMmap is the optional mmap-backed DB-file reader. nil or
	// disabled on platforms without mmap support / when mmapSize==0.
	// See mmap_db.go.
	dbMmap *dbMmap

	// writerWalSlot is the writer's WAL reader slot number, stored here
	// so Close can release it when force-rolling back an abandoned WriteTx.
	// Written by BeginWrite before pager.beginWrite() (which stores
	// pagerWriter atomically), so it is visible to Close after observing
	// pagerWriter via state.Load() (Go memory model: sequenced-before →
	// happens-before the atomic store, synchronized-with the atomic load).
	writerWalSlot int

	// BEGIN ENCRYPTION
	// codec, when non-nil, encrypts pages before file/WAL writes and
	// decrypts them after reads. Installed once at Open and immutable
	// thereafter. Safe for concurrent use across the writer and readers.
	codec Codec
	// onIntegrityError is this database's Options.OnIntegrityError, set
	// with the codec in installCodec and immutable thereafter. Every
	// decrypt this pager makes (and its WAL's, which gets a copy) passes it
	// to the codec, which may serve other databases too and keeps no hook
	// of its own; the integrity sweep calls it directly.
	onIntegrityError integrityHook
	// keySalt is the KDF salt the codec was keyed with at Open: read from
	// the main file's header, or drawn for a new encrypted file; zero
	// without encryption and in memory. It is part of the key setup, as
	// SQLCipher's ctx->kdf_salt is, which is read once from the main file
	// (sqlcipher.c:1392-1409): every write of page 1 carries it
	// (encryptPageWithCodec, also in the WAL, which gets a copy, and the
	// WAL's checkpoint into the main file), and no image of page 1 sets it
	// (adoptHeader).
	keySalt [SaltLen]byte
	// keyed reports a codec made from the caller's key (Options.Key,
	// Options.Passphrase or Options.Codec), as opposed to none or the
	// checksum codec. Set by Open's codec settle; the open of a keyed file
	// proves the key on page 1 (readPage1AtOpen).
	keyed bool
	// codecScratch is a reusable page-sized scratch buffer used on the
	// writer side (createPage1, getPageWriter, wal.writeFrame, tempStore)
	// to hold ciphertext while the source plaintext stays live in the pcache.
	// Allocated once in installCodec; reused for the pager's lifetime.
	// Safe to share because all its users are writer-serialized
	// (single-writer invariant). Reader paths cannot use this buffer
	// because multiple read transactions may run concurrently.
	// Modeled after SQLCipher's codec_ctx->buffer (crypto_impl.c).
	codecScratch []byte
	// codecAEAD holds the nonce/AAD scratch for writer-side codec calls,
	// and the nonce pool that createPage1's page-1 encrypt and a temporary
	// database's file (tempStore) draw from: this pager's own, never shared
	// with another database that has the same codec. Heap-allocated as part
	// of the pager struct; passed by pointer so the crypto/cipher.AEAD
	// interface calls don't force per-call escape.
	codecAEAD aeadScratch
	// settleCodec, when set, installs the codec that goes with the database
	// header given, or with a file that has no database yet (nil). open
	// calls it with the DB-file lock held, on the header it read under that
	// lock, and before it asks for the exclusive lock to create a database;
	// a call that finds the codec built for the salt the file carries (for
	// a file with no database, a salt drawn for a new file) does nothing.
	// Set by Open for a file-backed database.
	settleCodec func(hdr *dbHeader) error
	// END ENCRYPTION
}

// savepointState captures the state needed to rollback to a savepoint.
type savepointState struct {
	id        int
	schemaSeq uint64            // pager.schemaSeq as the savepoint opened
	pages     map[uint32][]byte // pgno -> copy of page data before modification
	dbSize    uint32
	// walHdr captures the WAL frame count + cumulative checksums at savepoint
	// time. Only three fields of the hdr are consulted on rollback:
	//   - mxFrame: truncate-back target for spill frames
	//   - aFrameCksum[0], aFrameCksum[1]: running checksum chain restoration
	// The remaining fields (nPage, salt, aCksum, isInit, ...) match the
	// enclosing transaction's hdr and are stored for completeness/debugging
	// only; rollbackToSavepoint does not read them. This widening from the
	// earlier scalar `walFrame/walCksum1/walCksum2` triplet keeps the
	// savepoint's WAL snapshot a peer of the tx-level walHdr — see
	// rollbackToSavepoint in pager.go.
	walHdr WalIndexHdr
	// walGen is the log generation walHdr's frame count and checksums were
	// taken in; rollbackToSavepoint reads them through wal.base
	// (sqlite3WalSavepoint's aWalData[3] = nCkpt, wal.c:3814).
	walGen uint64
	header dbHeader // snapshot of database header at savepoint time (fix 9.3)
}

// BusyTimeout is how long a transaction begin or a checkpoint waits, through
// its busy handler, for a lock another process holds.
const BusyTimeout = 5 * time.Second

// newPager creates a new pager for the given database path.
// purgeable controls whether the page cache can evict pages (false for InMemory databases).
// DRIFT: no mxPgno / SQLITE_FULL max-page-count guard in page getters See docs/btree/NOTES.md#drift-8-max-page-count-sqlite-full-enforcement-absent
func newPager(path string, pageSize uint32, cacheSize int, purgeable bool) *pager {
	p := &pager{
		path:     path,
		pageSize: pageSize,
		// useSlab defaults to false; set by btree.Open from Options.UsePageSlab.
		writerCache: newPcache(int(pageSize), cacheSize, purgeable),
	}
	p.writerCache.xStress = p.pagerStress
	p.wgate = newWriterGate()
	return p
}

// readDBPage fills buf with the contents of pgno from the DB file.
// Tries the mapping first; what it does not hold (disabled, past its limit,
// or not in the file) is read with ReadAt. Matches SQLite's
// getPageMMap → getPageNormal gate (pager.c:5641-5706).
//
// The caller reads the page only when it is within the snapshot's page
// count. A read that does not return the whole page with no error is
// judged by dbFileReadErr, and only then: a page the file holds only in
// part is damage, a read that came up short of bytes the file holds is
// that read's error, and any other failure of the read is returned as it
// is. A read from the mapping is always whole (dbMmap.remap has the reason).
func (p *pager) readDBPage(pgno uint32, buf []byte) error {
	if p.file == nil {
		return fmt.Errorf("btree: db file closed")
	}
	offset := int64(pgno-1) * int64(p.pageSize)

	if end := offset + int64(len(buf)); p.dbMmap.mayHold(end) {
		if p.dbMmap.readAt(buf, offset) {
			return nil
		}
		// Miss: nothing is mapped yet, or the file may have grown.
		if err := p.dbMmap.remap(end); err != nil {
			return err
		}
		if p.dbMmap.readAt(buf, offset) {
			return nil
		}
		// Still a miss: past the end of the file, or the mapping
		// failed. Fall through to ReadAt — matches SQLite's "continue
		// accessing the database using the xRead() and xWrite()
		// methods" (os_unix.c:5581-5583).
	}

	n, err := p.file.ReadAt(buf, offset)
	if err != nil || n < len(buf) {
		return p.dbFileReadErr(pgno, len(buf), n, err)
	}
	return nil
}

// errPageCutShort is the error of a read of a page within the database's
// page count that the database file holds only in part, or not at all: the
// file ends inside or before it. It matches ErrCorrupt.
var errPageCutShort = nestedError("btree: the database file ends inside a page of the database", ErrCorrupt)

// dbFileReadErr judges a read of size bytes of page pgno from the database
// file that did not return them all with no error: ReadAt returned n bytes
// and err. It runs only then, so a read that succeeds pays nothing for it.
//
//   - All size bytes with io.EOF, which ReadAt may return for a read that
//     ends at the end of the file: the read succeeded, nil.
//   - Fewer, with io.EOF, io.ErrUnexpectedEOF or no error: the file's size
//     decides (Stat, on the descriptor). When the file holds the page's
//     bytes, the read came up short of them on its own, and its error is
//     returned (io.ErrUnexpectedEOF when it gave none): a read that may
//     succeed when it is tried again says nothing about the file. When the
//     file ends inside or before the page, the page is cut short:
//     errPageCutShort, which matches ErrCorrupt. A Stat that fails leaves
//     the read's error.
//   - Any other error is returned as it is.
//
// DRIFT: a page within the database's page count that the database file holds only in part is ErrCorrupt, and a read that came up short of bytes the file holds is the read's error; readDbPage zero-fills both and returns SQLITE_OK. See docs/btree/NOTES.md#drift-7-short-db-file-read-treated-as-hard-error
func (p *pager) dbFileReadErr(pgno uint32, size, n int, err error) error {
	if n >= size && (err == nil || errors.Is(err, io.EOF)) {
		return nil
	}
	if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		return err
	}
	if err == nil {
		err = io.ErrUnexpectedEOF
	}
	info, serr := p.file.Stat()
	if serr != nil {
		return err
	}
	if end := int64(pgno-1)*int64(p.pageSize) + int64(size); info.Size() >= end {
		return err
	}
	return fmt.Errorf("%w: page %d, the file is %d bytes", errPageCutShort, pgno, info.Size())
}

// open opens the database file, initializes the WAL, and recovers if needed.
func (p *pager) open() (err error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.inMemory {
		// In-memory database: no file on disk.
		// Create masterStore to hold checkpointed page data (replaces the DB file).
		p.master = &masterStore{pages: make(map[uint32][]byte)}
		return p.initNewDB()
	}

	if h := testOpenStageHook; h != nil {
		h(p, "before-lock")
	}

	// The database's full name, resolved once, before any file is opened
	// (sqlite3OsFullPathname, pager.c:4792). The database file, the creation
	// journal, the WAL and its index are opened by it or by names built from
	// it (pager.c:4915, pager.c:4929, pager.c:4948), the moved-file check
	// stats it, and a first sync syncs its directory. A name Open has
	// already resolved comes back unchanged.
	if p.path, err = FullPathname(p.path); err != nil {
		return err
	}

	f, err := osOpenFile(p.path, os.O_RDWR|os.O_CREATE, 0666)
	if err != nil {
		if p.fill != nil { // what is in the file does not matter
			return err
		}
		if herr := p.headerErrorOfUnwritableFile(); herr != nil {
			return herr
		}
		return err
	}
	p.file = f

	// Release the file/mmap/WAL on any error after this point. Open() returns
	// the error to its caller and discards this pager, so without explicit
	// cleanup the opened fds leak: a leaked *os.File is closed by the GC
	// finalizer at an arbitrary later time, and on Linux that close can land on
	// an fd the runtime has since recycled to an unrelated file — corrupting it
	// (observed as spurious "bad file descriptor" errors in later operations).
	// The cleanup is armed until the open has succeeded, not only while err
	// is set: a panic out of the open (the integrity hook is the caller's
	// code, and the key check at open calls it) unwinds with err nil, and a
	// caller that recovers would otherwise find the file held by this
	// pager's openDBs entry for the life of the process.
	opened := false
	// unstableOpenMu is given back last. Until the file is closed and its entry gone,
	// another open of it would find it locked, by this process.
	defer p.releaseUnstable()
	defer func() {
		if !opened {
			if p.dbMmap != nil {
				_ = p.dbMmap.unmap()
				p.dbMmap = nil
			}
			if p.wal != nil {
				_ = p.wal.close(false)
				p.wal = nil
			}
			_ = p.closeFile()
			p.leaveOpenDBs()
		}
	}()

	// Register in openDBs now, with the fd open and nothing locked. SQLite
	// registers the inode at the same point (findInodeInfo in fillInUnixFile
	// on unixOpen's path, os_unix.c:6138) and hangs the shm node off that
	// entry, so only the first connection per inode runs the DMS election
	// (unixOpenSharedMemory, os_unix.c:4973). A second same-process open is
	// refused here, before a DB-file lock, the WAL open and the shm attach:
	// record locks are per process, so a second attacher would win the
	// election against the live handle, truncate its wal-index and, on
	// closing its shm fd, release every record lock this process holds on it.
	// The refusal leaves p.registryKey empty: the entry belongs to the live
	// handle, and the deferred cleanup must not remove it, nor drop that
	// handle's DB-file lock (closeFile). An open still in
	// progress holds its entry too, so a concurrent same-process open is
	// refused rather than raced. The value is this pager: a delete removes
	// only the owner's entry (see rekeyRegistry and close).
	//
	// The key is the fd's identity (dev,ino) from this first stat, as in
	// SQLite, except for an empty file on a volume that reports a wrong
	// inode for it (macOS msdos and exfat, SQLite ticket #3260): that
	// handle is keyed by its absolute path until the file has content and
	// rekeyRegistry moves it to the inode — after the create/existing decision
	// below, when the file holds a page 1, before any WAL open. Every
	// open on such a volume takes unstableOpenMu for its key stat and store,
	// and one that may empty the file or write its first byte keeps it until
	// its re-key: a path-keyed handle, and one that sees a dead creator's
	// journal, whose playback gives the file another inode. So the move of the
	// entry is atomic to the others: an opener that stats after the
	// creator wrote page 1 waits for the re-key and is refused by inode.
	// DRIFT: SQLite writes a byte before its fstat on such volumes ('S' opens its header, os_unix.c:1553-1576, and unixFileSize reads a size of 1 as 0, os_unix.c:4029); any-store's header does not start that way and a 1-byte file would not read as empty, so the empty file is keyed by path under a mutex instead. See docs/btree/NOTES.md#drift-2026-10-15-1-empty-file-registry-key-is-the-path
	abs, err := filepath.Abs(p.path)
	if err != nil {
		return fmt.Errorf("btree: cannot resolve path: %w", err)
	}
	p.unstableVolume = emptyFileInodeUnstable(f)
	if p.unstableVolume {
		unstableOpenMu.Lock()
		p.unstableLocked = true
	}
	fi, err := f.Stat()
	if err != nil {
		return err
	}
	key := registryKey(fi, abs, p.unstableVolume)
	if !enterOpenDBs(key, p) {
		return ErrDatabaseOpen
	}
	p.registryKey, p.registryPath = key, abs
	if p.unstableVolume && key != abs {
		// This look is unlocked. If its answer is out of date, the mutex is taken
		// again before the file is emptied (createIfEmpty), and the entry follows
		// the file (rekeyRegistry). An error comes again under the lock.
		if _, pending, err := p.creationPending(f); err == nil && !pending {
			p.releaseUnstable()
		}
	}

	// Initialize the optional mmap reader. No syscalls here — the
	// file is mapped at the first read of a page from it (readDBPage),
	// matching SQLite's lazy initialization in unixFetch (os_unix.c:5727).
	p.dbMmap = newDBMmap(f, p.mmapSize)

	// Acquire a DB-file lock (dbLock), held for the lifetime of this pager and
	// released when p.file is closed (closeFile).
	//
	// Multi-process mmap mode takes a SHARED lock: concurrent processes are
	// allowed and coordinated through the mmap'd -shm; any closer upgrading to
	// exclusive BUSY-retries while we hold shared, serializing shm unlink against
	// new-opener races (SQLite's sqlite3PagerSharedLock + wal.c:2508 invariant).
	//
	// In-process mode uses heap-backed, process-local SHM and is therefore
	// single-process only, so it takes an EXCLUSIVE lock instead — a second
	// opener in another process is rejected with a clear error rather than
	// silently corrupting via a separate heap SHM. A second handle in this
	// process is refused at registration above; on Windows, where keys are
	// paths, another spelling of this file fails here instead.
	// (In-memory already returned above, so here p.inProcess implies file-backed.)
	//
	// A shared lock that is refused is waited for through the busy handler,
	// as SQLite waits for its SHARED lock (pager_wait_on_lock from
	// sqlite3PagerSharedLock, pager.c:5272): the holder is, for example, a
	// last client inside its close or a creator writing page 1. One count
	// serves this wait and the creation's waits for the exclusive lock
	// (lockDBForCreate). The open's other waits have budgets of their own
	// (docs/btree/NOTES.md, drift-63, item 4). The in-process lock is not
	// waited for, because its holder keeps it for the handle's life, except
	// when the lock is the process's: the holder can be a process that was
	// killed and that the system has not finished with, where the app is
	// already started again.
	dbLockBusy := &beginBusy{xBusy: DefaultBusyTimeout(BusyTimeout)}
	if !p.inProcess {
		if err := p.lockDBShared(f, dbLockBusy); err != nil {
			return err
		}
	} else {
		lockErr := dbLock.exclusive(f)
		for dbLock.perProcess() && errors.Is(lockErr, ErrBusy) && dbLockBusy.retry() {
			lockErr = dbLock.exclusive(f)
		}
		if lockErr != nil {
			if errors.Is(lockErr, ErrBusy) {
				// A same-process second open was refused at registration
				// above: a busy exclusive lock is held by another process
				// (or, on Windows, by another spelling of this file).
				if holder := lockHolder(f); holder != "" {
					return fmt.Errorf("%w%s", ErrInProcessLocked, holder)
				}
				return ErrInProcessLocked
			}
			return fmt.Errorf("btree: acquire DB-file exclusive lock: %w", lockErr)
		}
	}

	// The file holds no database a process may use while it is empty or a
	// dead creator's journal is hot beside it. The hot-journal test comes
	// right after the lock, as in sqlite3PagerSharedLock (pager.c:5281-5282),
	// before anything in the file is trusted. Then a database is created
	// under the exclusive DB-file lock, or another process is found to have
	// created one; either way the file holds a committed page 1 afterwards
	// and the open goes on as for any existing database, under the lock it
	// keeps. A lost creation is looked at again under the shared lock: its
	// creator may have died before its commit point.
	created := false
	var info os.FileInfo
	for {
		var pending bool
		if info, pending, err = p.creationPending(f); err != nil {
			return err
		}
		if !pending {
			if p.fill != nil {
				return ErrDatabaseExists
			}
			break
		}
		if created {
			// The journal can be that of another file, which is at the path now.
			if err := p.unmovedNow(f); err != nil {
				return err
			}
			return fmt.Errorf("btree: database file is still empty after page 1 was written")
		}
		if created, err = p.createIfEmpty(f, dbLockBusy); err != nil {
			return err
		}
		if created && p.fill != nil {
			return nil // the file is all of it, and closed now, with its lock
		}
	}

	// A path-keyed handle whose file has content by now (this open or another
	// process created it) joins it by inode here, before the WAL opens, and one
	// whose file was emptied and written again by its new inode.
	if err := p.rekeyRegistry(); err != nil {
		return err
	}
	if p.registryKey != p.registryPath {
		p.releaseUnstable()
	}

	// The file identity for the close-time databaseIsUnmoved guard, from the
	// stat of a file that has content.
	p.openDev, p.openIno, p.openIdentOK = statIdentity(info)

	// Existing database - read header. A read that returns fewer bytes
	// than the header is judged by the file's size, which creationPending
	// took under the lock, and only then: a file shorter than the header
	// holds no database, ErrHeaderCorrupt; a file that holds the header had
	// the read come up short on its own, and the read's error is returned
	// (io.ErrUnexpectedEOF when it gave none), as for a read of a page of
	// the file (dbFileReadErr). sqlite3PagerReadFileheader reads zeros for
	// both: it zero-fills its buffer before the read (pager.c:3899) and
	// takes a short read for success (pager.c:3911-3913), and lockBtree then
	// fails the zeros' magic.
	// DRIFT: a read of the header at open that comes up short of bytes the file holds is the read's error, not zeros. See docs/btree/NOTES.md#drift-7-short-db-file-read-treated-as-hard-error
	readSize := p.pageSize
	if readSize == 0 {
		readSize = DefaultPageSize
	}
	buf := make([]byte, readSize)
	n, err := f.ReadAt(buf, 0)
	if n < dbHeaderSize {
		if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
			return fmt.Errorf("btree: failed to read database header: %w", err)
		}
		if info.Size() < dbHeaderSize {
			return fmt.Errorf("%w: file of %d bytes is shorter than the header", ErrHeaderCorrupt, info.Size())
		}
		if err == nil {
			err = io.ErrUnexpectedEOF
		}
		return fmt.Errorf("btree: failed to read database header: %w", err)
	}

	header := p.header
	if err := header.deserialize(buf[:dbHeaderSize]); err != nil {
		return err
	}

	// BEGIN ENCRYPTION
	// The codec is settled on this header, read under the DB-file lock: the
	// salt the key is derived from (keySalt, set by setCodec) and the
	// checksum marker are the file's. Open's first look at the file was
	// unlocked; another process may have created the database since, or
	// this open may have lost the creation to one.
	if p.settleCodec != nil {
		if err := p.settleCodec(&header); err != nil {
			return err
		}
	}
	// END ENCRYPTION
	p.adoptHeader(header)

	// The change-counter sentinel and the page count are judged further
	// down, on the page 1 the open snapshot reads (the WAL's when it holds a
	// newer one), not on this first read of the file.

	// Validate the on-disk header page size, mirroring C lockBtree
	// (btree.c:3377-3385): it must be a power of two within
	// [MinPageSize, MaxPageSize], else SQLITE_NOTADB. The on-disk size is
	// adopted as authoritative below (p.pageSize = p.header.PageSize), so
	// reject a corrupt/non-DB value here instead of trusting it into the
	// engine.
	if p.header.PageSize < MinPageSize || p.header.PageSize > MaxPageSize ||
		(p.header.PageSize&(p.header.PageSize-1)) != 0 {
		return fmt.Errorf("%w: invalid on-disk page size %d", ErrHeaderCorrupt, p.header.PageSize)
	}

	// Reconcile the on-disk page size against the process-global page buffer
	// pool. Open already keyed the pool to opts.PageSize (db.go), so this
	// returns ErrPageBufferPoolSizeMismatch when the on-disk size differs;
	// propagate it rather than draw mis-sized buffers from the shared pool.
	// (C allocates per-pager pTmpSpace/PCache at the file's actual page size,
	// pager.c:5016-5028, and so never mixes sizes the way this pool would.)
	// A database this open created has the page size the pager was given,
	// the one the pool is keyed to already; there is no on-disk size to
	// reconcile.
	if !created {
		if err := initPageBufferPool(p.header.PageSize); err != nil {
			return err
		}
	}

	p.pageSize = p.header.PageSize
	p.usableSize_ = int(p.pageSize) - int(p.header.ReservedSpace)
	p.setLeafRule()

	// Mirror C lockBtree (btree.c:3422-3424): the usable size (pageSize minus
	// the on-disk reserved-space byte) is not allowed to be less than 480 — at
	// page size 512 the reserved space cannot exceed 32. A larger ReservedSpace
	// byte would otherwise feed degenerate geometry into maxLocalPayload /
	// minLocalPayload / overflowPageUsable and the cell-content math. This
	// floors only the on-disk-open path; the codec-install and new-DB paths
	// derive usableSize from process-chosen Options, not untrusted bytes: a
	// database this open created is not held to the floor here.
	if !created && p.usableSize_ < 480 {
		return fmt.Errorf("%w: usable size %d < 480", ErrHeaderCorrupt, p.usableSize_)
	}

	p.writerCache = newPcache(int(p.pageSize), p.writerCache.maxPages, p.writerCache.purgeable)
	p.writerCache.useSlab = p.useSlab
	p.writerCache.xStress = p.pagerStress

	// The log and the wal-index are found by name. The file can have lost its own
	// while this open waited for the DB-file lock or created the database, and they
	// are another database's then. It is asked again when they are open: a file that
	// has its name then had it when they were opened.
	// DRIFT: SQLite asks before it opens a journal to write (pager.c:5867-5869), and not before it opens a WAL. See docs/btree/NOTES.md#drift-63-new-db-page-1-written-directly-to-file-bypassing-wal
	if err := p.unmovedNow(f); err != nil {
		return err
	}

	// Open WAL
	p.wal = newWal(p.path+"-wal", p.pageSize)
	p.wal.inProcess = p.inProcess
	p.wal.noCommitSync = p.noCommitSync
	p.wal.inMemory = p.inMemory
	p.wal.busyHandler = DefaultBusyTimeout(BusyTimeout)
	// BEGIN ENCRYPTION
	// Propagate codec to the WAL so frame writes/reads use the same
	// cipher as the DB file, the integrity hook so its decrypt failures
	// reach this database's callback, and the key salt its page-1 writes
	// carry.
	p.wal.codec = p.codec
	p.wal.onIntegrityError = p.onIntegrityError
	p.wal.keySalt = p.keySalt
	// END ENCRYPTION
	p.wal.onTruncate = p.dbMmap.truncated
	if err := p.wal.open(); err != nil {
		// The log that does not fit can be the other database's.
		if merr := p.unmovedNow(f); errors.Is(merr, ErrDatabaseMoved) {
			return merr
		}
		return err
	}
	if err := p.unmovedNow(f); err != nil {
		return err
	}

	if f := testOpenAfterWALOpenHook; f != nil {
		f(p)
	}

	// Read page 1 and settle the page count, both at one snapshot, the way
	// SQLite does at the start of a transaction: the pager opens a WAL read
	// transaction and counts pages (pagerBeginReadTransaction, then
	// pagerPagecount, pager.c:5444-5448), and lockBtree reads page 1 under it
	// (btree.c:3284-3298). Without the read lock a peer's checkpoint could
	// land between the two: the page-1 frame drops below the checkpoint
	// frontier, the stale file header read above stays in p.header, and it
	// no longer agrees with the WAL's size.
	if err := p.readPage1AtOpen(); err != nil {
		return err
	}

	p.state.Store(int32(pagerOpen))
	opened = true
	return nil
}

// readPage1AtOpen loads p.header and p.dbSize for open, under a WAL read
// transaction that is released before it returns.
//
//   - Page 1 comes from the snapshot's WAL frame when there is one, else from
//     the database file, re-read here because the checkpoint that removed
//     the frame from the snapshot's range has also rewritten the file's
//     page 1 since open first read it. It is read whole either way, as
//     lockBtree fetches it (btree.c:3288), and a failed read fails the open.
//   - The pager's count is pagerPagecount (pager.c:3279-3306): the size the
//     WAL's last commit recorded, even when it is smaller than the file (a
//     commit that shrank the database leaves the file long until a
//     checkpoint truncates it), else the file's size.
//   - lockBtreePageCount decides between page 1's size and that count.
//   - Under a key, page 1 is authenticated where it is read. A page 1 that
//     fails is judged after its header and the page count, which do not
//     depend on the key (page1Unauthenticated).
func (p *pager) readPage1AtOpen() error {
	hdr, maxFrame, minFrame, slot, err := p.wal.beginReadHdr()
	if err != nil {
		return err
	}
	defer p.wal.endRead(slot)

	var frame uint32
	if maxFrame > 0 {
		frame, err = p.wal.index.get(1, maxFrame, minFrame)
		if err != nil {
			return err
		}
	}
	header := p.header
	// The copy read below must fit the file's first read (first): its
	// magic family, then the same format checks, then its geometry
	// (page1HeaderAtOpen).
	first := p.header
	// Under a key, page 1 is the page the open proves the key on: its
	// failed authentication goes to keyCheck, not to the integrity hook,
	// until page1Unauthenticated has told a wrong key from a damaged page.
	// unauthenticated is that failure's error.
	var (
		keyCheck        page1KeyCheck
		unauthenticated error
		// cut is the error of a page 1 that the database file holds only
		// in part (errPageCutShort), returned once the header and the
		// size have been judged.
		cut error
	)
	if frame > 0 {
		walBuf := make([]byte, p.pageSize)
		if err := p.wal.readFramePageHook(frame, 1, walBuf, nil, nil, p.page1Hook(&keyCheck)); err != nil {
			if !p.keyed || !errors.Is(err, ErrPageIntegrity) {
				return err
			}
			// The frame is read again for its header, which is not
			// encrypted and is judged before the key is: a file of
			// another format is that, whatever the key.
			unauthenticated = err
			if err := p.page1FrameHeader(frame, &header, &first); err != nil {
				return err
			}
		} else if err := page1HeaderAtOpen(walBuf[:dbHeaderSize], &header, &first); err != nil {
			return err
		}
	} else {
		// The whole page, as readDbPage reads it from the file
		// (pager.c:3039-3043): a read error anywhere in page 1 fails the
		// open, as it fails lockBtree (btree.c:3288-3289). A read that
		// came up short is judged as every read of a page of the file is
		// (dbFileReadErr): short of bytes the file holds, it is the read's
		// error; in a file too short to hold the header, the header is
		// unusable; in a file that ends inside page 1 past its header, the
		// page is damaged, which the open reports after it has judged the
		// header and the size, as it reports them whatever the rest of the
		// page holds.
		buf := make([]byte, p.pageSize)
		n, err := p.file.ReadAt(buf, 0)
		if err != nil || n < len(buf) {
			if err := p.dbFileReadErr(1, len(buf), n, err); err != nil {
				if !errors.Is(err, errPageCutShort) {
					return fmt.Errorf("btree: failed to read database page 1: %w", err)
				}
				if n < dbHeaderSize {
					return fmt.Errorf("%w: file of %d bytes is shorter than the header", ErrHeaderCorrupt, n)
				}
				cut = err
			}
		}
		if err := page1HeaderAtOpen(buf[:dbHeaderSize], &header, &first); err != nil {
			return err
		}
		// BEGIN ENCRYPTION
		// Under a key the rest of page 1 is authenticated here, as
		// SQLCipher's codec decrypts page 1 when lockBtree fetches it
		// (sqlite3Codec from readDbPage; sqlcipher.c:3263-3295, v4.14.0).
		// A page 1 cut short is damage whatever the key, and is not
		// authenticated. The checksum codec's page 1 is not verified by
		// the open: it is by the first read of it, as before.
		if p.keyed && cut == nil {
			scratch := make([]byte, p.pageSize)
			if _, derr := decryptPageWithCodec(p.codec, scratch, buf, 1, new(aeadScratch), p.page1Hook(&keyCheck)); derr != nil {
				derr = fmt.Errorf("btree: page 1: %w", derr)
				if !errors.Is(derr, ErrPageIntegrity) {
					return derr
				}
				unauthenticated = derr
			}
		}
		// END ENCRYPTION
	}

	// sqlite3WalDbsize: the snapshot header's nPage. In the heap-shm modes
	// the synthesized header carries the committed position's size.
	nPageFile, _, err := p.pagerPageCount(hdr.nPage)
	if err != nil {
		return err
	}
	nPage, err := lockBtreePageCount(&header, nPageFile)
	if err != nil {
		return err
	}
	if cut != nil {
		return fmt.Errorf("btree: database page 1: %w", cut)
	}
	// BEGIN ENCRYPTION
	if unauthenticated != nil {
		// The pages the key is tried on are the database's. Where a WAL
		// commit of the snapshot recorded its size, that size bounds them:
		// it is a count of the same database that page 1's, which failed
		// its authentication, cannot shrink, as a damaged count of 1 would
		// leave no page to try. Page 1's count bounds them only where the
		// file's length is the other count, which a file holding pages past
		// the database (a shorter database written over a longer file)
		// makes too large (sweepPageCount takes the commit's size the same
		// way).
		probeN := nPage
		if hdr.nPage != 0 {
			probeN = nPageFile
		}
		return p.page1Unauthenticated(unauthenticated, &keyCheck, probeN, maxFrame, minFrame)
	}
	// END ENCRYPTION
	p.adoptHeader(header)
	p.dbSize.Store(nPage)
	// Page 1 as read (readDbPage, pager.c:3063-3064).
	p.dbFileVers.Store(header.FileChangeCount)
	return nil
}

// BEGIN ENCRYPTION

// page1KeyCheck holds what the codec reported for page 1 while the open
// was proving its key: the detail it would have given the integrity hook.
type page1KeyCheck struct {
	failed bool
	inner  error
}

// page1Hook is the integrity hook readPage1AtOpen reads page 1 with: under
// a key it records the failure in kc and tells the database's hook nothing,
// otherwise it is the database's hook.
func (p *pager) page1Hook(kc *page1KeyCheck) integrityHook {
	if !p.keyed {
		return p.onIntegrityError
	}
	return func(_ uint32, inner error) {
		kc.failed, kc.inner = true, inner
	}
}

// page1FrameHeader decodes into h the header of page 1 as WAL frame holds
// it, read without the codec: the first dbHeaderSize bytes of page 1 are
// not encrypted (encryptPageWithCodec). The header is judged as page
// 1's at open is (page1HeaderAtOpen).
func (p *pager) page1FrameHeader(frame uint32, h, first *dbHeader) error {
	var buf [dbHeaderSize]byte
	if err := p.readWalFrameDataRaw(frame, buf[:]); err != nil {
		return fmt.Errorf("btree: read page-1 header (WAL frame %d): %w", frame, err)
	}
	return page1HeaderAtOpen(buf[:], h, first)
}

// page1HeaderAtOpen decodes into h the header of the page 1 that
// readPage1AtOpen read, buf, from a WAL frame or again from the database
// file, and judges it against the header the file's first read found,
// first. No commit moves a file between magic families: a page 1 of
// another magic, an any-store family or SQLite's, does not fit the file,
// and it is ErrHeaderCorrupt before anything in it is read as the format
// its magic names (SQLite's would make the file an any-store v1 one). Nor
// does a commit change the page size or the bytes reserved at the end of
// each page, which the pager and the codec were set up with from the
// first read, and which a WAL frame's page size had to match: a page 1
// that declares others is ErrHeaderCorrupt too, under any key (the header
// is outside the page's authentication), and is not adopted, nor written
// to the database file by a checkpoint.
// DRIFT: a page 1 read again at open that declares another page size or other reserved bytes than the file's first read is ErrHeaderCorrupt; lockBtree adopts them. See docs/btree/NOTES.md#drift-page-1-read-again-at-open-keeps-the-files-geometry
func page1HeaderAtOpen(buf []byte, h, first *dbHeader) error {
	if len(buf) < dbHeaderSize {
		return ErrHeaderCorrupt
	}
	if versioned, ok := headerFamily(buf); !ok || versioned != first.versioned {
		return fmt.Errorf("%w: page 1's header magic is not of the file's family", ErrHeaderCorrupt)
	}
	if err := h.deserialize(buf); err != nil {
		return err
	}
	if h.PageSize != first.PageSize || h.ReservedSpace != first.ReservedSpace {
		return fmt.Errorf("%w: page 1 declares %d-byte pages with %d reserved bytes, the file was opened with %d and %d",
			ErrHeaderCorrupt, h.PageSize, h.ReservedSpace, first.PageSize, first.ReservedSpace)
	}
	return nil
}

// keyProbePages bounds the pages proveKeyAtOpen tries.
const keyProbePages = 16

// keyProbePgno is the page proveKeyAtOpen tries i-th of count, in a
// database of nPage pages: the count pages are spread evenly over pages
// 2..nPage, the first and the last of them included.
func keyProbePgno(i, count, nPage uint32) uint32 {
	n := nPage - 1 // pages 2..nPage
	if count < 2 || n <= count {
		return 2 + i
	}
	return 2 + uint32(uint64(i)*uint64(n-1)/uint64(count-1))
}

// page1Unauthenticated decides what a page 1 that failed its authentication
// at open means, and returns the open's error. perr is the failed read's
// error, which matches ErrPageIntegrity. nPage is the database's size at
// the snapshot: the size its WAL commit recorded, or lockBtreePageCount's
// where the WAL has none. The open has judged page 1's header and the size
// already, so a header that does not fit the file is ErrHeaderCorrupt
// whatever the key. maxFrame and minFrame are the snapshot's bounds.
//
// A key that authenticates any page of the database is the right key: a
// wrong one passes a page's tag with probability about 2^-128. So the open
// tries other pages under the same key (proveKeyAtOpen). When one
// authenticates, page 1 is damaged: the database's integrity hook is told,
// as it is for any damaged page, and perr is returned. When none does, the
// open returns ErrWrongKey and the hook is told nothing, of page 1 or of
// the pages tried; unless a page could not be read, which might have
// proved the key: that read's error is returned. The misreport that
// remains is on the side that keeps the file: a database of one page, or
// one damaged on every page tried, reports a wrong key.
// DRIFT: a page 1 that fails its authentication at open is reported as a wrong key only when no other page tried authenticates either, and as a damaged page otherwise; SQLCipher reports SQLITE_NOTADB for both and never looks at another page. See docs/btree/NOTES.md#drift-2026-11-24-3-open-tells-a-wrong-key-from-a-damaged-page-1
func (p *pager) page1Unauthenticated(perr error, kc *page1KeyCheck, nPage, maxFrame, minFrame uint32) error {
	proven, tried, readErr := p.proveKeyAtOpen(nPage, maxFrame, minFrame)
	if proven {
		if kc.failed {
			p.onIntegrityError.fire(1, kc.inner)
		}
		return perr
	}
	if readErr != nil {
		return fmt.Errorf("btree: page 1 does not authenticate under the key, and a page that could tell a wrong key from a damaged page 1 could not be read: %w", readErr)
	}
	return fmt.Errorf("%w: page 1 and %d other page(s) tried do not authenticate under it", ErrWrongKey, tried)
}

// proveKeyAtOpen reports whether a page other than page 1 authenticates
// under the pager's codec, how many pages it tried, and the error of the
// first page it could not read. It tries up to keyProbePages pages, spread
// over pages 2..nPage (keyProbePgno) so that damage to one stretch of the
// file leaves some of them outside it, each as the snapshot holds it: from
// its WAL frame when it has one in [minFrame, maxFrame], else from the
// database file. Pages past nPage are not the database's, whatever the
// file holds there.
//
// A page that cannot be read (an I/O error, a failed wal-index lookup, a
// WAL frame the log does not hold), or that the codec fails on with an
// error that is not ErrPageIntegrity, is not tried: its error is kept, and
// the probe goes on, since a later page can still prove the key. A read of
// the database file that comes up short is judged as every read of a page
// of the file is (dbFileReadErr): short of bytes the file holds, it is a
// page that could not be read; a page the file ends inside is damaged
// whatever the key, and is counted with the pages that fail their
// authentication, which prove nothing either. No failure here reaches the
// integrity hook: with a wrong key every page fails, and none of them is
// damaged.
func (p *pager) proveKeyAtOpen(nPage, maxFrame, minFrame uint32) (proven bool, tried int, readErr error) {
	if nPage < 2 {
		return false, 0, nil
	}
	count := min(nPage-1, keyProbePages)
	buf := make([]byte, p.pageSize)
	scratch := make([]byte, p.pageSize)
	var aead aeadScratch
	keep := func(pgno uint32, err error) {
		if readErr == nil {
			readErr = fmt.Errorf("btree: page %d: %w", pgno, err)
		}
	}
	for i := uint32(0); i < count; i++ {
		pgno := keyProbePgno(i, count, nPage)
		var frame uint32
		if maxFrame > 0 {
			var err error
			if frame, err = p.wal.index.get(pgno, maxFrame, minFrame); err != nil {
				keep(pgno, err)
				continue
			}
		}
		if frame > 0 {
			err := p.wal.readFramePageHook(frame, pgno, buf, scratch, &aead, nil)
			if err == nil {
				return true, tried + 1, nil
			}
			if !errors.Is(err, ErrPageIntegrity) {
				keep(pgno, err)
				continue
			}
			tried++
			continue
		}
		if p.file == nil {
			keep(pgno, ErrClosed)
			continue
		}
		n, err := p.file.ReadAt(buf, int64(pgno-1)*int64(p.pageSize))
		if err != nil || n < len(buf) {
			if err = p.dbFileReadErr(pgno, len(buf), n, err); err != nil {
				if errors.Is(err, errPageCutShort) {
					// Damage, whatever the key: it proves nothing, as
					// a page that fails its authentication does not.
					tried++
				} else {
					keep(pgno, err)
				}
				continue
			}
		}
		// A codec's error that is not a failed authentication (a key
		// service that is not available, say) tried nothing, as for a
		// page in the WAL.
		_, err = decryptPageWithCodec(p.codec, scratch, buf, pgno, &aead, nil)
		if err == nil {
			return true, tried + 1, nil
		}
		if !errors.Is(err, ErrPageIntegrity) {
			keep(pgno, err)
			continue
		}
		tried++
	}
	return false, tried, readErr
}

// END ENCRYPTION

// testOpenAfterWALOpenHook runs in open between the WAL attach and the
// page-1 / page-count read. Tests use it to let a peer checkpoint in that
// window. Nil outside tests.
var testOpenAfterWALOpenHook func(p *pager)

// testOpenStageHook runs at named points of a file-backed open, so a test
// can hold or kill a process there: "before-lock" (nothing opened or locked
// yet; Open has made its first, unlocked read of the header);
// "db-lock-busy" (a request for the shared DB-file lock was refused, and
// the busy handler is asked whether to ask again); and the points of a
// creation in order: "journal-playback" (a dead creator's file is about to
// be truncated), "journal-opened" (the journal is open, holding what the
// open found under its name), "before-journal-sync" (its header is
// written), "before-page1-write" (the journal and its directory are
// synced), "before-page1-sync", "before-journal-delete" (page 1 is synced),
// "journal-deleted" (the creation is committed) and "after-page1-sync" (the
// creation is over; in multi-process mode the exclusive DB-file lock is
// still held). A VACUUM INTO (createFilled) has "filled" (all pages are
// written, not synced) and "journal-deleted" (the directory is not synced
// yet). Nil outside tests.
var testOpenStageHook func(p *pager, stage string)

// BEGIN ENCRYPTION

// installCodec attaches a page codec to the pager. Must be called before
// any I/O. Sets the on-disk ReservedSpace header byte and the in-memory
// usableSize_ so the btree cell code respects the codec's per-page
// overhead. Calling with nil is a no-op (unencrypted mode).
func (p *pager) installCodec(c Codec, onError integrityHook) {
	if c == nil {
		return
	}
	p.codec = c
	p.onIntegrityError = onError
	p.header.ReservedSpace = uint8(c.Overhead())
	p.usableSize_ = int(p.pageSize) - int(p.header.ReservedSpace)
	// Pre-allocate one writer-side scratch buffer. Reused by all writer
	// paths (single-writer invariant); avoids per-call allocPageBuffer /
	// freePageBuffer churn that turned sync.Pool.Put's eface box into a
	// hot allocation site under encryption.
	p.codecScratch = make([]byte, p.pageSize)
}

// setCodec replaces whatever codec is installed with c (nil: none) for a
// file that carries salt in its header, and makes salt the keySalt; onError
// is the database's integrity hook, which installCodec keeps with c. Like
// installCodec it runs before any page I/O; unlike it, it can take back an
// earlier choice, which Open makes before the DB-file lock is held and
// settles again under it. It is the only place keySalt is set, so the salt
// the codec is keyed with, and that every write of page 1 carries, is the
// one in the header open reads under the DB-file lock, or the one drawn for
// the database this open creates.
func (p *pager) setCodec(c Codec, salt [SaltLen]byte, onError integrityHook) {
	p.codec = nil
	p.codecScratch = nil
	p.keySalt = salt
	p.header.Salt = salt
	p.header.ReservedSpace = 0
	p.usableSize_ = int(p.pageSize)
	p.installCodec(c, onError)
}

// encryptPage transforms plaintext page bytes for writing to disk or WAL.
// When no codec is installed, returns src unchanged (pass-through). When
// a codec is installed, encrypts into scratch and returns the ciphertext
// slice. scratch must have len >= len(src) and must not alias src.
//
// Page 1 is special: the first dbHeaderSize (100) bytes are the database
// header, which includes the KDF salt and must remain plaintext so Open
// can read it without the key. Pages > 1 are encrypted in full.
//
// This is the any-store equivalent of SQLCipher's CODEC2 macro
// (pager.c:412), unified into one function.
func (p *pager) encryptPage(scratch, src []byte, pgno uint32) ([]byte, error) {
	return encryptPageWithCodec(p.codec, scratch, src, pgno, &p.codecAEAD, &p.keySalt)
}

// decryptPage is the inverse. Returns src unchanged when no codec is
// installed; otherwise decrypts into scratch and returns the plaintext
// slice. On integrity failure returns an error wrapping
// ErrPageIntegrity (the inner detail distinguishes cksum mismatch vs
// AEAD auth fail). decryptPage uses the pager's writer-side AEAD
// scratch. Reader-path callers must NOT go through this; they should
// call decryptPageWithCodec directly with their own *aeadScratch.
func (p *pager) decryptPage(scratch, src []byte, pgno uint32) ([]byte, error) {
	return decryptPageWithCodec(p.codec, scratch, src, pgno, &p.codecAEAD, p.onIntegrityError)
}

// END ENCRYPTION

// createLegacyFormat makes initNewDB write a schema format 5 file, the format
// of every release before the table-leaf limit. Tests only: it keeps the
// format-5 leaf rule covered without a file from an old release.
var createLegacyFormat atomic.Bool

// SetCreateLegacyFormatForTest makes databases created from now on schema
// format 5 files (zero-padded magic, index rule on leaf cells). It is
// process-wide; a test that sets it must clear it before it ends.
func SetCreateLegacyFormatForTest(on bool) {
	createLegacyFormat.Store(on)
}

// lockDBShared takes the shared DB-file lock. While another process holds
// the lock exclusively (for example a last client inside its close, a
// creator writing page 1, or a process that holds the file in in-process
// mode) the request is repeated for as long as the busy handler allows,
// which is pager_wait_on_lock's loop (pager.c:3946-3962); when the handler
// gives up the error matches ErrBusy, SQLite's SQLITE_BUSY.
func (p *pager) lockDBShared(f fileHandle, busy *beginBusy) error {
	for {
		lockErr := dbLock.shared(f)
		if lockErr == nil {
			return nil
		}
		if !errors.Is(lockErr, ErrBusy) {
			return fmt.Errorf("btree: acquire DB-file shared lock: %w", lockErr)
		}
		if h := testOpenStageHook; h != nil {
			h(p, "db-lock-busy")
		}
		if !busy.retry() {
			return fmt.Errorf("%w: DB-file lock still busy after retries (a peer inside its close or its creation, or holding the file in in-process mode%s)", ErrBusy, lockHolder(f))
		}
	}
}

// headerErrorOfUnwritableFile is called when the database file did not open
// for writing. It returns the error of the file's header when the file opens
// for reading and its header says this binary cannot use it (another
// format, a newer one, no database header), and nil otherwise; the caller
// then returns the error of its own open. So a file the caller may only read
// is still told apart by its format. unixOpen opens a file read-only when it
// does not open read-write (os_unix.c:6689-6702), and lockBtree then judges
// its header; here a database is never used read-only, and the read-only
// descriptor serves that judgement alone.
//
// The header is read as open reads it: under the shared DB-file lock, and
// not while a creation is pending. A read that fails, or that returns
// fewer bytes than the header with no error, judges nothing: the bytes it
// did not return are not the file's.
func (p *pager) headerErrorOfUnwritableFile() error {
	f, err := osOpenFile(p.path, os.O_RDONLY, 0)
	if err != nil {
		return nil
	}
	p.file, p.look = f, make(chan struct{})
	defer p.leaveFile()
	if p.enterFile() != nil || dbLock.shared(f) != nil {
		return nil
	}
	if _, pending, err := p.creationPending(f); err != nil || pending {
		return nil
	}
	buf := make([]byte, dbHeaderSize)
	if n, err := f.ReadAt(buf, 0); err != nil || n < len(buf) {
		return nil
	}
	var h dbHeader
	return h.deserialize(buf)
}

// downgradeDBLock turns the exclusive DB-file lock this handle holds into
// the shared one. Nothing can be in its way, but a flock conversion may let
// go of the lock for a moment (flock(2)), in which another
// process can take it; the request then waits with a budget of its own.
// SQLite's downgrade asks no busy handler; with flock it only records the
// new level (os_unix.c:2747-2750).
// DRIFT: a flock conversion from exclusive to shared can be refused, so the downgrade waits through the busy handler with a count of its own, where SQLite's downgrade is one unlock call that asks no busy handler (pagerUnlockDb, pager.c:1133-1149; with flock it only records the new level, os_unix.c:2747-2750). See docs/btree/NOTES.md#drift-63-new-db-page-1-written-directly-to-file-bypassing-wal
func (p *pager) downgradeDBLock(f fileHandle) error {
	return p.lockDBShared(f, &beginBusy{xBusy: DefaultBusyTimeout(BusyTimeout)})
}

// createIfEmpty turns a file whose creation is pending (creationPending: it
// is empty, or a dead creator's journal is hot beside it) into a database of
// one page, unless another process does it first. The caller holds the
// DB-file lock (shared in multi-process mode, exclusive in in-process mode)
// and has seen the creation pending. On return with created set, this open
// has written page 1, synced it and committed the creation; with created
// clear, a look made without a lock found another process's database, and
// the caller looks again. Either way the caller's lock is held again.
//
// The decision "new database" and the write of page 1 are one step under the
// exclusive DB-file lock, which no process attached to the database can hold
// across: every attached handle keeps the shared lock. SQLite creates a
// WAL-mode database's page 1 the same way, in a rollback-journal transaction
// that ends under the EXCLUSIVE lock (OP_JournalMode, vdbe.c:8061-8066, to
// sqlite3BtreeSetVersion, btree.c:11489, and newDatabase, btree.c:3506), and
// never opens a WAL on a file of zero pages.
//
// A WAL found beside the empty file is deleted before page 1 is written, as
// pagerOpenWalIfPresent deletes it when the database has no pages
// (pager.c:3355-3356): recovery would otherwise apply its frames to the new
// database. So is a wal-index, which SQLite leaves there. The election of the
// first attacher resets one that no process holds (newPlatformShm). One that is
// held belongs to a handle of a file that was renamed or unlinked: the new
// database would take its page count and its frames from it. That handle keeps
// what it has open and mapped, without the names. The removals, and that of a
// journal found there, are made durable before page 1 exists by the directory
// sync that follows the creation journal's first sync (createPage1). Nothing is
// removed when the file this open has is no longer the one at the path
// (unmovedAtCreate).
// DRIFT: a database is created at open, under the DB-file lock, in a journaled transaction of any-store's own journal. See docs/btree/NOTES.md#drift-63-new-db-page-1-written-directly-to-file-bypassing-wal
func (p *pager) createIfEmpty(f fileHandle, busy *beginBusy) (created bool, err error) {
	// BEGIN ENCRYPTION
	// The codec of a new file, before the exclusive lock is asked for: a key
	// derivation, when one is needed here, is not done under it.
	if p.settleCodec != nil {
		if err := p.settleCodec(nil); err != nil {
			return false, err
		}
	}
	// END ENCRYPTION
	if !p.inProcess {
		won, err := p.lockDBForCreate(f, busy)
		if err != nil || !won {
			return false, err
		}
	}
	p.lockUnstable()
	// Exclusive, and creationPending held under it: the file is empty, or
	// it has content and a hot journal, a dead creator's page 1 that may
	// never have been synced. That one is rolled back to an empty file,
	// as sqlite3PagerSharedLock plays a hot journal back under the
	// EXCLUSIVE lock (pager.c:5308, 5356). Beside an empty file, whatever
	// lies under the journal's name is deleted (pager.c:5178-5181).
	info, err := f.Stat()
	if err != nil {
		return false, err
	}
	// Asked after the look that found the creation pending: a journal that is
	// another file's was made after this one had lost the name.
	if err := p.unmovedAtCreate(info); err != nil {
		return false, err
	}
	if info.Size() != 0 {
		err = p.playbackCreationJournal(f)
	} else {
		err = p.deleteJournalOfEmptyDatabase(f)
	}
	if err != nil {
		return false, err
	}
	if err := osRemove(p.path + "-wal"); err != nil && !errors.Is(err, os.ErrNotExist) {
		return false, fmt.Errorf("btree: delete the WAL beside an empty database file: %w", err)
	}
	// No handle of this file is attached to it: each holds the shared lock.
	if err := osRemove(p.path + "-wal-shm"); err != nil && !errors.Is(err, os.ErrNotExist) {
		return false, fmt.Errorf("btree: delete the wal-index beside an empty database file: %w", err)
	}
	if p.fill != nil {
		return true, p.createFilled()
	}
	if err := p.createPage1(); err != nil {
		return false, err
	}
	if h := testOpenStageHook; h != nil {
		h(p, "after-page1-sync")
	}
	if !p.inProcess {
		// Shared again before the WAL is opened: the shared lock is what a
		// closing peer's last-client test meets, and flock may let go of
		// the lock inside a conversion.
		if err := p.downgradeDBLock(f); err != nil {
			return false, err
		}
	}
	return true, nil
}

// unmovedAtCreate returns ErrDatabaseMoved unless the file at the path is
// still the open one, whose FileInfo is info. The journal and the WAL are found by name:
// beside a file that has lost it they are another database's, perhaps one that
// is being created. It is asked again before each use of these names that comes later
// (unmovedNow). ~ databaseIsUnmoved (pager.c:4142-4159), fileHasMoved
// (os_unix.c:1623-1632), which take any error of the stat for a move; here only
// a missing file is one, and another error fails the open too. Without an inode
// the file counts as unmoved, as where SQLITE_FCNTL_HAS_MOVED is not implemented.
// On a volume that reports a wrong inode for an empty file it does while an empty
// file is at the path.
// DRIFT: SQLite asks this before it opens a journal to write, not before it plays one back or deletes it, and not for a database of zero pages (pager.c:4147, 5867-5869). See docs/btree/NOTES.md#drift-63-new-db-page-1-written-directly-to-file-bypassing-wal
func (p *pager) unmovedAtCreate(info os.FileInfo) error {
	dev, ino, ok := statIdentity(info)
	if !ok {
		return nil
	}
	named, err := osStat(p.path)
	if errors.Is(err, os.ErrNotExist) {
		return ErrDatabaseMoved
	}
	if err != nil {
		return err
	}
	if info.Size() == 0 && p.unstableVolume {
		if named.Size() != 0 || !named.Mode().IsRegular() {
			return ErrDatabaseMoved
		}
		return nil
	}
	if d, i, ok := statIdentity(named); ok && (d != dev || i != ino) {
		return ErrDatabaseMoved
	}
	return nil
}

// unmovedNow is unmovedAtCreate for f as it is now.
func (p *pager) unmovedNow(f fileHandle) error {
	info, err := f.Stat()
	if err != nil {
		return err
	}
	return p.unmovedAtCreate(info)
}

// lockDBForCreate is called with the shared DB-file lock held on a file
// whose creation is pending (creationPending): empty, or left with a hot
// journal by a creator that died. It returns true holding the exclusive lock
// with the creation still pending, or false holding the shared lock after a
// look that found a database in the file. That look was made without a
// lock, so the caller repeats it under the shared one.
//
// Processes creating one file at once all hold the shared lock at first, and
// none of them can have the exclusive one until the others let go. So a
// process that is refused drops its lock and waits, holding nothing, then
// looks at the file again: the next request for the exclusive lock is
// refused only while a creator is at work or a late arrival is between its
// shared lock and its own request. The waits are the busy handler's, on the
// count the open's shared-lock wait started: a creation that stays pending
// with the file locked by another process until the handler gives up is
// ErrBusy.
// DRIFT: a flock has no RESERVED step, so a creator refused the exclusive lock drops its shared one and asks again, holding nothing, while the busy handler allows on the open's count; the same loop serves a hot-journal playback, for which SQLite asks for EXCLUSIVE once (pager.c:5308). See docs/btree/NOTES.md#drift-63-new-db-page-1-written-directly-to-file-bypassing-wal
func (p *pager) lockDBForCreate(f fileHandle, busy *beginBusy) (bool, error) {
	for {
		ok, err := upgradeDBLock(f)
		if err != nil {
			return false, fmt.Errorf("btree: acquire DB-file exclusive lock: %w", err)
		}
		if ok {
			_, pending, err := p.creationPending(f)
			if err != nil {
				return false, err
			}
			if pending {
				return true, nil
			}
			return false, p.downgradeDBLock(f)
		}
		// Refused. Whether the shared lock survived the refusal depends on
		// the kind of lock, and for a flock on the kernel; drop it either way.
		if err := dbLock.unlock(f); err != nil {
			return false, fmt.Errorf("btree: release DB-file lock: %w", err)
		}
		if !busy.retry() {
			return false, fmt.Errorf("%w: database file has no database yet and is locked by another process%s", ErrBusy, lockHolder(f))
		}
		// An unlocked look. A creator at work shows an empty file or a hot
		// journal until its commit point, so this goes on asking for the
		// exclusive lock until then. The caller looks again under the
		// shared lock.
		_, pending, err := p.creationPending(f)
		if err != nil {
			return false, err
		}
		if !pending {
			return false, p.lockDBShared(f, busy)
		}
	}
}

// newPage1 sets p.header and the page geometry for a brand new database and
// returns the plaintext image of its page 1: the header and an empty leaf.
// DRIFT: the schema format (6; 5 before v2.5.0) is any-store's own format version, unrelated to SQLite's schema formats 1-4. See docs/btree/NOTES.md#old-drift-schema-format-5-custom-not-sqlite-fmt4
func (p *pager) newPage1() []byte {
	if p.pageSize == 0 {
		p.pageSize = DefaultPageSize
	}

	// BEGIN ENCRYPTION
	// Preserve the ReservedSpace that installCodec may have set before the
	// page is built.
	savedReserve := p.header.ReservedSpace
	// END ENCRYPTION

	p.header = dbHeader{
		PageSize:         p.pageSize,
		WriteVersion:     2, // WAL mode
		ReadVersion:      2,
		ReservedSpace:    0,
		FileChangeCount:  1,
		DatabaseSize:     1, // Just page 1
		SchemaFormat:     maxSchemaFormat,
		versioned:        true,
		DefaultCacheSize: defaultCacheSize,
		TextEncoding:     1, // UTF-8
	}
	if p.createFormat != 0 {
		p.header.SchemaFormat = p.createFormat
	} else if createLegacyFormat.Load() {
		p.header.SchemaFormat = 5
	}
	p.header.versioned = p.header.SchemaFormat >= firstVersionedSchemaFormat
	p.setLeafRule()
	// BEGIN ENCRYPTION
	if p.codec != nil {
		p.header.ReservedSpace = savedReserve
	}
	p.header.Salt = p.keySalt
	// END ENCRYPTION
	p.usableSize_ = int(p.pageSize) - int(p.header.ReservedSpace)

	// Create page 1 with the database header and an empty leaf table page
	buf := make([]byte, p.pageSize)
	p.header.serialize(buf[:dbHeaderSize])

	// Initialize page 1 as a leaf index b-tree page (fix 3.5/4.6).
	// Our B-tree is an index B-tree (key-value pairs), not a table B-tree
	// (integer-keyed rows). The correct type is pageTypeLeafIdx (10) =
	// PTF_ZERODATA | PTF_LEAF, not pageTypeLeafTbl (13).
	hdrOff := dbHeaderSize
	buf[hdrOff] = pageTypeLeafIdx // page type
	buf[hdrOff+1] = 0             // first free block (high byte)
	buf[hdrOff+2] = 0             // first free block (low byte)
	buf[hdrOff+3] = 0             // cell count (high byte)
	buf[hdrOff+4] = 0             // cell count (low byte)
	usable := uint16(p.usableSize())
	buf[hdrOff+5] = byte(usable >> 8) // cell content offset (high byte)
	buf[hdrOff+6] = byte(usable)      // cell content offset (low byte)
	buf[hdrOff+7] = 0                 // fragmented free bytes
	return buf
}

// createPage1 writes page 1 of a new database to the file, in a transaction
// of the creation journal (creation_journal.go): the journal and its
// directory are durable before page 1 is written, and the creation is
// committed, by the journal's delete, only after page 1 is synced. The
// caller holds the DB-file lock exclusively and the file is empty
// (createIfEmpty). open then reads the page back as it reads any existing
// database's.
func (p *pager) createPage1() error {
	buf := p.newPage1()
	// BEGIN ENCRYPTION
	// When a codec is installed, encrypt page 1 before writing to disk.
	// The plaintext 100-byte dbHeader (carrying the salt) is preserved
	// by encryptPage; only bytes >= dbHeaderSize are encrypted.
	if p.codec != nil {
		ct, err := p.encryptPage(p.codecScratch, buf, 1)
		if err != nil {
			return err
		}
		buf = ct
	}
	// END ENCRYPTION
	j, err := p.openCreationJournal()
	if err != nil {
		return err
	}
	if h := testOpenStageHook; h != nil {
		h(p, "before-journal-sync")
	}
	err = j.sync()
	if err == nil {
		if h := testOpenStageHook; h != nil {
			h(p, "before-page1-write")
		}
		_, err = p.file.WriteAt(buf, 0)
	}
	if err == nil {
		if h := testOpenStageHook; h != nil {
			h(p, "before-page1-sync")
		}
		err = fdatasync(p.file)
	}
	if err != nil {
		// The journal stays hot: whatever reached the file is rolled back
		// by the next open.
		j.abandon()
		return err
	}
	if h := testOpenStageHook; h != nil {
		h(p, "before-journal-delete")
	}
	// Three syncs after createIfEmpty has asked: the journal at the name can be that
	// of another creation, and nobody would find this database.
	if err := p.unmovedNow(p.file); err != nil {
		if errors.Is(err, ErrDatabaseMoved) {
			j.disown()
		} else {
			j.abandon()
		}
		return err
	}
	return j.commit(p)
}

// createFilled is createPage1 for a database that fill writes whole, page 1 with
// it. Where that one leaves its journal hot after an error, for the next open, this
// one rolls back itself: the file can be large, and the caller may never come back
// to it.
// ~ the commit of VACUUM INTO's output (vacuum.c:382), a database in rollback
// journal mode: sqlite3PagerCommitPhaseOne (pager.c:6612-6676) and
// pager_end_transaction
// DRIFT: every failed VACUUM INTO is rolled back at once; SQLite leaves some, with a hot journal, to the next open. See docs/btree/NOTES.md#drift-2026-11-21-7-creation-journal
func (p *pager) createFilled() error {
	j, err := p.openCreationJournal()
	if err != nil {
		return err
	}
	committed := false
	defer func() { // also when fill panics
		if !committed {
			j.rollback(p)
		}
	}()
	if err = j.sync(); err != nil {
		return err
	}
	if p.unstableVolume {
		// The file gets content at once, and with it its inode, so that the
		// opens on the volume need not wait for all of it (see open).
		if _, err = p.file.WriteAt([]byte{0}, 0); err != nil {
			return err
		}
		if err = p.rekeyRegistry(); err != nil {
			return err
		}
		p.releaseUnstable()
	}
	if err = p.fill(); err != nil {
		return err
	}
	if h := testOpenStageHook; h != nil {
		h(p, "filled")
	}
	if err = fdatasync(p.file); err != nil {
		return err
	}
	// The writes took their time: the journal at the name can be that of another
	// creation, and the copy would not be where the caller wants it.
	if err = p.unmovedNow(p.file); err != nil {
		return err
	}
	if err = j.commitFilled(p); err != nil {
		return err
	}
	committed = true
	return nil
}

// initNewDB initializes a brand new in-memory database: page 1 goes to the
// master store and the WAL is heap-backed. A database in a file is created
// by createIfEmpty and then opened like an existing one.
func (p *pager) initNewDB() error {
	buf := p.newPage1()

	p.dbSize.Store(1)
	p.writerCache = newPcache(int(p.pageSize), p.writerCache.maxPages, p.writerCache.purgeable)
	p.writerCache.useSlab = p.useSlab
	p.writerCache.xStress = p.pagerStress

	// Pre-populate page 1 in masterStore so reads find it.
	// Note: masterStore stores plaintext (encryption is a file-at-rest concern
	// per encryption.md §7; InMemory has no "at rest").
	if p.master != nil {
		p.master.writePage(1, buf)
	}

	// Open WAL
	p.wal = newWal(p.path+"-wal", p.pageSize)
	p.wal.inProcess = p.inProcess
	p.wal.noCommitSync = p.noCommitSync
	p.wal.inMemory = p.inMemory
	p.wal.busyHandler = DefaultBusyTimeout(BusyTimeout)
	// BEGIN ENCRYPTION
	// Propagate codec to the WAL so frame writes/reads use the same
	// cipher as the DB file, the integrity hook so its decrypt failures
	// reach this database's callback, and the key salt its page-1 writes
	// carry.
	p.wal.codec = p.codec
	p.wal.onIntegrityError = p.onIntegrityError
	p.wal.keySalt = p.keySalt
	// END ENCRYPTION
	if err := p.wal.open(); err != nil {
		return err
	}
	// The change counter initNewDB wrote is page 1's as this pager knows it.
	p.dbFileVers.Store(p.header.FileChangeCount)
	// A new database is one page, page 1, before its first commit
	// (newDatabase sets nPage = 1, btree.c:3540-3541). No commit has
	// recorded a size, so the committed position keeps none: its readers
	// take the size page 1 was written to above, the master store's
	// (effectiveReaderDbSize).

	p.state.Store(int32(pagerOpen))
	return nil
}

// rekeyRegistry moves a path-keyed handle's openDBs entry to the identity
// its fd reports once the file has content (see open). A handle keyed by inode
// keeps its key, except on a volume where an empty file has none: there the file
// has another one after a creation in it was rolled back, by this open or by
// another process. It runs before the WAL opens, so a refusal here has
// attached nothing. The inode entry belongs to the other opener then, and this
// handle has none any more, as one that was refused when it registered (closeFile).
func (p *pager) rekeyRegistry() error {
	if p.registryKey == "" || p.registryKey != p.registryPath && !p.unstableVolume || p.file == nil {
		return nil
	}
	fi, err := p.file.Stat()
	if err != nil {
		return err
	}
	key := registryKey(fi, p.registryPath, true)
	if key == p.registryKey {
		return nil
	}
	entered := enterOpenDBs(key, p)
	openDBsMu.Lock()
	defer openDBsMu.Unlock()
	if !entered {
		p.leaveOpenDBsLocked()
		return ErrDatabaseOpen
	}
	openDBs.CompareAndDelete(p.registryKey, p)
	p.registryKey = key
	return nil
}

// lockUnstable takes unstableOpenMu again for an open that let go of it and is about
// to empty its file or to create a database in it, or whose copy failed (rollback): the
// file loses the inode it is registered by, and another open would not find it until the
// entry follows (rekeyRegistry). The open has the DB-file lock by now, and the holder of
// the mutex can be waiting for that one, if it found the file empty before. Each wait
// under the mutex ends with its busy handler, so neither waits for good.
func (p *pager) lockUnstable() {
	if p.unstableVolume && !p.unstableLocked {
		unstableOpenMu.Lock()
		p.unstableLocked = true
	}
}

// releaseUnstable lets go of unstableOpenMu if this open holds it.
func (p *pager) releaseUnstable() {
	if p.unstableLocked {
		p.unstableLocked = false
		unstableOpenMu.Unlock()
	}
}

// beginRead starts a read transaction, taking a WAL snapshot.
// Returns the WAL max frame for snapshot isolation and the reader slot number.
func (p *pager) beginRead() (maxFrame uint32, slot int, err error) {
	_, maxFrame, _, slot, err = p.beginReadHdr()
	return maxFrame, slot, err
}

// beginReadHdr is beginRead plus the exact WAL header snapshot used to claim
// the reader slot. Callers that may escalate to a write transaction should use
// this so BUSY_SNAPSHOT compares against the same snapshot the read lock used.
// A read begin, with its own busy state (wal.beginReadHdr).
func (p *pager) beginReadHdr() (hdr WalIndexHdr, maxFrame, minFrame uint32, slot int, err error) {
	busy := beginBusy{xBusy: p.wal.busyHandler}
	return p.beginReadHdrBusy(&busy)
}

// beginReadHdrBusy is beginReadHdr under the busy state of the begin it is
// part of (wal.beginReadHdrBusy).
func (p *pager) beginReadHdrBusy(busy *beginBusy) (hdr WalIndexHdr, maxFrame, minFrame uint32, slot int, err error) {
	p.mu.RLock()
	// The writer's state is not tested: pagerError is the state of the open
	// write transaction, which a read begin sees no more of than it does of
	// pagerWriter. The snapshot is bounded by the committed frame, and a
	// spill, failed or not, never publishes its frames as a commit. In
	// SQLite a connection with a private cache has its own Pager
	// (pager.c:1947-1960 sets its errCode), and no other connection meets
	// its error state (shared caches: docs/btree/NOTES.md#drift-2026-11-21-13-the-error-state-of-a-failed-spill).
	// The change state before the snapshot is taken: see wal.noteSnapshot.
	// ~ pagerBeginReadTransaction (pager.c:3246-3267): every begin of every
	// kind passes here, so none can take a snapshot holding another
	// process's commit without the commit being counted.
	pre := p.wal.chg.Load()
	hdr, maxFrame, minFrame, slot, err = p.wal.beginReadHdrBusy(busy)
	if err != nil {
		p.mu.RUnlock()
		return WalIndexHdr{}, 0, 0, 0, err
	}
	if pre != nil {
		p.wal.noteSnapshot(pre, &hdr)
	}
	// Update pager's walMaxFrame monotonically: never decrease, since a reader
	// with an older snapshot must not overwrite a newer value set by the writer.
	for {
		old := p.walMaxFrame.Load()
		if maxFrame <= old {
			break
		}
		if p.walMaxFrame.CompareAndSwap(old, maxFrame) {
			break
		}
	}
	return hdr, maxFrame, minFrame, slot, nil
}

// endRead ends a read transaction for the given reader slot.
func (p *pager) endRead(slot int) {
	p.wal.endRead(slot)
	p.mu.RUnlock()
}

// beginWrite starts a write transaction (must hold a read transaction
// first). readSnap is the caller's WAL hdr from BeginRead (per-tx
// walHdr); BUSY_SNAPSHOT compares it against live SHM inside
// wal.beginWriteWithSnapshot. The snapshot is required — there is
// deliberately no zero-arg form, because a WalIndexHdr{} snapshot
// silently disables the BUSY_SNAPSHOT check and is a multi-process
// correctness hazard (docs/btree/NOTES.md P0.2 drift, resolved).
// DRIFT: beginWrite refreshes page-1 header/dbSize on stateChanged (C does it on read path); headerStale carries a failed refresh to the next begin (C drops page 1) See docs/btree/NOTES.md#drift-76-beginwrite-re-reads-page-1-header-on-state-change
func (p *pager) beginWrite(readSnap WalIndexHdr) error {
	if testBeforeBeginWriteHook != nil {
		testBeforeBeginWriteHook(p)
	}
	stateChanged, err := p.wal.beginWriteWithSnapshot(readSnap)
	if err != nil {
		return err
	}
	// The WAL write lock is released by every way out of the begin but its
	// success, a panic included: the page-1 read below calls the integrity
	// hook, which is the caller's code (DB.BeginWriteContext releases the
	// rest of what the begin holds).
	begun := false
	defer func() {
		if !begun {
			p.wal.endWrite()
		}
	}()
	// A peer's commit or checkpoint invalidates the writer cache, as in
	// pagerBeginReadTransaction (pager.c:3246-3267). A failed header
	// refresh also requires a fresh read of page 1 on the next attempt.
	if stateChanged || p.headerStale {
		p.writerCache.clear()
	}
	// The header and the page count come from page 1 at every write begin,
	// as lockBtree reads page 1 at the start of every SQLite transaction
	// (sqlite3BtreeBeginTrans, btree.c:3707 -> btree.c:3278-3298): from the
	// writer cache when it holds page 1, which is then the committed one,
	// else from the WAL or the database file. A schema format 6 commit
	// writes page 1 only when it has to, so the header is never carried
	// over from the last transaction.
	//
	// A failed page-1 read aborts the begin: continuing would let commit()
	// serialize a stale header over the peer's page 1, and allocatePage
	// hand out pages the peer already wrote. SQLite propagates the page-1
	// read error out of lockBtree the same way (btree.c:3288-3289), and
	// re-reads page 1 at the next transaction because it never kept the
	// failed page. headerStale is that "page 1 not held" state here: the
	// next begin clears the cache even if no state change is seen. The
	// exclusive WAL write lock that beginWriteWithSnapshot acquired is
	// released (the deferred endWrite above: the pager never reached
	// pagerWriter, so the caller's error path only ends the read tx via
	// endRead and would otherwise leak the write lock); the caller's read
	// transaction itself is left intact.
	p.headerStale = true
	if err := p.refreshHeaderFromPage1(); err != nil {
		return err
	}
	p.headerStale = false
	if checkPage1Invariant.Load() {
		if err := p.checkPage1AtBegin(); err != nil {
			return err
		}
	}
	begun = true
	p.state.Store(int32(pagerWriter))
	// Save a snapshot of the database header so rollback can restore it (fix 5.2).
	p.savedHeader = p.header
	p.savedDbSize = p.dbSize.Load()
	// Save WAL frame count and checksums so rollback can clean up spilled frames
	// and restore the checksum chain for the next transaction.
	pos := p.wal.pos()
	p.savedWalGen.Store(pos.gen)
	p.savedWalFrame.Store(pos.frame)
	p.savedWalCksum1 = pos.cksum1
	p.savedWalCksum2 = pos.cksum2
	_, p.savedCommitNPage = p.wal.index.mxCommitFrame.LoadPos()
	return nil
}

// walBase is the log position the open write transaction started from: its
// frames are the ones above it, and a rollback goes back to it. It is the
// position saved by beginWrite unless the transaction started the log over,
// when it is the start of the new log (wal.base).
func (p *pager) walBase() walPos {
	return p.wal.base(walPos{
		gen:    p.savedWalGen.Load(),
		frame:  p.savedWalFrame.Load(),
		cksum1: p.savedWalCksum1,
		cksum2: p.savedWalCksum2,
	})
}

// walBaseFrame is walBase's frame number alone. It reads atomics only:
// rollbackForClose calls it from the closing goroutine.
func (p *pager) walBaseFrame() uint32 {
	if p.savedWalGen.Load() != p.wal.logGen.Load() {
		return 0
	}
	return p.savedWalFrame.Load()
}

// getPage returns the page with the given page number, reading from WAL or disk as needed.
// Uses the current WAL nFrame (not walMaxFrame) so that spilled pages written
// to WAL beyond walMaxFrame during this write transaction are visible.
// DRIFT: no mxPgno / SQLITE_FULL max-page-count guard in page getters See docs/btree/NOTES.md#drift-8-max-page-count-sqlite-full-enforcement-absent
func (p *pager) getPage(pgno uint32) (*page, error) {
	return p.getPageWriter(pgno, p.wal.nFrame.Load())
}

// errPageZero is the page getters' error for page number 0, which no page
// has. A page number that comes from the file (a namespace's root in the
// master table, a child or an overflow pointer) and is 0 is damage:
// sqlite3PagerGet returns SQLITE_CORRUPT_BKPT for it (getPageNormal,
// pager.c:5551; getPageMMap, pager.c:5665), as btreeCursor does for a
// root below 1 (btree.c:4715-4717). It matches ErrCorrupt, and
// ErrInvalidPage.
var errPageZero = fmt.Errorf("%w: page number 0: %w", ErrCorrupt, ErrInvalidPage)

// getPageWriter returns a page using the writer's cache, reading from
// WAL or disk on cache miss. Used by the writer goroutine only.
// DRIFT: no mxPgno / SQLITE_FULL max-page-count guard in page getters See docs/btree/NOTES.md#drift-8-max-page-count-sqlite-full-enforcement-absent
func (p *pager) getPageWriter(pgno, walMaxFrame uint32) (*page, error) {
	if pgno == 0 {
		return nil, errPageZero
	}

	// The error state fails every fetch with its error (getPageError,
	// pager.c:5710-5722), a cached page as much as one to be read: the log
	// may end in a torn frame of this transaction, and a balance the failed
	// spill stopped half-way leaves cached pages that hold part of the tree
	// or none of it. errCode is the writer's own, as the cache is: a plain
	// load.
	if p.errCode != nil {
		return nil, p.writeStateErr()
	}

	// Check writer cache first. SQLite returns cached pages directly without
	// any WAL lookup (pager.c:5568-5573 getPageNormal). The writer cache is
	// only accessed by the writer goroutine, so cached pages are always valid
	// for the writer's snapshot. Cache is cleared on checkpoint/WAL restart.
	if pg := p.writerCache.fetch(pgno); pg != nil {
		return pg, nil
	}

	// Create a new cached page (hard create). A failed spill fails the
	// fetch, and no page is created (getPageNormal, pager.c:5555-5556).
	pg, err := p.writerCache.create(pgno, 2)
	if err != nil {
		return nil, err
	}

	// Decide read-vs-zero up front, matching C getPageNormal
	// (pager.c:5590,5615): a page whose number exceeds the logical database
	// size is never read from WAL or disk — it is memset(0)ed. p.dbSize is the
	// writer's authoritative same-process allocation counter (refreshed via
	// beginWrite -> refreshHeaderFromPage1 on cross-process state change), so a
	// pgno above it cannot be live; reading WAL/disk could resurrect stale
	// trailing bytes from a since-truncated region (truncateTo defers the
	// physical ftruncate). Same idiom as getPageNoContent.
	if pgno > p.dbSize.Load() {
		clear(pg.data)
		pg.header = pageHeader{}
		return pg, nil
	}

	// Try to read from WAL first
	if walMaxFrame > 0 {
		// Writer path: the write lock excludes a concurrent restart, so the
		// live checkpoint frontier is a valid minFrame.
		frame, err := p.wal.index.get(pgno, walMaxFrame, p.wal.index.liveMinFrame())
		if err != nil {
			// ErrCorrupt from a full/over-probed SHM hash chain: fail the
			// read (matching C's walFindFrame SQLITE_CORRUPT_BKPT at
			// wal.c:3593) instead of falling through to the DB file, which
			// would silently serve a pre-commit page and mask the corruption.
			p.writerCache.discard(pg.pgno)
			return nil, err
		}
		if frame > 0 {
			// The resolved frame holds the page's only current version; the
			// DB-file copy is older. A readFrame failure here is always a
			// genuine I/O or codec-integrity error, never a benign WAL-reset
			// race: this path holds the write lock, which excludes a
			// concurrent restart (checkpointWithMode takes lockWrite
			// exclusive for non-PASSIVE modes; PASSIVE never resets,
			// checkpointPost). Propagate instead of falling through to a
			// stale disk read, matching C readDbPage: with iFrame!=0 the
			// DB-file read sits in the unreachable else branch and a WAL
			// read error becomes the page-get error (pager.c:3035-3046).
			// Reader paths (readTempPage, getPageReader) share this
			// contract via the reader-slot lock — see readTempPage.
			if err := p.wal.readFramePage(frame, pgno, pg.data, p.codecScratch, &p.codecAEAD); err != nil {
				p.writerCache.discard(pg.pgno)
				p.notePage1Read(pgno, nil)
				return nil, fmt.Errorf("btree: failed to read page %d (WAL frame %d): %w", pgno, frame, err)
			}
			// Parse page header
			off := 0
			if pgno == 1 {
				off = dbHeaderSize
			}
			pg.header.deserialize(pg.data[off:])
			p.notePage1Read(pgno, pg.data)
			return pg, nil
		}
	}

	// Read from database file. Reached only when pgno <= p.dbSize (the upfront
	// guard above returned for any out-of-bounds page), so a read failure here
	// is for an in-bounds page and is always a hard error — matching C, where
	// readDbPage runs only in the in-bounds else branch (pager.c:5617-5623).
	if p.file != nil {
		if err := p.readDBPage(pgno, pg.data); err != nil {
			p.writerCache.discard(pg.pgno)
			p.notePage1Read(pgno, nil)
			return nil, fmt.Errorf("btree: failed to read page %d: %w", pgno, err)
		} else {
			// BEGIN ENCRYPTION
			if p.codec != nil {
				plain, derr := p.decryptPage(p.codecScratch, pg.data, pgno)
				if derr != nil {
					p.writerCache.discard(pg.pgno)
					p.notePage1Read(pgno, nil)
					return nil, fmt.Errorf("btree: page %d: %w", pgno, derr)
				}
				copy(pg.data, plain)
			}
			// END ENCRYPTION
		}
	} else if p.temp != nil && pgno != 1 {
		// A temporary database: the page was spilled (pagerStress). Page 1
		// never is, and before its first change it is in the master store.
		if err := p.temp.readPage(pgno, pg.data); err != nil {
			p.writerCache.discard(pg.pgno)
			return nil, err
		}
	} else if p.master != nil {
		// InMemory: read from masterStore (replaces the DB file)
		if !p.master.readPageInto(pgno, pg.data) {
			clear(pg.data)
		}
	} else {
		clear(pg.data)
	}

	// Parse page header
	off := 0
	if pgno == 1 {
		off = dbHeaderSize
	}
	if pg.data[off] != 0 { // only parse if page type is set
		pg.header.deserialize(pg.data[off:])
	}

	p.notePage1Read(pgno, pg.data)
	return pg, nil
}

// notePage1Read is readDbPage's page-1 step (pager.c:3047-3065): after page 1
// is read from the WAL or the database file, dbFileVers takes its change
// counter (bytes 24..27); after a failed read it takes a value no committed
// page 1 has (SQLite fills dbFileVers with 0xff). data is nil for a failed
// read. Other pages leave it alone.
func (p *pager) notePage1Read(pgno uint32, data []byte) {
	if pgno != 1 {
		return
	}
	if data == nil {
		p.dbFileVers.Store(0xffffffff)
		return
	}
	p.dbFileVers.Store(binary.BigEndian.Uint32(data[24:28]))
}

// readTempPage reads a page into a standalone temporary page object that is
// NOT stored in any cache. Used by getPageReader when no reader cache is
// available or admission control refused a cache slot.
//
// codecBuf / codecAEAD are caller-owned scratch buffers for the codec's
// decrypt call; when non-nil they avoid a per-page allocPageBuffer round-
// trip (which boxes the []byte into an eface on sync.Pool.Put) and a per-
// call aad/nonce escape. Callers that have a reader pcache should pass
// cache.codecScratch / &cache.codecAEAD. Pass nil/nil for the rare nil-
// cache path (admission-control refusal, integrity checks); the codec
// falls back to allocPageBuffer in that case.
func (p *pager) readTempPage(pgno, walMaxFrame, walMinFrame, dbSizeBound uint32, codecBuf []byte, codecAEAD *aeadScratch) (*page, error) {
	pg := p.acquireTempPage()
	pg.pgno = pgno
	pg.pinCount = 1
	pg.uncached = true

	// Decide read-vs-zero up front, matching C getPageNormal
	// (pager.c:5590,5615). dbSizeBound is the reader's per-snapshot page count
	// (effectiveReaderDbSize → hdr.nPage in multi-process mode) or p.dbSize on
	// the uncached/writer path; a page beyond it is not part of this snapshot,
	// so it is zeroed rather than read from WAL or disk. WAL-then-disk still
	// runs for pgno <= dbSizeBound, so a peer-committed page in
	// (p.dbSize, snapshotBound] living only in the WAL is still served.
	if pgno > dbSizeBound {
		clear(pg.data)
		pg.header = pageHeader{}
		return pg, nil
	}

	// Try to read from WAL first.
	if walMaxFrame > 0 {
		frame, err := p.wal.index.get(pgno, walMaxFrame, walMinFrame)
		if err != nil {
			// ErrCorrupt from a full/over-probed SHM hash chain: fail the read
			// (C walFindFrame SQLITE_CORRUPT_BKPT, wal.c:3593) rather than
			// serving a stale pre-commit page from disk.
			p.recycleTempPage(pg)
			return nil, err
		}
		if frame > 0 {
			// Propagate readFrame failures (C readDbPage, pager.c:3035-3046)
			// — never fall through to the older DB-file copy. Callers reach
			// readTempPage only via getPageReader, whose read tx holds a
			// reader-slot shared lock: a WAL reset needs slots 1-4 exclusive
			// (waitReadersAndTruncate, restartLogLocked), and slot-0 snapshots carry
			// minFrame = mxFrame+1 so the lookup above never resolves a
			// frame for them (C readLock==0 short-circuit). The failure is
			// therefore always genuine. See getPageWriter for the writer-
			// path variant of this argument.
			if err := p.wal.readFramePage(frame, pgno, pg.data, codecBuf, codecAEAD); err != nil {
				p.recycleTempPage(pg)
				return nil, fmt.Errorf("btree: failed to read page %d (WAL frame %d): %w", pgno, frame, err)
			}
			off := 0
			if pgno == 1 {
				off = dbHeaderSize
			}
			pg.header.deserialize(pg.data[off:])
			return pg, nil
		}
	}

	// Read from database file. Reached only when pgno <= dbSizeBound (the
	// upfront guard returned for any out-of-snapshot page), so a read failure
	// here is for an in-bounds page and is always a hard error — matching C.
	if p.file != nil {
		if err := p.readDBPage(pgno, pg.data); err != nil {
			p.recycleTempPage(pg)
			return nil, fmt.Errorf("btree: failed to read page %d: %w", pgno, err)
		} else {
			// BEGIN ENCRYPTION
			if p.codec != nil {
				scratch := codecBuf
				ownScratch := false
				if scratch == nil {
					scratch = allocPageBuffer(int(p.pageSize), false)
					ownScratch = true
				}
				aeadS := codecAEAD
				if aeadS == nil {
					aeadS = new(aeadScratch)
				}
				plain, derr := decryptPageWithCodec(p.codec, scratch, pg.data, pgno, aeadS, p.onIntegrityError)
				if derr != nil {
					if ownScratch {
						freePageBuffer(scratch, false)
					}
					p.recycleTempPage(pg)
					return nil, fmt.Errorf("btree: page %d: %w", pgno, derr)
				}
				copy(pg.data, plain)
				if ownScratch {
					freePageBuffer(scratch, false)
				}
			}
			// END ENCRYPTION
		}
	} else if p.master != nil {
		if !p.master.readPageInto(pgno, pg.data) {
			clear(pg.data)
		}
	} else {
		clear(pg.data)
	}

	off := 0
	if pgno == 1 {
		off = dbHeaderSize
	}
	if pg.data[off] != 0 {
		pg.header.deserialize(pg.data[off:])
	}

	return pg, nil
}

// getPageReader returns a page using the reader's private cache for snapshot
// isolation. On cache hit the page is returned directly (all pages in a reader
// cache were populated during this transaction, so they're valid for this
// snapshot). On cache miss the page is read from WAL/disk/masterStore and
// stored in the reader cache for subsequent lookups within the same transaction.
// DRIFT: no mxPgno / SQLITE_FULL max-page-count guard in page getters See docs/btree/NOTES.md#drift-8-max-page-count-sqlite-full-enforcement-absent
func (p *pager) getPageReader(pgno, walMaxFrame uint32, cache *pcache) (*page, error) {
	if pgno == 0 {
		return nil, errPageZero
	}
	// If no reader cache provided, read an uncached temporary page.
	// Never fall back to writerCache — that would race with the writer goroutine.
	if cache == nil {
		return p.readTempPage(pgno, walMaxFrame, p.wal.index.liveMinFrame(), p.readerDbSizeBound(nil), nil, nil)
	}

	// Check reader cache.
	if pg := cache.fetch(pgno); pg != nil {
		return pg, nil
	}

	// Cache miss: create a page in the reader cache (soft create — may be
	// refused under memory pressure). Reader caches have no xStress callback.
	// Matches SQLite pcache.c:486 — readers use createFlag=1.
	pg, err := cache.create(pgno, 1)
	if err != nil {
		return nil, err
	}
	if pg == nil {
		// Admission control refused the allocation. Fall back to an uncached
		// temporary page read so the query still succeeds. We still have the
		// cache struct — hand its scratch buffers down so repeated fallbacks
		// don't allocate per call.
		// BEGIN ENCRYPTION
		if p.codec != nil && cache.codecScratch == nil {
			cache.codecScratch = make([]byte, p.pageSize)
		}
		// END ENCRYPTION
		return p.readTempPage(pgno, walMaxFrame, p.readerMinFrame(cache), p.readerDbSizeBound(cache), cache.codecScratch, &cache.codecAEAD)
	}

	// Decide read-vs-zero up front, matching C getPageNormal
	// (pager.c:5590,5615). The reader bounds on the per-snapshot page count
	// (readerDbSizeBound → pcache.dbSize → effectiveReaderDbSize, hdr.nPage in
	// multi-process mode), NOT p.dbSize: a peer can commit frames for pages with
	// pgno > p.dbSize that are still within this reader's snapshot, and they
	// live in the WAL, so WAL-then-disk must still run for pgno <= snapshotBound.
	// A page truly beyond the snapshot is zeroed instead of reading stale bytes.
	if pgno > p.readerDbSizeBound(cache) {
		clear(pg.data)
		pg.header = pageHeader{}
		return pg, nil
	}

	// Try to read from WAL first.
	if walMaxFrame > 0 {
		frame, err := p.wal.index.get(pgno, walMaxFrame, p.readerMinFrame(cache))
		if err != nil {
			// ErrCorrupt from a full/over-probed SHM hash chain: fail the read
			// (C walFindFrame SQLITE_CORRUPT_BKPT, wal.c:3593) rather than
			// serving a stale pre-commit page from disk/masterStore.
			cache.discard(pg.pgno)
			return nil, err
		}
		if frame > 0 {
			// BEGIN ENCRYPTION
			if p.codec != nil && cache.codecScratch == nil {
				cache.codecScratch = make([]byte, p.pageSize)
			}
			// END ENCRYPTION
			// Propagate readFrame failures — the reader-slot lock held by
			// this read tx makes them always genuine; see readTempPage for
			// the full argument (C readDbPage, pager.c:3035-3046).
			if err := p.wal.readFramePage(frame, pgno, pg.data, cache.codecScratch, &cache.codecAEAD); err != nil {
				cache.discard(pg.pgno)
				return nil, fmt.Errorf("btree: failed to read page %d (WAL frame %d): %w", pgno, frame, err)
			}
			off := 0
			if pgno == 1 {
				off = dbHeaderSize
			}
			pg.header.deserialize(pg.data[off:])
			return pg, nil
		}
	}

	// Read from database file. Reached only when pgno <= snapshotBound (the
	// upfront guard returned for any out-of-snapshot page), so a read failure
	// here is for an in-bounds page and is always a hard error — matching C.
	if p.file != nil {
		if err := p.readDBPage(pgno, pg.data); err != nil {
			cache.discard(pg.pgno)
			return nil, fmt.Errorf("btree: failed to read page %d: %w", pgno, err)
		} else {
			// BEGIN ENCRYPTION
			if p.codec != nil {
				if cache.codecScratch == nil {
					cache.codecScratch = make([]byte, p.pageSize)
				}
				plain, derr := decryptPageWithCodec(p.codec, cache.codecScratch, pg.data, pgno, &cache.codecAEAD, p.onIntegrityError)
				if derr != nil {
					cache.discard(pg.pgno)
					return nil, fmt.Errorf("btree: page %d: %w", pgno, derr)
				}
				copy(pg.data, plain)
			}
			// END ENCRYPTION
		}
	} else if p.master != nil {
		// InMemory: read from masterStore.
		if !p.master.readPageInto(pgno, pg.data) {
			clear(pg.data)
		}
	} else {
		clear(pg.data)
	}

	off := 0
	if pgno == 1 {
		off = dbHeaderSize
	}
	if pg.data[off] != 0 {
		pg.header.deserialize(pg.data[off:])
	}

	return pg, nil
}

// getPageNoContent returns a page of zeros without reading from disk/WAL
// (fix 5.4), also when the cache has the page. It is for pages whose old content
// is irrelevant: those allocated from the freelist or by growing the database,
// and those that the copy back of a vacuum replaces.
// Modeled after SQLite's PAGER_GET_NOCONTENT flag in pager.c:5507.
// DRIFT: no mxPgno / SQLITE_FULL max-page-count guard in page getters See docs/btree/NOTES.md#drift-8-max-page-count-sqlite-full-enforcement-absent
func (p *pager) getPageNoContent(pgno uint32) (*page, error) {
	if pgno == 0 {
		return nil, errPageZero
	}
	// Cache hit: re-zero before returning. SQLite's NOCONTENT path always
	// re-zeroes even on a cache hit (pager.c:5567-5618: the cache-hit shortcut
	// is gated on `pPg->pPager && !noContent`, so with noContent set control
	// always falls through to memset(pPg->pData, 0, pPager->pageSize)). Match
	// that so a NOCONTENT fetch never hands back stale residual bytes.
	if pg := p.writerCache.fetch(pgno); pg != nil {
		clear(pg.data)
		pg.header = pageHeader{}
		return pg, nil
	}
	// Cache miss: create a blank page without any disk/WAL read (hard create — writer).
	pg, err := p.writerCache.create(pgno, 2)
	if err != nil {
		return nil, err
	}
	clear(pg.data)
	pg.header = pageHeader{}
	return pg, nil
}

// BEGIN ENCRYPTION

// readRawPage returns the raw on-disk bytes of pgno without invoking the
// codec. Used by the VerifyIntegrity sweep, which needs the post-codec-Encrypt
// bytes to verify the trailer (cksum) or attempt decrypt (AEAD).
//
// Reads from the WAL when a frame for pgno exists at or below walMaxFrame,
// otherwise from the main DB file. For the master-store (InMemory mode)
// returns the raw stored bytes. Returns a fresh page-sized buffer; caller
// owns it.
//
// The WAL lookup runs within the reader's frame window, as getPageReader's
// does: up to walMaxFrame, from the floor its cache carries (readerMinFrame;
// the live checkpoint frontier for a nil cache, which only a caller that
// cannot race a WAL restart may pass). The live frontier under a read
// transaction would let the frames of a WAL generation begun after its
// snapshot, numbered from 1 again, into a slot-0 snapshot.
//
// Caller must hold a read lock (read transaction or equivalent) — same
// concurrency contract as getPage.
func (p *pager) readRawPage(pgno, walMaxFrame uint32, cache *pcache) ([]byte, error) {
	if pgno == 0 {
		return nil, errPageZero
	}
	buf := make([]byte, p.pageSize)
	if walMaxFrame > 0 && p.wal != nil {
		frame, err := p.wal.index.get(pgno, walMaxFrame, p.readerMinFrame(cache))
		if err != nil {
			// ErrCorrupt from a full/over-probed SHM hash chain: fail the read
			// (C walFindFrame SQLITE_CORRUPT_BKPT, wal.c:3593) rather than
			// serving a stale pre-commit page from disk/masterStore.
			return nil, err
		}
		if frame > 0 {
			// Propagate readFrameRaw failures — the caller's read lock (see
			// the contract above) makes them always genuine; see
			// readTempPage for the full argument (C readDbPage,
			// pager.c:3035-3046).
			if err := p.wal.readFrameRaw(frame, buf); err != nil {
				return nil, fmt.Errorf("btree: readRawPage: page %d (WAL frame %d): %w", pgno, frame, err)
			}
			return buf, nil
		}
	}
	if p.file != nil {
		if err := p.readDBPage(pgno, buf); err != nil {
			return nil, fmt.Errorf("btree: readRawPage: page %d: %w", pgno, err)
		}
		return buf, nil
	}
	if p.master != nil {
		if !p.master.readPageInto(pgno, buf) {
			return nil, fmt.Errorf("btree: readRawPage: page %d not in masterStore", pgno)
		}
		return buf, nil
	}
	return nil, fmt.Errorf("btree: readRawPage: no backing storage for page %d", pgno)
}

// readRawPage1Header is readRawPage for page 1's header alone: the first
// len(buf) bytes of page 1 (dbHeaderSize of them are outside the codec),
// from its newest WAL frame in the reader's window, else from the database
// file. For a page 1 that cannot be read whole. A read that does not
// return all of them is judged as every read of a page is: of the file by
// readDBPage (dbFileReadErr), of a frame by its count (frameReadResult).
// Nothing is decoded from bytes the read did not return.
func (p *pager) readRawPage1Header(walMaxFrame uint32, cache *pcache, buf []byte) error {
	if walMaxFrame > 0 && p.wal != nil {
		frame, err := p.wal.index.get(1, walMaxFrame, p.readerMinFrame(cache))
		if err != nil {
			return err
		}
		if frame > 0 {
			if err := p.readWalFrameData(frame, buf); err != nil {
				return fmt.Errorf("btree: readRawPage1Header (WAL frame %d): %w", frame, err)
			}
			return nil
		}
	}
	if p.file != nil {
		if err := p.readDBPage(1, buf); err != nil {
			return fmt.Errorf("btree: readRawPage1Header: %w", err)
		}
		return nil
	}
	if p.master != nil && p.master.readPageInto(1, buf) {
		return nil
	}
	return errors.New("btree: readRawPage1Header: no backing storage for page 1")
}

// END ENCRYPTION

// writeStateErr returns the error for a write operation attempted while the
// pager is not in pagerWriter state: ErrClosed when the write transaction was
// force-rolled-back by DB.Close (the writer goroutine lost its transaction to
// Close, not to a read-only misuse), the error that put the transaction in
// the error state (Pager.errCode), ErrReadOnly otherwise.
func (p *pager) writeStateErr() error {
	if p.closeInvalidated.Load() {
		return ErrClosed
	}
	if p.errCode != nil {
		return p.errCode
	}
	return ErrReadOnly
}

// getWritablePage returns a page ready for writing. It marks the page as dirty
// and saves a copy for savepoint rollback if needed.
func (p *pager) getWritablePage(pgno uint32) (*page, error) {
	if pagerState(p.state.Load()) != pagerWriter {
		return nil, p.writeStateErr()
	}

	// Check writer cache first. Evicted pages fall through to getPage().
	if pg := p.writerCache.fetch(pgno); pg != nil {
		p.dirtyForWrite(pg)
		return pg, nil
	}

	pg, err := p.getPage(pgno)
	if err != nil {
		return nil, err
	}

	// If getPage returned a temp page (stale-cache path in getPageWriter),
	// adopt it into the writer so releasePage routes to writerCache.release
	// instead of recycleTempPage, which would corrupt the dirty list.
	// We must also register it in writerCache.pages so that discard() can
	// find it during rollback — otherwise the page stays on the dirty list
	// as a "ghost" that contaminates the next transaction's commit.
	if pg.uncached {
		pg.uncached = false
		pg.cache = p.writerCache
		// Discard any stale cache entry before adopting the temp page.
		// The stale page may still be on the LRU list (released at
		// getPageWriter:434); without this, a later evictOne on the stale
		// page would hashRemove(pgno) and unlink the NEW adopted page from
		// the cache, creating a ghost dirty-list entry.
		if old := p.writerCache.hashFind(pgno); old != nil {
			p.writerCache.discard(pgno)
		}
		// Link the adopted (already-pinned) temp page directly into the hash.
		// hashInsert sets pg.inCache so a later release routes through
		// writerCache.release, and bumps nPage. The page did not pass through
		// create(), so this is the analogue of the former pc.pages[pgno] = pg.
		p.writerCache.hashInsert(pg)
	}

	p.dirtyForWrite(pg)
	return pg, nil
}

// makeWritable is sqlite3PagerWrite for a page of the writer's cache that the
// caller has pinned. After it pg.data and pg.header can be changed.
func (p *pager) makeWritable(pg *page) error {
	if pagerState(p.state.Load()) != pagerWriter {
		return p.writeStateErr()
	}
	p.dirtyForWrite(pg)
	return nil
}

// dirtyForWrite puts a page on the dirty list, also one that pagerStress has
// written to the log and left clean, and saves a copy for the rollback of the
// innermost savepoint if that has none.
func (p *pager) dirtyForWrite(pg *page) {
	if !pg.dirty {
		p.writerCache.makeDirty(pg)
	}
	if len(p.savepoints) > 0 {
		sp := &p.savepoints[len(p.savepoints)-1]
		if _, exists := sp.pages[pg.pgno]; !exists {
			dataCopy := allocPageBuffer(int(p.pageSize), false)
			copy(dataCopy, pg.data)
			sp.pages[pg.pgno] = dataCopy
		}
	}
}

// allocatePage allocates a new page and returns it. Equivalent to
// allocatePageNear(0) — no locality hint, as in balance_quick
// (btree.c:8010).
func (p *pager) allocatePage() (*page, error) {
	return p.allocatePageNear(0)
}

// allocPageFaultHook is a test-only fault-injection point for page
// allocation, nil in production. setAllocPageFaultHook installs it.
var allocPageFaultHook atomic.Pointer[func() error]

func setAllocPageFaultHook(fn func() error) {
	if fn == nil {
		allocPageFaultHook.Store(nil)
		return
	}
	allocPageFaultHook.Store(&fn)
}

// verifyTreePage is the check of btree.treePage for a page fetched from the
// pager; a page that fails it is released.
func (p *pager) verifyTreePage(pg *page, err error) (*page, error) {
	if err != nil {
		return nil, err
	}
	if !pg.validTreePage(p.usableSize()) {
		p.releasePage(pg)
		return nil, ErrCorrupt
	}
	return pg, nil
}

// pageInUse reports whether the write transaction has the page pinned. A page
// from the freelist, from after the end of the file or from an overflow chain
// must not be: then two parts of the database claim it (btreeGetUnusedPage,
// btree.c:2457; clearCellOverflow, btree.c:7005). SQLite looks at the reference
// count once it has fetched the page, and its statement journal undoes what came
// before. There is none here, so this is asked before anything is changed.
func (p *pager) pageInUse(pgno uint32) bool {
	pg := p.writerCache.hashFind(pgno)
	return pg != nil && pg.pinCount > 0
}

// allocatePageNear allocates a new page, preferring one close to the
// given pgno when possible. Nearby == 0 disables the hint (same as
// allocatePage). Matches SQLite's `allocateBtreePage(pBt, ..., nearby,
// BTALLOC_ANY)` at btree.c:6499-6505 — used for overflow chains to
// keep the chain pages contiguous on disk (btree.c:7197 fillInCell), for
// the child of a root (btree.c:9049) and the new siblings of a balance
// (btree.c:8666), and for the root of a new tree (btree.c:10168).
//
// Hint semantics: within the freelist trunk selected, the leaf with
// minimum |leafPgno - nearby| is popped. If the freelist is empty we
// fall through to growing the DB file; grow is always monotonic and
// a hint has no meaning there.
func (p *pager) allocatePageNear(nearby uint32) (*page, error) {
	if hook := allocPageFaultHook.Load(); hook != nil {
		if err := (*hook)(); err != nil {
			return nil, err
		}
	}
	if pagerState(p.state.Load()) != pagerWriter {
		return nil, p.writeStateErr()
	}

	// A free page is taken if there is one, and an error of that is returned.
	// The file grows only when the freelist is empty (btree.c:6525, 6740).
	if p.hasFreelist() {
		return p.allocateFromFreelist(nearby)
	}

	pgno := p.dbSize.Load() + 1
	if p.pageInUse(pgno) {
		return nil, ErrCorrupt
	}
	p.dbSize.Store(pgno)

	// Use getPageNoContent: new pages have no existing content to read (fix 5.4).
	pg, err := p.getPageNoContent(pgno)
	if err != nil {
		p.dbSize.Add(^uint32(0)) // decrement
		return nil, err
	}
	clear(pg.data)
	p.writerCache.makeDirty(pg)
	return pg, nil
}

// createTree allocates the root page of a new tree, an empty leaf near the start
// of the file, and returns its number. ~ btreeCreateTable (btree.c:10039-10183)
func (p *pager) createTree() (uint32, error) {
	pg, err := p.allocatePageNear(1)
	if err != nil {
		return 0, err
	}
	defer p.releasePage(pg)
	p.rootCreated(pg.pgno)
	pg.header.pageType = pageTypeLeafIdx
	pg.header.cellCount = 0
	pg.header.cellContentOff = uint16(p.usableSize())
	pg.header.serialize(pg.data)
	return pg.pgno, nil
}

// Freelist format (SQLite-compatible trunk/leaf linked list):
//
//	Trunk page:
//	  Offset 0:  4 bytes - next trunk page number (0 = last trunk)
//	  Offset 4:  4 bytes - number of leaf page numbers on this trunk
//	  Offset 8+: 4 bytes each - leaf page numbers
//
// A trunk page has room for usable/4-2 leaves; a free stops at usable/4-8.

// usableSize returns the usable page size (total page size minus reserved space).
// This must be used for all cell/content calculations. The full pageSize is only
// used for I/O operations (file reads/writes, buffer allocation, WAL frame sizes).
// Safe for concurrent use: returns an immutable value set at open time.
func (p *pager) usableSize() int {
	return p.usableSize_
}

// leafLimits returns the local-payload rule of this file's leaf cells, the
// counterpart of BtShared.maxLeaf / minLeaf (btree.c:3439-3440). Every leaf
// cell of a file is written and parsed under one rule; interior cells always
// use indexLimits.
// DRIFT: the leaf rule is one per file, held by the pager; SQLite picks it per page in decodeFlags. See docs/btree/NOTES.md#drift-2026-11-10-3-leaf-payload-limits-come-from-the-pager-not-the-page
func (p *pager) leafLimits() payloadLimits {
	return p.leafLimitsFor(p.usableSize_)
}

// leafLimitsFor is the file's leaf rule for a given usable size.
func (p *pager) leafLimitsFor(usableSize int) payloadLimits {
	if p.tableLeaf.Load() {
		return tableLeafLimits(usableSize)
	}
	return indexLimits(usableSize)
}

// setLeafRule records the leaf-cell rule of the file from its schema format.
// Called once, when the header is first known: at open or when a new database
// is created. The format of a file never changes afterwards (a backup refuses
// a destination of another format, see BackupInit), so the rule holds for
// every snapshot and every process that has the file open.
func (p *pager) setLeafRule() {
	p.tableLeaf.Store(p.header.SchemaFormat >= schemaFormatTableLeaf)
	p.schemaFormat.Store(p.header.SchemaFormat)
}

// checkRefreshedHeader is applied to a header reloaded from page 1 after
// another process committed, once it has decoded. deserialize has already
// refused a format this binary does not know; this refuses a leaf rule other
// than the one the handle was opened with, which no supported operation
// produces.
func (p *pager) checkRefreshedHeader(h *dbHeader) error {
	if (h.SchemaFormat >= schemaFormatTableLeaf) != p.tableLeaf.Load() {
		return fmt.Errorf("%w: schema format changed to %d under an open handle", ErrHeaderCorrupt, h.SchemaFormat)
	}
	return nil
}

// freelistMaxLeaves is the number of leaf entries a trunk page has room for. A
// larger count is corruption (btree.c:6606, 6891, 10731).
func (p *pager) freelistMaxLeaves() int {
	return p.usableSize()/4 - 2
}

// freelistFillLeaves is the number of leaves at which freePage starts a new
// trunk: like SQLite it leaves the last six entries of a trunk unused
// (freePage2, btree.c:6895). Files of releases up to v2.7.0 have fuller trunks.
func (p *pager) freelistFillLeaves() int {
	return p.usableSize()/4 - 8
}

// freePage adds a page to the freelist.
// DRIFT: a count of free pages that can't be and a trunk that is in use are refused; SQLite checks neither. See docs/btree/NOTES.md#drift-73-freepage2-trunk-decision-and-page-invalidation-drifts
// DRIFT: a page freed as a leaf keeps its parsed header until it is allocated. See docs/btree/NOTES.md#drift-73-freepage2-trunk-decision-and-page-invalidation-drifts
// DRIFT: secure_delete page-zeroing on free unsupported and undocumented See docs/btree/NOTES.md#drift-74-secure-delete-page-zeroing-on-free-unsupported
func (p *pager) freePage(pgno uint32) error {
	if pagerState(p.state.Load()) != pagerWriter {
		return p.writeStateErr()
	}
	if pgno < 2 || pgno > p.dbSize.Load() { // btree.c:6833
		return ErrCorrupt
	}
	// Page 1 and this one are not free yet.
	if p.header.TotalFreelistPgs >= p.dbSize.Load()-1 {
		return ErrCorrupt
	}

	trunkPgno := p.header.FirstFreelistPg
	if p.hasFreelist() {
		// The trunk itself is free already.
		if p.header.TotalFreelistPgs == 0 || trunkPgno < 2 || trunkPgno > p.dbSize.Load() || trunkPgno == pgno {
			return ErrCorrupt
		}
		// Read the current trunk page. It is made writable only if the page is
		// appended to it (btree.c:6915).
		trunkPg, err := p.getPage(trunkPgno)
		if err != nil {
			return err
		}
		// A page of a tree that is in use is no trunk. One the running balance has freed
		// is still pinned too, and can be: its parsed header was cleared below.
		if trunkPg.pinCount > 1 && trunkPg.header.pageType != 0 {
			p.releasePage(trunkPg)
			return ErrCorrupt
		}
		leafCount := int(binary.BigEndian.Uint32(trunkPg.data[4:8]))

		// Validate leaf count (fix 5.1).
		if leafCount < 0 || leafCount > p.freelistMaxLeaves() {
			p.releasePage(trunkPg)
			return ErrCorrupt
		}

		if leafCount < p.freelistFillLeaves() {
			// Trunk has room — append as leaf entry
			if err := p.makeWritable(trunkPg); err != nil {
				p.releasePage(trunkPg)
				return err
			}
			binary.BigEndian.PutUint32(trunkPg.data[8+leafCount*4:], pgno)
			binary.BigEndian.PutUint32(trunkPg.data[4:8], uint32(leafCount+1))
			p.releasePage(trunkPg)
			p.header.TotalFreelistPgs++
			// No PGHDR_DONT_WRITE equivalent (freePage2, btree.c:6920): in WAL
			// mode the flag has no effect. Only the rollback-journal writer
			// reads it (pager_write_pagelist, pager.c:4471); clearing WRITEABLE
			// just routes the next sqlite3PagerWrite through
			// sqlite3PcacheMakeDirty, which drops it. The frame is written at
			// spill and commit, and the bytes stay reachable: allocateFromFreelist
			// reads them back on reuse in this transaction, and a backup reads
			// every page up to dbSize.
			// Track that this page had content before being freed, so that if
			// it is re-allocated from the freelist within the same transaction,
			// its content will be properly journaled for savepoint rollback.
			// Matches SQLite's btreeSetHasContent() (btree.c:6922).
			p.setHasContent(pgno)
			return nil
		}
		p.releasePage(trunkPg)
	}

	// No trunk or trunk is full — freed page becomes new trunk. If it can't be
	// read, the free fails, as in freePage2 (btree.c:6935).
	newTrunkPg, err := p.getWritablePage(pgno)
	if err != nil {
		return err
	}
	if debugTrace {
		trace("freePage: pg=%d becomes new trunk (old trunk=%d)", pgno, trunkPgno)
	}
	clear(newTrunkPg.data)
	binary.BigEndian.PutUint32(newTrunkPg.data[0:4], trunkPgno) // next trunk = old trunk
	binary.BigEndian.PutUint32(newTrunkPg.data[4:8], 0)         // leaf count = 0
	newTrunkPg.header = pageHeader{}                            // clear parsed header
	p.releasePage(newTrunkPg)

	p.header.FirstFreelistPg = pgno
	p.header.TotalFreelistPgs++
	return nil
}

// hasFreelist reports whether the header names free pages. SQLite asks the count
// alone (btree.c:6525, 6876). A count of 0 beside a trunk page is damage, and
// counts as a list here so that it is refused.
// DRIFT: SQLite starts a new list there and loses the pages of the old one. See docs/btree/NOTES.md#drift-73-freepage2-trunk-decision-and-page-invalidation-drifts
func (p *pager) hasFreelist() bool {
	return p.header.TotalFreelistPgs != 0 || p.header.FirstFreelistPg != 0
}

// allocateFromFreelist pops a page from the freelist and returns it.
// The first leaf is taken, or with nearby > 0 the first of those with minimum
// |leafPgno - nearby| (btree.c:6678-6702, BTALLOC_ANY).
//
// The pages are fetched and checked before the list is changed: if the
// allocation fails, the list is as it was. SQLite counts down first and leaves
// the rest to its statement journal.
//
// A count of free pages that does not fit the trunk is refused as well. After the
// allocation it would be 0 beside a trunk, or not 0 without one, and no further
// page could be allocated or freed.
// DRIFT: SQLite does not compare the count with the trunk. See docs/btree/NOTES.md#drift-73-freepage2-trunk-decision-and-page-invalidation-drifts
// DRIFT: only BTALLOC_ANY; EXACT/LE absent (any-store has no auto-vacuum, their sole consumer) See docs/btree/NOTES.md#old-drift-no-btalloc-exact-le-modes
func (p *pager) allocateFromFreelist(nearby uint32) (*page, error) {
	trunkPgno, dbSize := p.header.FirstFreelistPg, p.dbSize.Load()
	total := p.header.TotalFreelistPgs
	// btree.c:6522. A count of 0 here is one beside a trunk page.
	if total == 0 || total >= dbSize {
		return nil, ErrCorrupt
	}
	// Page 1 is not always pinned here.
	if trunkPgno < 2 || trunkPgno > dbSize || p.pageInUse(trunkPgno) {
		return nil, ErrCorrupt
	}
	trunkPg, err := p.getPage(trunkPgno)
	if err != nil {
		return nil, err
	}
	leafCount := int(binary.BigEndian.Uint32(trunkPg.data[4:8]))
	// The trunk itself is counted too.
	if leafCount < 0 || leafCount > p.freelistMaxLeaves() || uint32(leafCount) >= total {
		p.releasePage(trunkPg)
		return nil, ErrCorrupt
	}

	if leafCount == 0 {
		// The trunk page itself is taken (btree.c:6591-6605).
		nextTrunk := binary.BigEndian.Uint32(trunkPg.data[0:4]) // 0 at the end of the list
		if nextTrunk == 1 || nextTrunk == trunkPgno || nextTrunk > dbSize || (nextTrunk == 0) != (total == 1) {
			p.releasePage(trunkPg)
			return nil, ErrCorrupt
		}
		if err := p.makeWritable(trunkPg); err != nil {
			p.releasePage(trunkPg)
			return nil, err
		}
		p.header.FirstFreelistPg = nextTrunk
		p.header.TotalFreelistPgs--
		clear(trunkPg.data)
		trunkPg.header = pageHeader{}
		return trunkPg, nil
	}

	defer p.releasePage(trunkPg)
	leaves := trunkPg.data[8 : 8+4*leafCount]
	pick := 0
	if nearby > 0 {
		bestDist := int64(math.MaxInt64)
		for i := range leafCount {
			d := int64(binary.BigEndian.Uint32(leaves[4*i:])) - int64(nearby)
			if d = max(d, -d); d < bestDist {
				bestDist, pick = d, i
			}
		}
	}
	leafPgno := binary.BigEndian.Uint32(leaves[4*pick:])
	// The trunk is pinned, so a leaf that names it is refused as well.
	if leafPgno < 2 || leafPgno > dbSize || p.pageInUse(leafPgno) {
		return nil, ErrCorrupt
	}
	if err := p.makeWritable(trunkPg); err != nil {
		return nil, err
	}
	pg, err := p.getFreeLeaf(leafPgno)
	if err != nil {
		return nil, err
	}
	// The last leaf moves into the picked slot (btree.c:6721-6724).
	copy(leaves[4*pick:4*pick+4], leaves[4*(leafCount-1):])
	binary.BigEndian.PutUint32(trunkPg.data[4:8], uint32(leafCount-1))
	p.header.TotalFreelistPgs--
	return pg, nil
}

// getFreeLeaf fetches a leaf of the freelist, zeroed and writable. Its content is
// read only if the page was freed in this transaction, because a rollback to a
// savepoint may need it (btreeGetHasContent, btree.c:6725).
// DRIFT: a NOCONTENT freelist realloc under a savepoint is journaled; C skips the sub-journal via the savepoint bitvecs See docs/btree/NOTES.md#drift-nocontent-realloc-savepoint-copy
func (p *pager) getFreeLeaf(pgno uint32) (*page, error) {
	hasContent := p.getHasContent(pgno)
	if debugTrace {
		trace("getFreeLeaf: pg=%d hasContent=%v savepoints=%d", pgno, hasContent, len(p.savepoints))
	}
	if hasContent {
		pg, err := p.getWritablePage(pgno)
		if err != nil {
			return nil, err
		}
		clear(pg.data)
		pg.header = pageHeader{}
		return pg, nil
	}
	pg, err := p.getPageNoContent(pgno)
	if err != nil {
		return nil, err
	}
	// With a savepoint open, C fetches the leaf NOCONTENT too; the fetch
	// marks the page in every open savepoint's bitvec (getPageNormal,
	// pager.c:5599-5611), so the sqlite3PagerWrite that follows
	// (btree.c:6728) does not sub-journal it and ROLLBACK TO leaves the
	// post-allocation bytes on the freelist leaf. Go copies the zeroed page
	// into the innermost savepoint instead: the rollback restores it as a dirty
	// page, so the leaf keeps readable bytes without C's short-read zero-fill.
	if n := len(p.savepoints); n > 0 {
		sp := &p.savepoints[n-1]
		if _, exists := sp.pages[pgno]; !exists {
			dataCopy := allocPageBuffer(int(p.pageSize), false)
			copy(dataCopy, pg.data)
			sp.pages[pgno] = dataCopy
		}
	}
	p.writerCache.makeDirty(pg)
	return pg, nil
}

// acquireTempPage returns a page from the pool or allocates a new one.
// The returned page has a valid data buffer from the slab/pool.
func (p *pager) acquireTempPage() *page {
	if v := p.pagePool.Get(); v != nil {
		pg := v.(*page)
		// Pooled pages may have had their data buffer returned to slab/pool.
		if pg.data == nil {
			pg.data = allocPageBuffer(int(p.pageSize), p.useSlab)
		}
		return pg
	}
	return &page{
		data: allocPageBuffer(int(p.pageSize), p.useSlab),
	}
}

// testRecycleTempPageHook, when non-nil, sees a temp page's buffer right
// before it returns to the slab or pool. Tests overwrite it so a read of page
// bytes after releasePage fails deterministically, without the race detector.
var testRecycleTempPageHook func(data []byte)

// recycleTempPage returns an uncached page to the pool for reuse.
// The page's data buffer is returned to the slab/pool and a fresh buffer
// will be allocated on next acquireTempPage.
func (p *pager) recycleTempPage(pg *page) {
	if testRecycleTempPageHook != nil {
		testRecycleTempPageHook(pg.data)
	}
	// Return data buffer to slab/pool before pooling the page struct.
	freePageBuffer(pg.data, p.useSlab)
	pg.data = nil
	pg.pgno = 0
	pg.dirty = false
	pg.uncached = false
	pg.cache = nil
	pg.pinCount = 0
	pg.header = pageHeader{}
	pg.next = nil
	pg.prev = nil
	// Clear pcache hash-chain membership so a pooled page reused as a temp page
	// (or adopted into the writer cache via getWritablePage) never carries a
	// stale bucket link or inCache flag. Temp pages never enter apHash directly,
	// but resetting here keeps the pagePool population disjoint from the cache.
	pg.hashNext = nil
	pg.inCache = false
	p.pagePool.Put(pg)
}

// releasePage unpins a page. After the call the caller must not read pg or
// any slice of pg.data: an uncached temp page is recycled at once, and a
// clean page leaving an overfull cache has its buffer reused as well. Copy
// before releasing; cursors keep their pages pinned until they move or close.
func (p *pager) releasePage(pg *page) {
	if pg == nil {
		return
	}
	if pg.uncached {
		p.recycleTempPage(pg)
		return
	}
	// Route via the page's owning cache if set (supports per-connection caches).
	// Fall back to the pager's writer cache for pages without a backpointer.
	if pg.cache != nil {
		pg.cache.release(pg)
		return
	}
	p.writerCache.release(pg)
}

// setHasContent marks a page as having had meaningful content before being
// freed as a freelist leaf page. When this page is later re-allocated from
// the freelist, the NOCONTENT optimization must be skipped so that the page's
// prior content is properly saved in the savepoint journal.
// Matches SQLite's btreeSetHasContent() (btree.c:651-664).
func (p *pager) setHasContent(pgno uint32) {
	if p.hasContent == nil {
		p.hasContent = make(map[uint32]bool)
	}
	p.hasContent[pgno] = true
}

// getHasContent returns true if the page was freed as a freelist leaf within
// the current transaction and may contain content needed for savepoint rollback.
// Matches SQLite's btreeGetHasContent() (btree.c:673-676).
func (p *pager) getHasContent(pgno uint32) bool {
	return p.hasContent[pgno]
}

// effectiveReaderDbSize returns the database size in pages for a reader's
// captured snapshot header: SQLite's pagerPagecount (pager.c:3279-3306).
//
//   - hdr.nPage, the committed page count recorded in the wal-index header at
//     the reader's snapshot (sqlite3WalDbsize, wal.c:3672), when the header
//     carries one. A WAL reset keeps it (doResetWAL).
//   - Otherwise the WAL has had no commit since its index was built (a fresh
//     open of a checkpointed database), and the size is the database file's,
//     rounded up, as pagerPagecount takes it from sqlite3OsFileSize.
//
// The in-process and in-memory modes publish no wal-index header; their
// synthesized snapshot header carries the committed position's size
// (walIndex.mxCommitFrame), which only a published commit moves. As in
// SQLite's header, it is 0 until a commit records one (walIndexRecover
// zeroes the header and sets nPage from a commit frame, wal.c:1408, 1512)
// and a WAL reset keeps it, so a non-zero size is always a commit's, in
// every mode. An in-process reader without one takes the file's, as above.
// An in-memory database has no file: its master store, which stands for
// one, holds only what creation wrote until a commit is checkpointed into
// it, and before the first commit the database is that one page, page 1
// (newDatabase sets nPage = 1, btree.c:3540-3541). Its readers take 1.
//
// No reader bound-checks against p.dbSize: that atomic is the writer's
// allocation counter. An open write transaction moves it (a backup's shrink,
// a growth), and in multi-process mode it is refreshed only on the write
// path (beginWrite -> refreshHeaderFromPage1), so a process that has not
// written since a peer grew the database would reject the peer's pages as
// corrupt.
//
// A failed file-size query is the read begin's error, as pagerPagecount
// returns it (pager.c:3299-3303); there is no fallback to p.dbSize.
// DRIFT: the file-size fallback is memoized per wal-index header; C fstats every transaction See docs/btree/NOTES.md#drift-2026-11-11-3-reader-size-without-a-wal-commit-is-memoized
func (p *pager) effectiveReaderDbSize(hdr WalIndexHdr) (uint32, error) {
	if hdr.isInit != 0 && hdr.nPage != 0 {
		return hdr.nPage, nil
	}
	if !p.inMemory && p.file != nil {
		// One fstat per wal-index header, not per read begin (measured:
		// ~390 ns and an allocation, about a sixth of a point read on a
		// freshly opened database, which is in exactly this state). The
		// file's size cannot change while the header stays these 48 bytes:
		// it changes only when a checkpoint copies frames into it, frames
		// need a commit, and a commit publishes a header with a size, which
		// every later reset keeps. A header without a size appears again
		// only when the index is rebuilt over a WAL with no commit, with the
		// salts of a new WAL generation. The in-process mode's synthesized
		// header has no salts; its index is built once, at open, and its
		// iChange, the restart count, moves at every reset.
		if m := p.noWalCommitSize.Load(); m != nil && m.hdr == hdr {
			return m.nPage, nil
		}
		info, err := p.file.Stat()
		if err != nil {
			return 0, fmt.Errorf("btree: database file size: %w", err)
		}
		n := uint32((info.Size() + int64(p.pageSize) - 1) / int64(p.pageSize))
		p.noWalCommitSize.Store(&noWalCommitSize{hdr: hdr, nPage: n})
		return n, nil
	}
	if p.inMemory {
		// No commit yet: the new database's one page.
		return 1, nil
	}
	return p.dbSize.Load(), nil
}

// noWalCommitSize is effectiveReaderDbSize's memo: the database file's size
// in pages as read under a wal-index header that carries no committed size.
type noWalCommitSize struct {
	hdr   WalIndexHdr
	nPage uint32
}

// readerDbSizeBound returns the page-count upper bound to validate pgno
// against on a read path: the snapshot bound carried on the reader cache
// (pcache.dbSize), or the process-local p.dbSize when there is no reader
// cache (writer / uncached paths) or the cache bound is unset (0). This is
// the single reader-vs-writer rule for the page and overflow bound checks;
// an unset cache bound degrades safely to the previous p.dbSize behavior.
func (p *pager) readerDbSizeBound(cache *pcache) uint32 {
	if cache != nil && cache.dbSize != 0 {
		return cache.dbSize
	}
	return p.dbSize.Load()
}

// readerMinFrame returns the WAL lookup floor for a read path: the snapshot
// minFrame carried on the reader cache (captured at BeginRead, like SQLite's
// pWal->minFrame), or the live checkpoint frontier when there is no reader
// cache (writer / uncached paths, where the write lock or exclusivity rules
// out a concurrent WAL restart). An unset cache value (0) degrades to the
// live frontier.
func (p *pager) readerMinFrame(cache *pcache) uint32 {
	if cache != nil && cache.minFrame != 0 {
		return cache.minFrame
	}
	return p.wal.index.liveMinFrame()
}

// lockBtreePageCount applies SQLite's lockBtree page-count rule
// (btree.c:3294-3298, 3401-3408) to a decoded page-1 header. nPageFile is the
// pager's count (pagerPagecount, pager.c:3279-3306): the size recorded by the
// WAL's last commit, or the database file's size when the WAL has none.
//
//   - The page-1 size (offset 28) is used when it is non-zero and the
//     change-counter sentinel matches (FileChangeCount, bytes 24-27, against
//     VersionValidFor, bytes 92-95).
//   - A zero size, or the legacy VersionValidFor==0, is untrusted: the
//     pager's count stands in.
//   - A trusted size larger than the pager's count is corruption
//     (SQLITE_CORRUPT outside writable-schema mode, which any-store never
//     enables).
//
// One rule differs: SQLite treats every sentinel mismatch as "untrusted" and
// falls back to the pager's count; a non-zero VersionValidFor that differs
// from FileChangeCount is rejected here.
// DRIFT: non-zero change-counter mismatch is corruption, not an untrusted size See docs/btree/NOTES.md#drift-2026-11-11-2-nonzero-change-counter-mismatch-is-corruption
func lockBtreePageCount(h *dbHeader, nPageFile uint32) (uint32, error) {
	if h.VersionValidFor != 0 && h.VersionValidFor != h.FileChangeCount {
		return 0, fmt.Errorf("%w: VersionValidFor=%d FileChangeCount=%d", ErrHeaderCorrupt, h.VersionValidFor, h.FileChangeCount)
	}
	if h.DatabaseSize == 0 || h.VersionValidFor != h.FileChangeCount {
		return nPageFile, nil
	}
	if h.DatabaseSize > nPageFile {
		return 0, fmt.Errorf("%w: header DatabaseSize=%d exceeds the pager's page count %d", ErrHeaderCorrupt, h.DatabaseSize, nPageFile)
	}
	return h.DatabaseSize, nil
}

// page1DatabaseSize is lockBtreePageCount's size for the page 1 a reader
// holds, data, against the pager's count nPageFile, for a caller that needs
// the count alone: it reads the three fields the rule takes (the size at
// offset 28, the change counter and the version-valid-for number) and
// decodes nothing else. A header the rule refuses gives nPageFile, a bound
// no larger than the pager's: the open and every write begin judge the
// header (lockBtreePageCount).
func page1DatabaseSize(data []byte, nPageFile uint32) uint32 {
	size := binary.BigEndian.Uint32(data[28:32])
	fcc := binary.BigEndian.Uint32(data[24:28])
	vvf := binary.BigEndian.Uint32(data[92:96])
	if size == 0 || vvf != fcc || size > nPageFile {
		return nPageFile
	}
	return size
}

// pagerPageCount is SQLite's pagerPagecount (pager.c:3279-3306): walNPage,
// the database size recorded by the WAL's last commit (sqlite3WalDbsize),
// when it is non-zero, else the database file's size in pages, rounded up.
// ok is false when there is neither (a pager with no file and no WAL
// commit), and the caller has no count to check page 1 against.
func (p *pager) pagerPageCount(walNPage uint32) (nPage uint32, ok bool, err error) {
	if walNPage != 0 {
		return walNPage, true, nil
	}
	if p.file == nil {
		return 0, false, nil
	}
	info, err := p.file.Stat()
	if err != nil {
		return 0, false, err
	}
	return uint32((info.Size() + int64(p.pageSize) - 1) / int64(p.pageSize)), true, nil
}

// refreshHeaderFromPage1 refreshes p.header and p.dbSize from the committed
// page 1. Called from every beginWrite, under the WAL write lock; the writer
// cache has been cleared first when another process's commit or checkpoint
// has been detected. It is what lockBtree does at the start of every SQLite
// transaction (btree.c:3284-3298, 3401-3408):
//
//   - Page 1 is fetched whole through the writer cache (btreeGetPage →
//     readDbPage, pager.c:3031-3046): from the cache when it holds page 1,
//     else from the WAL frame when the wal-index resolves one, from the
//     database file otherwise, never one in place of the other. The file's
//     copy is older than a resolved frame. The page stays cached, where the
//     commit would have loaded it anyway.
//   - Its header must decode as a database header. An image that is not
//     one is SQLite's SQLITE_NOTADB (btree.c:3306), which any-store reports
//     as ErrHeaderCorrupt here as it does at open. A database file that
//     ends inside page 1 is damage instead, errPageCutShort (ErrCorrupt),
//     and a read of page 1 that came up short of bytes the file holds is
//     that read's error: the page getters do not zero-fill a short read
//     (dbFileReadErr, drift-7), where SQLite would zero-fill and then fail
//     the magic check. Either way the begin fails.
//   - The size comes out of lockBtreePageCount against the pager's count
//     (committedPageCount).
//
// Every failure is returned and leaves p.header and p.dbSize as they were;
// the caller keeps the header marked stale until a refresh succeeds.
// committedPageCount is the pager's count for the write transaction being
// begun (pagerPagecount, pager.c:3279-3306), the count its readers use
// (effectiveReaderDbSize): the committed size of the live wal-index header,
// which under the write lock is the snapshot page 1 is read at, or the
// database file's size when the WAL has had no commit; in the in-process and
// in-memory modes, the committed position's size, with the same fallback.
func (p *pager) committedPageCount() (uint32, error) {
	if p.inProcess || p.inMemory {
		f, n := p.wal.index.mxCommitFrame.LoadPos()
		return p.effectiveReaderDbSize(p.wal.index.synthHdr(f, n))
	}
	if live, valid := p.wal.index.readHeader(); valid {
		return p.effectiveReaderDbSize(live)
	}
	n, ok, err := p.pagerPageCount(0)
	if err == nil && !ok {
		n = p.header.DatabaseSize
	}
	return n, err
}

func (p *pager) refreshHeaderFromPage1() error {
	pg, err := p.getPageWriter(1, p.wal.nFrame.Load())
	if err != nil {
		return fmt.Errorf("refreshHeaderFromPage1: %w", err)
	}
	// Decode into a copy: deserialize assigns fields as it validates, and a
	// rejected image must not leave a half-updated header behind.
	hdr := p.header
	err = hdr.deserialize(pg.data[:dbHeaderSize])
	p.releasePage(pg)
	if err == nil {
		err = p.checkRefreshedHeader(&hdr)
	}
	if err != nil {
		// The cached copy is of no use to the transaction that will retry.
		p.writerCache.clear()
		return fmt.Errorf("refreshHeaderFromPage1: page 1: %w", err)
	}

	nPageFile, err := p.committedPageCount()
	if err != nil {
		return fmt.Errorf("refreshHeaderFromPage1: page count: %w", err)
	}
	nPage, err := lockBtreePageCount(&hdr, nPageFile)
	if err != nil {
		p.writerCache.clear()
		return fmt.Errorf("refreshHeaderFromPage1: %w", err)
	}
	p.adoptHeader(hdr)
	p.dbSize.Store(nPage)
	if debugTrace {
		trace("refreshHeaderFromPage1: nFrame=%d nBackfill=%d count=%d dbSize=%d headerSize=%d firstFree=%d totalFree=%d",
			p.wal.nFrame.Load(), p.wal.index.liveNBackfill(), nPageFile, nPage,
			p.header.DatabaseSize, p.header.FirstFreelistPg, p.header.TotalFreelistPgs)
	}
	return nil
}

// adoptHeader makes h, decoded from an image of page 1, the pager's header,
// with one field that is not the image's: the KDF salt stays keySalt, the
// one the codec was keyed with. A page image can name another salt (one a
// backup copied from its source before the destination kept its own, still
// in a WAL that was never checkpointed); the pages are sealed with the
// keyed salt's key whatever page 1 says, and every write of page 1, the
// checkpoint's copy into the main file included, writes that salt. SQLCipher
// reads its salt once, from the main file, and in its default header mode
// replaces it with the magic in every decrypted page 1
// (sqlcipher.c:1392-1409, 3271), so no image of page 1 reaches its key.
// DRIFT: page 1's salt bytes are not read from a page image; SQLite's header has no KDF salt. See docs/btree/NOTES.md#drift-2026-11-21-19-the-kdf-salt-belongs-to-the-key-setup-not-to-page-1
func (p *pager) adoptHeader(h dbHeader) {
	h.Salt = p.keySalt
	p.header = h
}

// committedCounters returns the counters from the header beginWrite
// refreshed from page 1. The caller must hold the write lock.
func (p *pager) committedCounters() (fileChangeCount, schemaCookie uint32) {
	return p.header.FileChangeCount, p.header.SchemaCookie
}

// readHeaderCountersAt reads the FileChangeCount and SchemaCookie from the
// snapshot's newest page-1 frame in [minFrame, maxFrame], or from the file
// if the window holds none. Both bounds come from the reader's begin. A
// later commit may add a new page-1 frame, a checkpoint may advance past
// one the reader still needs, and a WAL restart may reuse frame numbers
// under a slot-0 reader (wal.c:3234-3253, 3538-3541, 3582-3590).
func (p *pager) readHeaderCountersAt(maxFrame, minFrame uint32) (fileChangeCount, schemaCookie uint32, err error) {
	return p.headerCountersAt(maxFrame, minFrame, true)
}

// headerCountersAt is readHeaderCountersAt; faultHook false reads the WAL
// frame past the test-only fault hook, for the test-build check of the
// counters memo (checkSnapshotCounters), which must not use up a fault a
// test aimed at the code under test.
func (p *pager) headerCountersAt(maxFrame, minFrame uint32, faultHook bool) (fileChangeCount, schemaCookie uint32, err error) {
	if maxFrame > 0 {
		frame, gerr := p.wal.index.get(1, maxFrame, minFrame)
		if gerr != nil {
			// ErrCorrupt from a full/over-probed SHM hash chain is a hard error,
			// not a "WAL has no page 1" miss: fail rather than reading stale
			// counters from the DB file (C walFindFrame SQLITE_CORRUPT_BKPT,
			// wal.c:3593).
			return 0, 0, gerr
		}
		if frame > 0 {
			var buf [dbHeaderSize]byte
			// Propagate readWalFrameData failures — the resolved frame holds
			// the only current page-1 header; falling back to the DB file
			// would serve stale FileChangeCount/SchemaCookie, silently
			// defeating cross-process staleness detection and backup restart
			// detection. Same contract as the page getters (drift-6
			// resolution): the caller holds a reader slot, so the frame
			// cannot have been legitimately reset away.
			var err error
			if faultHook {
				err = p.readWalFrameData(frame, buf[:])
			} else {
				err = p.readWalFrameDataRaw(frame, buf[:])
			}
			if err != nil {
				return 0, 0, fmt.Errorf("btree: read page-1 header counters (WAL frame %d): %w", frame, err)
			}
			return binary.BigEndian.Uint32(buf[24:28]), binary.BigEndian.Uint32(buf[40:44]), nil
		}
	}

	// No WAL frame for page 1; read from database file or header.
	if p.file == nil {
		// InMemory: read page 1 from masterStore which is protected by
		// sync.RWMutex — safe for concurrent access from reader goroutines.
		// We cannot read p.header directly because commit() mutates
		// FileChangeCount/SchemaCookie without synchronization, which would
		// be a data race with concurrent BeginRead callers.
		var buf [dbHeaderSize]byte
		if p.master != nil && p.master.readPageInto(1, buf[:]) {
			return binary.BigEndian.Uint32(buf[24:28]), binary.BigEndian.Uint32(buf[40:44]), nil
		}
		// masterStore has no page 1 yet (before first checkpoint); header
		// is safe to read because no concurrent writer exists at this point.
		return p.header.FileChangeCount, p.header.SchemaCookie, nil
	}
	var buf [dbHeaderSize]byte
	if _, err := p.file.ReadAt(buf[:], 0); err != nil {
		return 0, 0, err
	}
	return binary.BigEndian.Uint32(buf[24:28]), binary.BigEndian.Uint32(buf[40:44]), nil
}

// readWalFrameData reads the first `len(buf)` bytes of page data from a WAL
// frame. Unlike wal.readFrame, this does not check the in-process nFrame
// counter, making it safe for cross-process reads where another process wrote
// the frame. For InMemory mode (memFrames), it reads from the in-memory frames.
func (p *pager) readWalFrameData(frame uint32, buf []byte) error {
	// Test-only fault-injection hook, shared with readFrame/readFrameRaw; see
	// walReadFrameFaultHook.
	if hook := walReadFrameFaultHook.Load(); hook != nil {
		if err := (*hook)(frame); err != nil {
			return err
		}
	}
	return p.readWalFrameDataRaw(frame, buf)
}

// readWalFrameDataRaw is readWalFrameData without the fault hook.
func (p *pager) readWalFrameDataRaw(frame uint32, buf []byte) error {
	// Use the immutable inMemory flag instead of checking the mutable memFrames
	// slice header to avoid a data race with writeFramesMem's append.
	if p.wal.inMemory {
		p.wal.mu.RLock()
		defer p.wal.mu.RUnlock()
		idx := frame - 1
		if idx < uint32(len(p.wal.memFrames)) {
			copy(buf, p.wal.memFrames[idx].data)
			return nil
		}
		return errWalFrameRange
	}
	if p.wal.file == nil {
		return ErrClosed
	}
	frameSize := int64(walFrameSize) + int64(p.pageSize)
	offset := int64(walHeaderSize) + int64(frame-1)*frameSize + walFrameSize
	if n, err := p.wal.file.ReadAt(buf, offset); err != nil || n < len(buf) {
		return frameReadResult(len(buf), n, err)
	}
	return nil
}

// pagerStress is the pcache stress callback invoked when the writer's cache
// is full and all clean pages are exhausted. It spills a single dirty page
// to the WAL without committing, or to the file of a temporary database,
// making it clean and evictable.
// Only the writer's cache has xStress set; reader caches have no stress callback.
// Modeled after SQLite's pagerStress() (pager.c:4609-4681).
// DRIFT: pagerStress guards pgno==1; C relies on page-1 staying pinned (never a victim) See docs/btree/NOTES.md#old-drift-pagerstress-page1-exclusion
// DRIFT: pagerStress spills only for pagerWriter without closeInvalidated, and writeFrames re-checks under the WAL mutex; C needs no test, since a close cannot end its transaction under a statement See docs/btree/NOTES.md#drift-2026-11-16-2-pagerstress-spills-only-for-the-live-writer
// DRIFT: any error of the spill's write puts the transaction in the error state, not only I/O and disk-full; the rollback cleans up, C's pager_unlock does once no page is referenced See docs/btree/NOTES.md#drift-2026-11-21-13-the-error-state-of-a-failed-spill
func (p *pager) pagerStress(pg *page) error {
	st := pagerState(p.state.Load())

	// Defense-in-depth: do not spill in error state (SQLite pager.c:4632).
	// SQLite marks this path NEVER() — it should be unreachable because the
	// page getters and the write operations test the state before they reach
	// pcache.create — but the guard prevents writing to a WAL that may end
	// in a torn frame if the invariant is violated.
	if st == pagerError {
		return nil
	}

	// Spill only for the write transaction that holds the WAL write lock.
	// SQLite's pagerStress has no such test because it never needs one: a
	// page is dirty only inside a write transaction (pager_write asserts a
	// writer state, pager.c:6056-6059), walFrames asserts the write lock
	// (wal.c:4049), and the connection mutex (sqlite3_step, vdbeapi.c:923;
	// sqlite3Close, main.c:1263) keeps a close from ending the transaction
	// while a statement still fetches pages. rollbackForClose does end it
	// so: it rewinds the log to the transaction's base frame and releases
	// the write lock without touching the dirty cache. DB.Close runs it
	// only once the writer gate is closed and empty (writerGate), and no
	// call of the transaction, so no spill, follows it; the guard is the
	// pager's own, for a rescue that runs under an operation, as the tests
	// of the guard run it. A spill after such a rescue would land where
	// the next writer, in this process or another, appends. The guard has
	// two steps. This
	// one refuses a spill that starts after the rescue: rollbackForClose
	// leaves the state pagerOpen, and sets closeInvalidated, which is loaded
	// after the state, before it demotes it. A spill that passed this test
	// just before the rescue is stopped by the second: writeFrames tests
	// writeEndedByClose under the WAL mutex before it writes, and the rescue
	// sets it, rewinds the log and releases the write lock under that
	// mutex, so the spill writes either entirely before the rewind, which
	// drops its frame, or nothing (errWriteEndedByClose below). A refused
	// page stays dirty and the cache grows past its limit, as under
	// doNotSpill.
	if st != pagerWriter || p.closeInvalidated.Load() {
		return nil
	}
	if testStressGuardPassedHook != nil {
		testStressGuardPassedHook()
	}

	// Do not spill if OFF or ROLLBACK flags are set (SQLite pager.c:4636-4641).
	if p.doNotSpill&(spillFlagOff|spillFlagRollback) != 0 {
		return nil
	}

	// Page 1 contains the database header and must not be spilled. We guard
	// it explicitly because page 1 may become unpinned between b-tree
	// operations (see the page1-exclusion DRIFT on this func's doc comment).
	if pg.pgno == 1 {
		return nil
	}

	// subjournalPageIfRequired equivalent (SQLite pager.c:4647):
	// Save page data for savepoint rollback before spilling.
	if len(p.savepoints) > 0 {
		sp := &p.savepoints[len(p.savepoints)-1]
		if _, exists := sp.pages[pg.pgno]; !exists {
			dataCopy := allocPageBuffer(int(p.pageSize), false)
			copy(dataCopy, pg.data)
			sp.pages[pg.pgno] = dataCopy
		}
	}

	// Write the page to WAL without commit (SQLite pager.c:4649), or to a
	// temporary database's file (pager_write_pagelist, pager.c:4670).
	var err error
	if p.temp != nil {
		err = p.temp.writePage(pg.pgno, pg.data)
	} else {
		err = p.wal.writeFrames([]*page{pg}, false, 0)
	}
	if err != nil {
		if errors.Is(err, errWriteEndedByClose) {
			// Close ended the transaction after the guard above: nothing
			// was written, and the transaction is not this goroutine's to
			// clean up. A refused spill.
			return nil
		}
		// pager_error (pager.c:1947-1960, from pager.c:4680): the error is
		// recorded and the state moves to pagerError, nothing else. The
		// b-tree operation that asked for a page is still running and holds
		// pointers into the cache, so the cache stays as it is, this page
		// still dirty. The fetch fails with the error (pcache.create), every
		// later fetch, write and the commit return it (writeStateErr), the
		// call ends the transaction's cursors as it returns (halt), and the
		// rollback discards the cache, rewinds the log and releases the write
		// lock (rollbackLocked). SQLite's cleanup, pager_unlock once no page
		// is referenced, discards the cache and releases the write lock
		// (pager.c:1853-1864, 1904-1917); it rewinds no log, and the next
		// writer's walIndexAppend clears the index entries of the spilled
		// frames (wal.c:1320-1329). A transaction Close has ended meanwhile
		// (rollbackForClose) is left as Close left it.
		p.errCode = err
		p.state.CompareAndSwap(int32(pagerWriter), int32(pagerError))
		return err
	}

	// The page is in the log: tell the backups, as pagerWalFrames does for
	// every page it logs, a spill as much as a commit (pager.c:3219-3225,
	// called from pagerStress at pager.c:4649). What they get is not
	// committed; no Step runs while this transaction is open (Backup.Step),
	// and if it does not commit they start over (backupOwed).
	p.backupOwed.Store(true)
	p.spillBuf[0] = pg
	p.dispatchBackupUpdate(p.spillBuf[:])
	p.spillBuf[0] = nil

	// Mark the page as clean so it becomes evictable (SQLite pager.c:4677).
	p.writerCache.makeClean(pg)

	if testAfterSpillHook != nil {
		testAfterSpillHook()
	}
	return nil
}

// testAfterSpillHook, when non-nil, runs once pagerStress has written a
// spilled page to the WAL. Test-only.
var testAfterSpillHook func()

// testStressGuardPassedHook, when non-nil, runs in pagerStress once a spill
// has passed the writer-state guard, before anything is written. Test-only.
var testStressGuardPassedHook func()

// commit writes all dirty pages to WAL and commits the transaction.
// hasChanges reports whether the write transaction has anything to commit:
// dirty pages, header changes (freelist, size) or spilled WAL frames. A
// transaction without changes commits empty, leaving the counters alone.
func (p *pager) hasChanges() bool {
	return p.writerCache.nDirty > 0 || p.header != p.savedHeader ||
		p.wal.nFrame.Load() > p.walBaseFrame()
}

// testIgnorePage1HeaderDiff leaves the header comparison out of
// commitNeedsPage1: a deliberate fault the page-1 property test must catch.
// Test-only; set before any transaction runs.
var testIgnorePage1HeaderDiff bool

// page1OnChange reports whether this file's commits write page 1 only when
// they have to (commitNeedsPage1): schema format 6 and later. The format of
// a file is fixed when it is opened or created (setLeafRule) and never
// changes under an open handle, so neither does the rule.
func (p *pager) page1OnChange() bool {
	return p.schemaFormat.Load() >= schemaFormatPage1OnChange
}

// commitNeedsPage1 decides whether a schema format 6 commit writes page 1. In
// SQLite page 1 is in a WAL commit when it is dirty, or as the frame that
// carries the commit mark when no other page is (pager.c:6500-6512), and every
// write to its header makes it dirty (sqlite3PagerWrite on pPage1 at each
// freelist change, growth and meta write). Here the header is a struct the
// commit serializes, so page 1 is written when
//
//   - the header differs from the one the transaction began with (its size,
//     freelist, schema cookie, any other field), or
//   - page 1 itself is dirty (the catalog's root, a savepoint restore), or
//   - no page is dirty: every change was spilled, and page 1 carries the
//     commit mark.
//
// It is called once the schema cookie has moved and before the change
// counter is set.
// DRIFT: page 1 is written when its header bytes change, not whenever a freelist or size write touched it; net-zero header changes skip the frame See docs/btree/NOTES.md#drift-2026-11-12-5-page-1-written-when-its-header-changes
func (p *pager) commitNeedsPage1() bool {
	if (p.header != p.savedHeader && !testIgnorePage1HeaderDiff) || p.writerCache.nDirty == 0 {
		return true
	}
	pg := p.writerCache.hashFind(1)
	return pg != nil && pg.dirty
}

// schemaChanged increments SchemaCookie; in a schema format 5 file
// dataChanged increments FileChangeCount, which a schema format 6 file sets
// from dbFileVers whenever page 1 is written. Returns the WAL frame count and
// the new counter values.
// DRIFT: in schema format 5 FileChangeCount is bumped only on dataChanged=true, in every commit; read by v2.4.x peers only See docs/btree/NOTES.md#drift-77-filechangecount-bumped-conditionally-not-unconditionally
// DRIFT: commit doesn't prune dirty pages pgno>dbSize before WAL write (no nTruncate prune) See docs/btree/NOTES.md#drift-78-commit-does-not-prune-dirty-pages-above-dbsize-before-wal-wr
// testCommitPrePublishHook / testCommitPostPublishHook, when non-nil, run
// inside commit immediately before / after wal.writeFrames publishes the
// commit frame — the boundary that decides whether a panic unwind must roll
// back (pre) or must NOT (post: the transaction is durably committed).
// Test-only.
var (
	testCommitPrePublishHook  func()
	testCommitPostPublishHook func()
)

// DRIFT: the commit of a transaction in the error state returns the error and rolls the transaction back; C's sqlite3PagerCommitPhaseOne returns it and leaves the transaction to the VDBE's rollback See docs/btree/NOTES.md#drift-2026-11-21-13-the-error-state-of-a-failed-spill
func (p *pager) commit(dataChanged, schemaChanged bool) (nFrame, newFCC, newSC uint32, err error) {
	p.writerOpMu.Lock()
	defer p.writerOpMu.Unlock()
	if st := pagerState(p.state.Load()); st != pagerWriter {
		err := p.writeStateErr()
		if st == pagerError {
			// The commit of a transaction in the error state reports the
			// error (sqlite3PagerCommitPhaseOne, pager.c:6480) and, as any
			// failed commit here, ends the transaction: it is rolled back.
			_ = p.rollbackLocked()
		}
		return 0, 0, 0, err
	}

	if debugTrace {
		trace("commit: dbSize=%d savepoints=%d dirtyPages=%d hasContent=%d",
			p.dbSize.Load(), len(p.savepoints), p.writerCache.nDirty, len(p.hasContent))
	}

	// Update the in-memory header with current database size.
	p.header.DatabaseSize = p.dbSize.Load()

	// Determine if there are real changes: dirty data pages, header
	// modifications (freelist, dbSize changes), or spilled pages. Counter
	// increments are deferred until we confirm there's something to commit.
	// nDirty counts the pages that would be collected.
	// The nFrame check catches transactions where all dirty pages were spilled
	// (making nDirty zero) but a commit frame is still needed.
	hasRealChanges := p.hasChanges()

	if !hasRealChanges {
		// Empty transaction — counters not incremented.
		p.state.Store(int32(pagerOpen))
		p.freeSavepointPageBuffers(0, len(p.savepoints))
		p.savepoints = p.savepoints[:0]
		p.resetCursors()
		clear(p.hasContent)
		p.wal.endWrite()
		return 0, p.header.FileChangeCount, p.header.SchemaCookie, nil
	}

	// There are real changes. The schema cookie is part of the header the
	// commit writes, so it moves before page 1 is decided on, as SQLite's
	// sqlite3BtreeUpdateMeta makes page 1 writable when it writes the cookie
	// (btree.c:10466-10468).
	if schemaChanged {
		p.header.SchemaCookie++
	}
	page1OnChange := p.page1OnChange()
	writePage1 := true
	if page1OnChange {
		writePage1 = p.commitNeedsPage1()
	} else {
		// Schema format 5: page 1 in every commit, its change counter
		// moved by MarkDataChanged, for v2.4.x processes, which watch it.
		if dataChanged {
			p.header.FileChangeCount++
		}
		// Keep VersionValidFor in lockstep with FileChangeCount. pager.open
		// asserts they match; a writer that advances FileChangeCount must
		// also update VersionValidFor or the next opener will reject the
		// DB as corrupt.
		p.header.VersionValidFor = p.header.FileChangeCount
	}

	if writePage1 {
		pg1, err := p.getWritablePage(1)
		if err != nil {
			p.pagerError(err)
			return 0, 0, 0, err
		}
		if page1OnChange {
			// pager_write_changecounter (pager.c:3084-3097): page 1 as last
			// read, plus one, in the change counter and in VersionValidFor.
			// Computed once page 1 is in hand, as SQLite fetches the carrier
			// (pager.c:6506) before pagerWalFrames writes it (pager.c:3218):
			// a load of page 1 just now has refreshed dbFileVers.
			p.header.FileChangeCount = p.dbFileVers.Load() + 1
			p.header.VersionValidFor = p.header.FileChangeCount
		}
		p.header.serialize(pg1.data[:dbHeaderSize])
		if debugTrace {
			trace("commit: page1 dbSize=%d firstFree=%d totalFree=%d fcc=%d sc=%d",
				p.header.DatabaseSize, p.header.FirstFreelistPg, p.header.TotalFreelistPgs,
				p.header.FileChangeCount, p.header.SchemaCookie)
		}
		p.releasePage(pg1)
	}

	// Collect the authoritative dirty set once, now that page 1 is dirty if
	// the commit writes it. Single collection mirrors SQLite (pager.c:6502).
	p.dirtyBuf = p.writerCache.appendDirtyPages(p.dirtyBuf[:0])

	if debugTrace {
		dirtyPgnos := make([]uint32, 0, len(p.dirtyBuf))
		for _, pg := range p.dirtyBuf {
			dirtyPgnos = append(dirtyPgnos, pg.pgno)
		}
		trace("commit: writing %d dirty pages to WAL %v", len(p.dirtyBuf), dirtyPgnos)
	}

	// From here until every page is sent, the backups are owed this
	// commit's pages: if the commit is published and then unwinds, they
	// must not go on as if nothing was committed.
	p.backupOwed.Store(true)

	if testCommitPrePublishHook != nil {
		testCommitPrePublishHook()
	}

	// Write all dirty pages to WAL
	if err := p.wal.writeFrames(p.dirtyBuf, true, p.dbSize.Load()); err != nil {
		p.pagerError(err)
		return 0, 0, 0, err
	}

	// Capture nFrame atomically for checkpoint threshold decision.
	nFrame = p.wal.nFrame.Load()

	if testCommitPostPublishHook != nil {
		testCommitPostPublishHook()
	}
	if checkPage1Invariant.Load() {
		p.assertPage1AfterCommit(writePage1)
	}

	// Notify online backups that these pages have new committed content.
	// ~ sqlite3BackupUpdate dispatch (backup.c:687). Must happen here,
	// AFTER the WAL frames are durable, so dst sees committed data only.
	p.dispatchBackupUpdate(p.dirtyBuf)
	p.backupOwed.Store(false)

	// Mark all pages as clean
	for _, pg := range p.dirtyBuf {
		p.writerCache.makeClean(pg)
	}
	p.resetCursors()

	// Truncate the cache to the current database size. Pages beyond dbSize
	// are stale (freed during the transaction, e.g. from freelist growth or
	// page consolidation) and must not accumulate across transactions.
	// Matches SQLite pager_end_transaction (pager.c:2134):
	//   sqlite3PcacheTruncate(pPager->pPCache, pPager->dbSize);
	// which is called from sqlite3PagerCommitPhaseTwo (pager.c:6738).
	p.writerCache.truncate(p.dbSize.Load())

	p.freeSavepointPageBuffers(0, len(p.savepoints))
	p.savepoints = p.savepoints[:0]
	clear(p.hasContent)
	p.state.Store(int32(pagerOpen))
	p.wal.endWrite()

	return nFrame, p.header.FileChangeCount, p.header.SchemaCookie, nil
}

// rollback discards all changes in the current write transaction.
func (p *pager) rollback() error {
	p.writerOpMu.Lock()
	defer p.writerOpMu.Unlock()
	return p.rollbackLocked()
}

// unwindWriter is the panic-unwind cleanup for a writer whose Commit or
// Rollback panicked mid-pager. Its job is to leave the pager and the WAL
// writer state safe for the NEXT writer — which is NOT always a rollback:
//
//   - Commit frame already published (mxCommitFrame advanced past the
//     transaction's start frame): the transaction IS durably committed — the
//     panic struck in post-publish bookkeeping (backup dispatch, cache
//     cleaning/truncate). Rolling back here would rewind nFrame and zero the
//     WAL-index hash entries BELOW the still-advanced mxCommitFrame and reset
//     the checksum chain behind it — committed data turns invisible to
//     readers and the next writer starts a broken frame chain: silent loss of
//     a durable commit. Instead, keep the header and every piece of WAL
//     accounting exactly as the successful publish left them and discard only
//     the writer-side state (cache contents are already durable in the WAL;
//     discarding just forces re-reads).
//   - Not published: an ordinary discard rollback (rollbackLocked restores
//     nFrame/checksums/header to the pre-transaction snapshot).
//
// State-guarded and idempotent: when the state machine already left
// pagerWriter (e.g. the panic struck inside endWrite on the empty-commit
// path), it still re-runs the WAL write-lock release, which tolerates an
// unheld lock — the lock staying held would block every future writer in
// every process.
func (p *pager) unwindWriter() {
	p.writerOpMu.Lock()
	defer p.writerOpMu.Unlock()
	st := pagerState(p.state.Load())
	if st != pagerWriter && st != pagerError {
		p.wal.endWrite()
		return
	}
	if p.wal.index.mxCommitFrame.LoadLocal() > p.walBaseFrame() {
		// Published: the commit is real. Writer-side discard only.
		p.resetCursors()
		for _, pg := range p.writerCache.dirtyPages() {
			p.writerCache.discard(pg.pgno)
		}
		p.writerCache.clear()
		p.freeSavepointPageBuffers(0, len(p.savepoints))
		p.savepoints = p.savepoints[:0]
		clear(p.hasContent)
		p.state.Store(int32(pagerOpen))
		p.wal.endWrite()
		return
	}
	_ = p.rollbackLocked()
}

// rollbackLocked is the inner rollback implementation. Caller must hold writerOpMu.
// DRIFT: no sqlite3WalUndo; rollback resets wal.nFrame to savedWalFrame + rollbackToFrame trims pages See docs/btree/NOTES.md#old-drift-wal-undo-via-pager-rollback
// DRIFT: a rollback in the error state cleans up and clears the error; C's sqlite3PagerRollback returns errCode and leaves the cleanup to pager_unlock See docs/btree/NOTES.md#drift-2026-11-21-13-the-error-state-of-a-failed-spill
func (p *pager) rollbackLocked() error {
	st := pagerState(p.state.Load())
	if st != pagerWriter && st != pagerError {
		return nil
	}

	// The cursors of a transaction in the error state were ended as the
	// call that met the error returned (halt). They are ended here again
	// with its error before the cache goes, as a failed commit's are
	// (pagerError): a cursor left pinning pages of the cache would unpin
	// them, at its Close, in the next transaction's hands. The error state
	// fails every fetch, so a cursor whose key would need one is tripped
	// without its position.
	if st == pagerError {
		p.tripCursors(0, p.writeStateErr(), 0)
	}
	p.resetCursors()

	// A rollback that undoes anything restarts the backups: pagerRollbackWal
	// runs pagerUndoCallback for every logged and every dirty page, and it
	// ends in sqlite3BackupRestart (pager.c:3147-3166, 3139). A spilled
	// page's uncommitted content was sent to them.
	undid := p.writerCache.nDirty > 0 || p.wal.nFrame.Load() > p.walBaseFrame()

	// Suppress spills during rollback (SQLite pager.c:2457).
	p.doNotSpill |= spillFlagRollback

	// Discard all dirty pages from cache
	dirtyPages := p.writerCache.dirtyPages()
	for _, pg := range dirtyPages {
		p.writerCache.discard(pg.pgno)
	}

	// Discard all dirty pages and spilled (clean) pages from cache.
	// Their cached content is stale after rollback. clear() keeps buffers
	// in pFree for reuse.
	p.writerCache.clear()

	// Roll back spilled frames in the WAL index. Spilled frames in the WAL
	// file are harmless (no commit marker), but pageMap entries and maxFrame
	// must be restored to the pre-transaction state.
	base := p.walBase()
	p.wal.index.rollbackToFrame(base.frame)
	// Restore nFrame so the next transaction overwrites the dead spill frames
	// instead of writing past them. Also restore cumulative checksums so the
	// checksum chain is correct when frames are overwritten.
	p.wal.nFrame.Store(base.frame)
	p.wal.cksum1 = base.cksum1
	p.wal.cksum2 = base.cksum2

	// Truncate in-memory WAL frames to match restored nFrame. Without this,
	// writeFramesMem appends past the stale entries, and readFrame(N) reads
	// memFrames[N-1] which points to rolled-back data instead of new data.
	if p.wal.inMemory {
		p.wal.mu.Lock()
		p.wal.memFrames = p.wal.memFrames[:base.frame]
		p.wal.mu.Unlock()
	}

	// Restore the database header from the snapshot saved at beginWrite (fix 5.2).
	// This ensures FirstFreelistPg, TotalFreelistPgs, and DatabaseSize are
	// reverted to their pre-transaction values after dirty pages are discarded.
	// The page count is the one the transaction began with, not the header's
	// field, which an untrusted header leaves at 0.
	p.header = p.savedHeader
	p.dbSize.Store(p.savedDbSize)

	p.doNotSpill &^= spillFlagRollback
	p.freeSavepointPageBuffers(0, len(p.savepoints))
	p.savepoints = p.savepoints[:0]
	clear(p.hasContent)
	if undid || p.backupOwed.Load() {
		p.backupOwed.Store(false)
		p.dispatchBackupRestart()
	}
	p.errCode = nil
	p.state.Store(int32(pagerOpen))
	p.wal.endWrite()
	return nil
}

// rollbackForClose is a variant of rollbackLocked for use by DB.Close().
// It only performs WAL-level rollback and lock release — all writer-owned
// state (the cache, hasContent, header, savepoints, WAL checksums) is left
// untouched. DB.Close calls it with the writer gate closed and no call of
// the transaction in flight (writerGate), so nothing reads that state
// concurrently any more; it is left alone all the same, because the tests
// of the spill guard run this from inside an operation. The database is
// closing: pager.close releases the cache (destroyEndedWriterCache) and the
// savepoints, and the rest goes with the pager.
// Caller must hold writerOpMu; it takes the WAL mutex inside it, the order
// a commit's writeFrames takes them in.
// DRIFT: ends the write transaction under the WAL mutex and marks the WAL (writeEndedByClose) for a writer still running; C cannot close under a statement See docs/btree/NOTES.md#drift-2026-11-16-2-pagerstress-spills-only-for-the-live-writer
func (p *pager) rollbackForClose() {
	st := pagerState(p.state.Load())
	if st != pagerWriter && st != pagerError {
		return
	}

	// Mark the writer transaction as invalidated by Close BEFORE demoting
	// the pager state: the abandoned writer goroutine loads the state first
	// and then calls writeStateErr, so this ordering guarantees it observes
	// ErrClosed rather than ErrReadOnly.
	p.closeInvalidated.Store(true)

	// The WAL side runs under the WAL mutex, which a spill holds from its
	// test of writeEndedByClose in writeFrames to its last write: a spill
	// that passed pagerStress's guard before closeInvalidated was set has
	// either written its frame by now, and the rewind below drops it, or
	// will find writeEndedByClose set and write nothing. The base frame is
	// read under the mutex too: a spill's restart of the log moves it.
	w := p.wal
	w.mu.Lock()
	defer w.mu.Unlock()
	w.writeEndedByClose = true

	// Roll back spilled frames in the WAL index.
	baseFrame := p.walBaseFrame()
	w.index.rollbackToFrame(baseFrame)
	w.nFrame.Store(baseFrame)
	if w.inMemory {
		w.memFrames = w.memFrames[:baseFrame]
	}

	// Skip hasContent, header, savepoints, and WAL
	// checksum restoration — all are writer-owned, non-atomic state that
	// a writer goroutine still inside an operation would be reading (the
	// spill guard's tests run this from there). pager.close releases the
	// savepoints; the rest does not matter after Close().

	p.state.Store(int32(pagerOpen))
	w.endWrite()
}

// pagerError ends the write transaction after a failed commit, whose error
// is err: the error state and its cleanup at once. It ensures the WAL
// write lock is released (fix 2.2) so that other connections are not blocked
// indefinitely. Modeled after SQLite's pager_error() + pager_unlock() which
// calls sqlite3WalEndWriteTransaction() when in PAGER_ERROR state.
//
// Only the commit calls it, where no b-tree operation is running and the
// transaction ends whatever the outcome. A spill that fails under a running
// operation records the error and leaves the cleanup to the rollback
// (pagerStress).
//
// Recovery path: the cache is purged, the header is restored from the saved
// snapshot, and the state transitions back to pagerOpen before this function
// returns — callers must NOT rely on a persistent error state to fence out
// subsequent transactions (anystore's failed-commit DDL unwind gates itself
// for exactly this reason; see db.ddlUnwindGate).
// DRIFT: pagerError eager-cleans a failed commit (purge/WAL-rollback/unlock); C pager_error only sets errCode, defers See docs/btree/NOTES.md#old-drift-pagererror-eager-cleanup
//
// The commit's error, whatever it is, is the error state's, unless a failed
// spill has stored one already, and the transaction's cursors are ended
// with it, not with the "read-only" a pager without a writer answers.
// SQLite's pager_error stores only an SQLITE_IOERR or SQLITE_FULL
// (pager.c:1955-1958), and a failed WAL commit returns pagerWalFrames' code
// without entering the error state (pager.c:6512). sqlite3VdbeHalt then
// rolls the transaction back with sqlite3RollbackAll(db, SQLITE_OK)
// (vdbeaux.c:3417-3425), which passes SQLITE_OK on to sqlite3BtreeRollback
// (main.c:1505): the cursors are saved and go on, unless a save fails,
// which trips all of them with its error (btree.c:4526-4533). A statement
// that fails before its commit takes another path: a full disk or no
// memory with a statement journal rolls back the statement alone
// (vdbeaux.c:3372-3373), and otherwise SQLITE_ABORT_ROLLBACK trips the
// cursors (vdbeaux.c:3378).
// DRIFT: a failed commit's error, whatever it is, is stored in errCode and ends the transaction's cursors; C's failed WAL commit never enters PAGER_ERROR, and its rollback (trip code SQLITE_OK) saves the cursors, which go on unless a save fails See docs/btree/NOTES.md#drift-2026-11-24-5-a-failed-commit-ends-its-cursors-with-its-error
func (p *pager) pagerError(err error) {
	if p.errCode == nil {
		p.errCode = err
	}
	p.state.Store(int32(pagerError))

	// The transaction's cursors are ended before the cache is purged
	// (sqlite3BtreeRollback with a tripCode, btree.c:4526): they pin pages
	// of it, and would otherwise be saved through a purged page by the
	// next transaction's writes.
	p.tripCursors(0, p.writeStateErr(), 0)
	p.resetCursors()

	// Purge the cache — its contents cannot be trusted after an error.
	dirtyPages := p.writerCache.dirtyPages()
	for _, pg := range dirtyPages {
		p.writerCache.discard(pg.pgno)
	}
	p.writerCache.clear()

	// Roll back spilled frames in the WAL index and restore nFrame/checksums.
	// Without this, pageMap and nFrame remain inflated after error recovery,
	// causing checkpoint to copy uncommitted spill data to the database.
	base := p.walBase()
	p.wal.index.rollbackToFrame(base.frame)
	p.wal.nFrame.Store(base.frame)
	p.wal.cksum1 = base.cksum1
	p.wal.cksum2 = base.cksum2

	// Restore the committed position: the commit path advances it before
	// writeHeader (wal.go), so a writeHeader failure leaves it ahead of the
	// rolled-back WAL state. At beginWrite() time its frame equals nFrame,
	// the transaction's base, and a restart inside the transaction moves
	// the base to the start of the new log while keeping the size
	// (walRestartHdr, wal.c:2146-2160); SQLite's undo goes back to that
	// start too (wal.c:3829-3835). The base frame then, and the size the
	// transaction began with.
	p.wal.index.mxCommitFrame.StorePos(base.frame, p.savedCommitNPage)

	// Truncate in-memory WAL frames to match restored nFrame.
	if p.wal.inMemory {
		p.wal.mu.Lock()
		p.wal.memFrames = p.wal.memFrames[:base.frame]
		p.wal.mu.Unlock()
	}

	// Restore the database header to pre-transaction state, and the page
	// count the transaction began with.
	p.header = p.savedHeader
	p.dbSize.Store(p.savedDbSize)

	p.freeSavepointPageBuffers(0, len(p.savepoints))
	p.savepoints = p.savepoints[:0]

	clear(p.hasContent)

	// The transaction is gone, with whatever it sent the backups: they
	// start over, as pager_reset restarts them in SQLite's error cleanup
	// (pager.c:1910-1912).
	p.backupOwed.Store(false)
	p.dispatchBackupRestart()

	// Release the WAL write lock so other writers are not blocked (fix 2.2).
	p.wal.endWrite()

	// Transition back to open state now that we have cleaned up.
	// This mirrors SQLite's pager_unlock() which transitions from
	// PAGER_ERROR -> PAGER_OPEN after clearing the error.
	p.errCode = nil
	p.state.Store(int32(pagerOpen))
}

// freeSavepointPageBuffers returns page copy buffers from savepoints[from:to]
// to the page buffer pool. Must be called before truncating the savepoints slice.
func (p *pager) freeSavepointPageBuffers(from, to int) {
	for i := from; i < to; i++ {
		for _, data := range p.savepoints[i].pages {
			freePageBuffer(data, false)
		}
		clear(p.savepoints[i].pages)
	}
}

// savepoint creates a new savepoint and returns its ID.
// Page copies are saved lazily in getWritablePage when pages are actually modified.
// DRIFT: opening a savepoint in the error state returns the error; C's sqlite3PagerOpenSavepoint does not test errCode See docs/btree/NOTES.md#drift-2026-11-21-13-the-error-state-of-a-failed-spill
func (p *pager) savepoint() (int, error) {
	if pagerState(p.state.Load()) != pagerWriter {
		return 0, p.writeStateErr()
	}

	id := len(p.savepoints)
	dbSz := p.dbSize.Load()
	walFr := p.wal.nFrame.Load()
	if debugTrace {
		trace("savepoint: creating id=%d dbSize=%d walFrame=%d dirtyPages=%d hasContent=%d",
			id, dbSz, walFr, p.writerCache.nDirty, len(p.hasContent))
	}
	p.savepoints = append(p.savepoints, savepointState{
		schemaSeq: p.schemaSeq,
		id:        id,
		dbSize:    dbSz,
		pages:     make(map[uint32][]byte),
		walHdr: WalIndexHdr{
			isInit:      1,
			mxFrame:     walFr,
			aFrameCksum: [2]uint32{p.wal.cksum1, p.wal.cksum2},
		},
		walGen: p.wal.logGen.Load(),
		header: p.header, // snapshot header for rollback (fix 9.3)
	})
	return id, nil
}

// rollbackToSavepoint rolls back to the given savepoint, restoring pages.
// DRIFT: dbFileVers is restored when page 1 was restored or the header or page count moved since the savepoint; SQLite restores it whenever page 1 was journaled, a net-zero header change included See docs/btree/NOTES.md#drift-2026-11-12-5-page-1-written-when-its-header-changes
func (p *pager) rollbackToSavepoint(id int) error {
	if pagerState(p.state.Load()) != pagerWriter {
		return p.writeStateErr()
	}
	if id < 0 || id >= len(p.savepoints) {
		return ErrInvalidSavepoint
	}

	sp := &p.savepoints[id]

	if debugTrace {
		trace("rollbackToSavepoint: id=%d spDbSize=%d currentDbSize=%d numSavepoints=%d cachedPages=%d",
			id, sp.dbSize, p.dbSize.Load(), len(p.savepoints), p.writerCache.nPage)
	}

	// Suppress spills during savepoint rollback (SQLite pager.c:2457).
	p.doNotSpill |= spillFlagRollback

	// Whether the header moved since the savepoint: its fields, or the page
	// count, which growth moves before commit writes it into the header.
	// SQLite writes every such change into page 1 and so journals page 1
	// at the savepoint (sqlite3PagerWrite on pPage1 at btree.c:6555,
	// 6761-6785, 6844), and its playback restores dbFileVers from the
	// journaled image (pager.c:2481-2484).
	headerMoved := p.header != sp.header || p.dbSize.Load() != sp.dbSize
	page1Restored := false

	// Discard pages allocated after the savepoint.
	p.writerCache.truncate(sp.dbSize)

	// Roll back spilled frames in the WAL index to the savepoint's WAL position.
	// The savepoint's position in the log, or the start of the new log if the
	// writer started it over after the savepoint was taken
	// (sqlite3WalSavepointUndo, wal.c:3829-3835).
	spBase := p.wal.base(walPos{gen: sp.walGen, frame: sp.walHdr.mxFrame, cksum1: sp.walHdr.aFrameCksum[0], cksum2: sp.walHdr.aFrameCksum[1]})
	p.wal.index.rollbackToFrame(spBase.frame)
	// Restore nFrame and cumulative checksums so the next write overwrites
	// the dead spill frames with a correct checksum chain.
	p.wal.nFrame.Store(spBase.frame)
	p.wal.cksum1 = spBase.cksum1
	p.wal.cksum2 = spBase.cksum2

	// If an in-tx frame-reuse overwrote a frame past the savepoint's
	// position, drop the pending checksum rewrite — that frame is
	// now discarded. Mirrors SQLite wal.c:3832-3834.
	p.wal.resetIReCksumIfPast(spBase.frame)

	// Truncate in-memory WAL frames to match restored nFrame.
	if p.wal.inMemory {
		p.wal.mu.Lock()
		p.wal.memFrames = p.wal.memFrames[:spBase.frame]
		p.wal.mu.Unlock()
	}

	// Restore saved page copies from all savepoints being rolled back.
	// Iterate from NEWEST to OLDEST (fix 9.1): this ensures that when a page
	// has copies at multiple savepoint levels, the oldest (correct) copy is
	// written last and wins. This is analogous to SQLite's pDone bitvec that
	// skips pages already restored — our reverse iteration achieves the same
	// result by letting the oldest copy overwrite newer ones.
	//
	// Skip any saved copy whose page number is above the target savepoint's
	// original dbSize. This mirrors SQLite, which resets pPager->dbSize to
	// pSavepoint->nOrig (pager.c:3426) and then has pager_playback_one_page
	// skip every journaled page with pgno > pPager->dbSize (pager.c:2341).
	// The comparison is against the single restored dbSize (the target
	// savepoint's nOrig), not each inner savepoint's, so capture it once
	// before the loop. Without this guard, pages allocated after the target
	// savepoint would be resurrected as ghost dirty pages above dbSize.
	target := sp.dbSize
	for i := len(p.savepoints) - 1; i >= id; i-- {
		if debugTrace {
			trace("rollbackToSavepoint: restoring sp[%d] pages (%d entries)", i, len(p.savepoints[i].pages))
		}
		for pgno, data := range p.savepoints[i].pages {
			if pgno > target {
				continue
			}
			// Find the page in cache, or create a new one if evicted.
			pg := p.writerCache.fetch(pgno)
			if pg == nil {
				var err error
				if pg, err = p.writerCache.create(pgno, 2); err != nil {
					// Not reached: spills are off (spillFlagRollback).
					// A playback that stopped half-way would leave a
					// cache that cannot be trusted: the transaction can
					// only be rolled back.
					p.doNotSpill &^= spillFlagRollback
					p.errCode = err
					p.state.CompareAndSwap(int32(pagerWriter), int32(pagerError))
					return err
				}
			}
			{
				copy(pg.data, data)
				off := 0
				if pgno == 1 {
					off = dbHeaderSize
				}
				// Whatever the page is now: a header that stayed would be that
				// of the discarded content (pageReinit, btree.c:2478-2495).
				pg.header.deserialize(pg.data[off:])
				// Also restore the database header if this is page 1 (fix 9.3),
				// and dbFileVers from the restored image (pager.c:2481-2484).
				// The oldest copy is restored last, so it is the one kept.
				if pgno == 1 {
					header := p.header
					header.deserialize(pg.data[:dbHeaderSize])
					p.adoptHeader(header)
					p.dbSize.Store(p.header.DatabaseSize)
					p.dbFileVers.Store(binary.BigEndian.Uint32(data[24:28]))
					page1Restored = true
				}
				// Re-dirty pages that were made clean by pagerStress spill.
				// Without this, spilled pages remain clean after data
				// restoration, and their content is lost at commit because
				// appendDirtyPages only collects dirty pages.
				if !pg.dirty {
					p.writerCache.makeDirty(pg)
				}
				p.writerCache.release(pg)
			}
		}
	}

	// Restore database header from savepoint snapshot (fix 9.3).
	// This covers the case where page 1 was not in any savepoint's page map
	// but the header was modified in memory (e.g., freelist changes).
	// SQLite would have journaled page 1 at that change and restores
	// dbFileVers from it: page 1's change counter as the savepoint found it,
	// which is the header's.
	if !page1Restored && headerMoved {
		p.dbFileVers.Store(sp.header.FileChangeCount)
	}
	p.header = sp.header
	p.dbSize.Store(sp.dbSize)

	p.doNotSpill &^= spillFlagRollback

	// Free page buffers from discarded savepoints (above target).
	// Savepoint[id] is kept active — its page copies remain for future rollback.
	p.freeSavepointPageBuffers(id+1, len(p.savepoints))

	// Remove savepoints above the target but keep the target itself.
	// This matches SQLite's behavior (pager.c:7025): ROLLBACK TO keeps the
	// savepoint active so it can be released or rolled back again later.
	p.savepoints = p.savepoints[:id+1]

	p.schemaRolledBack(sp.schemaSeq)
	return nil
}

// releaseSavepoint releases a savepoint and all savepoints above it,
// merging their changes into the parent savepoint (or transaction).
// DRIFT: out-of-range savepoint release errors in Go vs C documented no-op (OK) See docs/btree/NOTES.md#drift-61-out-of-range-savepoint-release-errors-instead-of-no-op
func (p *pager) releaseSavepoint(id int) error {
	if pagerState(p.state.Load()) != pagerWriter {
		return p.writeStateErr()
	}
	if id < 0 || id >= len(p.savepoints) {
		return ErrInvalidSavepoint
	}

	if debugTrace {
		trace("releaseSavepoint: id=%d numSavepoints=%d", id, len(p.savepoints))
	}
	// Merge page copies down to parent savepoint
	if id > 0 {
		parent := &p.savepoints[id-1]
		for i := id; i < len(p.savepoints); i++ {
			for pgno, data := range p.savepoints[i].pages {
				if _, exists := parent.pages[pgno]; !exists {
					parent.pages[pgno] = data // transfer ownership to parent
				} else {
					freePageBuffer(data, false) // parent already has a copy
				}
			}
			clear(p.savepoints[i].pages)
		}
	} else {
		// No parent — free all page buffers from all savepoints.
		p.freeSavepointPageBuffers(0, len(p.savepoints))
	}

	p.savepoints = p.savepoints[:id]
	return nil
}

// checkpointWithMode runs a WAL checkpoint with the specified mode.
// Does NOT take pager.mu.Lock — readers can continue during checkpoint.
// The WAL's busy handler is used for FULL/RESTART/TRUNCATE modes to wait
// for readers that block progress, matching SQLite's behavior. For
// non-PASSIVE modes an incomplete backfill (or a write-lock downgrade)
// surfaces ErrBusy from wal.checkpointWithMode; we only dispatch a backup
// restart on success, so a BUSY result correctly suppresses it.
func (p *pager) checkpointWithMode(mode CheckpointMode) error {
	err := p.wal.checkpointWithMode(p.file, p.master, mode, p.wal.busyHandler)
	// A TRUNCATE checkpoint of this process resets the WAL and restarts no
	// backup: walRestartHdr changes the connection's own pWal->hdr
	// (wal.c:2151-2154), so its next read sees no change and pager_reset,
	// which is what restarts backups (pager.c:1774), does not run. A backup
	// holds no frame number between Steps.
	return err
}

// tryCheckpoint is the automatic checkpoint after a commit: PASSIVE, as
// SQLite's is (sqlite3WalDefaultHook → sqlite3_wal_checkpoint, main.c). It
// never blocks a writer or a reader and never resets the log; once the whole
// log is in the database file, the next writer starts it over
// (wal.restartLogLocked).
func (p *pager) tryCheckpoint() error {
	return p.wal.checkpointPassive(p.file, p.master)
}

// writeOverflowChainMulti writes multiple data segments to a chain of overflow
// pages without assembling them into a contiguous intermediate buffer.
// This matches SQLite's fillInCell streaming pattern (btree.c:7158-7239).
func (p *pager) writeOverflowChainMulti(segments ...[]byte) (uint32, error) {
	if pagerState(p.state.Load()) != pagerWriter {
		return 0, p.writeStateErr()
	}

	usable := overflowPageUsable(p.usableSize())
	var firstPgno uint32
	var prevPg *page
	var totalLen int

	// Current page write position
	var pg *page
	spaceLeft := 0

	for _, seg := range segments {
		totalLen += len(seg)
		for len(seg) > 0 {
			if spaceLeft == 0 {
				// Allocate a new overflow page. Pass the previous
				// overflow page's pgno as the locality hint so the
				// freelist picks a physically nearby leaf — matches
				// SQLite fillInCell (btree.c:7197 `allocateBtreePage(
				// pBt, &pOvfl, &pgnoOvfl, pgnoOvfl, 0)`). For the
				// first overflow page in a chain prevPg is nil and we
				// pass 0 (no hint) — matches btree.c:7131
				// `pgnoOvfl = 0`.
				var nearby uint32
				if prevPg != nil {
					nearby = prevPg.pgno
				}
				newPg, err := p.allocatePageNear(nearby)
				if err != nil {
					// Release the currently-held overflow page before
					// returning, mirroring C fillInCell's allocation-failure
					// path (btree.c:7235-7238: releasePage(pToRelease);
					// return rc;). prevPg is nil on the first overflow page
					// (releasePage no-ops on nil), matching C's pToRelease==0.
					p.releasePage(prevPg)
					return 0, err
				}
				if firstPgno == 0 {
					firstPgno = newPg.pgno
				}
				if prevPg != nil {
					binary.BigEndian.PutUint32(prevPg.data[0:4], newPg.pgno)
					p.releasePage(prevPg)
				}
				binary.BigEndian.PutUint32(newPg.data[0:4], 0)
				pg = newPg
				prevPg = pg
				spaceLeft = usable
			}

			n := len(seg)
			if n > spaceLeft {
				n = spaceLeft
			}
			copy(pg.data[4+usable-spaceLeft:], seg[:n])
			seg = seg[n:]
			spaceLeft -= n
		}
	}
	if prevPg != nil {
		p.releasePage(prevPg)
	}
	if debugTrace {
		trace("writeOverflowChain: firstPg=%d totalDataLen=%d", firstPgno, totalLen)
	}
	return firstPgno, nil
}

// readOverflowChainAt reads data from a chain of overflow pages into buf,
// using the writer's page cache (getPage). Suitable for the writer path.
// DRIFT: no aOverflow[] cursor cache; overflow chains re-walked from start each read (perf, not corruption) See docs/btree/NOTES.md#old-drift-no-aoverflow-page-cache
func (p *pager) readOverflowChainAt(firstPgno uint32, buf []byte, walMaxFrame uint32) error {
	usable := overflowPageUsable(p.usableSize())
	pgno := firstPgno
	off := 0

	// Compute max iterations to prevent infinite loops on circular chains (fix 8.2).
	maxIter := len(buf)/usable + 2
	if maxIter < 10 {
		maxIter = 10
	}
	iter := 0
	dbSize := p.dbSize.Load()

	for pgno != 0 && off < len(buf) {
		if pgno < 2 || pgno > dbSize {
			return ErrCorrupt
		}
		iter++
		if iter > maxIter {
			return ErrCorrupt
		}

		pg, err := p.getPage(pgno)
		if err != nil {
			return err
		}
		chunk := usable
		if chunk > len(buf)-off {
			chunk = len(buf) - off
		}
		copy(buf[off:off+chunk], pg.data[4:4+chunk])
		pgno = binary.BigEndian.Uint32(pg.data[0:4])
		p.releasePage(pg)
		off += chunk
	}
	// Post-loop completeness check: if the chain's next-page pointer became 0
	// before all requested bytes were transferred, the overflow chain ended
	// prematurely. Mirrors C accessPayload (btree.c:5327-5330
	// `if( rc==SQLITE_OK && amt>0 ) return SQLITE_CORRUPT_PAGE(pPage)`).
	if off < len(buf) {
		return ErrCorrupt
	}
	return nil
}

// readOverflowChainReader reads overflow chain data using the reader's private
// cache. Pages are cached across overflow reads within the same transaction.
// Falls back to the writer path (readOverflowChainAt) if no reader cache.
func (p *pager) readOverflowChainReader(firstPgno uint32, buf []byte, walMaxFrame uint32, cache *pcache) error {
	if cache == nil {
		return p.readOverflowChainAt(firstPgno, buf, walMaxFrame)
	}
	usable := overflowPageUsable(p.usableSize())
	pgno := firstPgno
	off := 0

	maxIter := len(buf)/usable + 2
	if maxIter < 10 {
		maxIter = 10
	}
	iter := 0
	// Reader snapshot bound: accept overflow pages a peer allocated after we
	// opened (cache is non-nil here). See pcache.dbSize / readerDbSizeBound.
	dbSize := p.readerDbSizeBound(cache)

	for pgno != 0 && off < len(buf) {
		if pgno < 2 || pgno > dbSize {
			return ErrCorrupt
		}
		iter++
		if iter > maxIter {
			return ErrCorrupt
		}
		pg, err := p.getPageReader(pgno, walMaxFrame, cache)
		if err != nil {
			return err
		}
		chunk := usable
		if chunk > len(buf)-off {
			chunk = len(buf) - off
		}
		copy(buf[off:off+chunk], pg.data[4:4+chunk])
		pgno = binary.BigEndian.Uint32(pg.data[0:4])
		p.releasePage(pg)
		off += chunk
	}
	// Post-loop completeness check: chain ended before all requested bytes were
	// transferred. Mirrors C accessPayload (btree.c:5327-5330).
	if off < len(buf) {
		return ErrCorrupt
	}
	return nil
}

// readOverflowAt reads amt bytes from an overflow chain starting at byte offset
// skip into the chain payload. Copies directly into dst. Matches SQLite's
// accessPayload() offset logic — skips overflow pages that fall before skip,
// then copies from the first relevant page onward.
func (p *pager) readOverflowAt(firstPgno uint32, skip, amt int, dst []byte, walMaxFrame uint32, cache *pcache) error {
	usable := overflowPageUsable(p.usableSize())
	pgno := firstPgno
	off := 0 // current byte offset in chain payload

	maxIter := (skip+amt)/usable + 2
	if maxIter < 10 {
		maxIter = 10
	}
	iter := 0
	// Reader snapshot bound (falls back to p.dbSize when cache is nil — the
	// writer/uncached path). See pcache.dbSize / readerDbSizeBound.
	dbSize := p.readerDbSizeBound(cache)
	written := 0

	for pgno != 0 && written < amt {
		if pgno < 2 || pgno > dbSize {
			return ErrCorrupt
		}
		iter++
		if iter > maxIter {
			return ErrCorrupt
		}

		end := off + usable // byte range [off, end) in this page
		if end <= skip {
			// Entire page falls before our region — just follow the pointer.
			// Read page only to get the next-page pointer.
			var pg *page
			var err error
			if cache != nil {
				pg, err = p.getPageReader(pgno, walMaxFrame, cache)
			} else {
				pg, err = p.getPage(pgno)
			}
			if err != nil {
				return err
			}
			pgno = binary.BigEndian.Uint32(pg.data[0:4])
			p.releasePage(pg)
			off = end
			continue
		}

		// This page overlaps our region.
		var pg *page
		var err error
		if cache != nil {
			pg, err = p.getPageReader(pgno, walMaxFrame, cache)
		} else {
			pg, err = p.getPage(pgno)
		}
		if err != nil {
			return err
		}

		// Compute which bytes of this page's data [0, usable) to copy.
		srcStart := 0
		if skip > off {
			srcStart = skip - off
		}
		srcEnd := usable
		if written+(srcEnd-srcStart) > amt {
			srcEnd = srcStart + (amt - written)
		}
		copy(dst[written:], pg.data[4+srcStart:4+srcEnd])
		written += srcEnd - srcStart

		pgno = binary.BigEndian.Uint32(pg.data[0:4])
		p.releasePage(pg)
		off = end
	}
	// Post-loop completeness check: chain ended before amt bytes were
	// transferred. Mirrors C accessPayload (btree.c:5327-5330).
	if written < amt {
		return ErrCorrupt
	}
	return nil
}

// freeOverflowChain frees the overflow chain of a cell, if it has one: as many
// pages as the cell's payload needs. The last page's pointer is not read
// (clearCellOverflow, btree.c:6964-7030).
func (p *pager) freeOverflowChain(c cellData) error {
	if c.spilled == 0 {
		return nil
	}
	n, pgno := p.overflowPages(c.spilled), c.overflowPg
	// A chain has fewer pages than the file. SQLite finds out as it frees them, and
	// has a statement journal to undo it.
	if n >= p.dbSize.Load() {
		return ErrCorrupt
	}
	for ; n > 0; n-- {
		if pgno < 2 || pgno > p.dbSize.Load() || p.pageInUse(pgno) {
			return ErrCorrupt
		}
		next := uint32(0)
		if n > 1 {
			pg, err := p.getPage(pgno)
			if err != nil {
				return err
			}
			next = binary.BigEndian.Uint32(pg.data)
			p.releasePage(pg)
			if next == pgno {
				return ErrCorrupt
			}
		}
		if err := p.freePage(pgno); err != nil {
			return err
		}
		pgno = next
	}
	return nil
}

// overflowPages is the number of overflow pages that hold size bytes (nOvfl,
// btree.c:6987).
func (p *pager) overflowPages(size uint32) uint32 {
	perPage := uint32(overflowPageUsable(p.usableSize()))
	return (size + perPage - 1) / perPage
}

// truncateTo shrinks the database to the given page count. Matches
// SQLite's sqlite3PagerTruncateImage (pager.c). Discards writerCache
// entries above the new size (via pcache.truncate) and updates the
// atomic dbSize so subsequent writes see the new bound. The on-disk file
// is physically shrunk to the committed page count at the next full-backfill
// checkpoint (wal.checkpointWithMode's post-backfill dbFile.Truncate, matching
// SQLite walCheckpoint wal.c:2320-2329).
// DRIFT: truncateTo eagerly drops dirty pages (savepoint hazard) + adds non-C guards See docs/btree/NOTES.md#drift-79-truncateto-eager-dirty-page-drop-and-extra-guards
func (p *pager) truncateTo(newDbSize uint32) error {
	if pagerState(p.state.Load()) != pagerWriter {
		return p.writeStateErr()
	}
	if newDbSize == 0 {
		return errors.New("btree: cannot truncate to zero pages")
	}
	cur := p.dbSize.Load()
	if newDbSize >= cur {
		return nil
	}
	p.writerCache.truncate(newDbSize)
	p.dbSize.Store(newDbSize)
	p.header.DatabaseSize = newDbSize
	return nil
}

// attachBackup registers a Backup object to receive update/restart
// callbacks. ~ attachBackupObject (backup.c:302–309).
func (p *pager) attachBackup(b *Backup) {
	p.backupsMu.Lock()
	p.backups = append(p.backups, b)
	p.backupsMu.Unlock()
}

// detachBackup removes a Backup from the list. ~ inverse of
// attachBackupObject; called by Backup.Finish (~ backup.c:589–597).
func (p *pager) detachBackup(b *Backup) {
	p.backupsMu.Lock()
	defer p.backupsMu.Unlock()
	for i, x := range p.backups {
		if x == b {
			p.backups = append(p.backups[:i], p.backups[i+1:]...)
			return
		}
	}
}

// dispatchBackupUpdate notifies every registered Backup that the given
// dirty pages have been committed to this pager's WAL. Called from
// pager.commit just after wal.writeFrames succeeds, so the page data
// we hand to each backup is the authoritative post-commit version.
// ~ sqlite3BackupUpdate dispatch (backup.c:687–688).
func (p *pager) dispatchBackupUpdate(dirty []*page) {
	p.backupsMu.Lock()
	if len(p.backups) == 0 {
		p.backupsMu.Unlock()
		return
	}
	// Copy the slice so callbacks can run outside the lock without
	// nesting b.mu under backupsMu.
	bs := make([]*Backup, len(p.backups))
	copy(bs, p.backups)
	p.backupsMu.Unlock()

	if testBackupDispatchHook != nil {
		testBackupDispatchHook(0)
	}
	for _, pg := range dirty {
		if testBackupDispatchHook != nil {
			testBackupDispatchHook(pg.pgno)
		}
		for _, b := range bs {
			b.update(pg.pgno, pg.data)
		}
	}
}

// testBeforeBeginWriteHook, when non-nil, runs at the top of beginWrite: the
// caller holds its read snapshot and not yet the WAL write lock. Test-only.
var testBeforeBeginWriteHook func(p *pager)

// testBackupDispatchHook, when non-nil, runs in dispatchBackupUpdate: with 0
// once the list of backups is copied, then with each page number before the
// page is sent. Test-only.
var testBackupDispatchHook func(pgno uint32)

// dischargeBackups restarts the attached backups if the write transaction
// that is ending still owes them (backupOwed). Called on every way out of a
// write transaction, before the write lock of this process is released, so
// no Step can run in between.
func (p *pager) dischargeBackups() {
	if p.backupOwed.CompareAndSwap(true, false) {
		p.dispatchBackupRestart()
	}
}

// dispatchBackupRestart notifies every registered Backup to restart
// from page 1. ~ sqlite3BackupRestart (backup.c:701–707).
func (p *pager) dispatchBackupRestart() {
	p.backupsMu.Lock()
	if len(p.backups) == 0 {
		p.backupsMu.Unlock()
		return
	}
	bs := make([]*Backup, len(p.backups))
	copy(bs, p.backups)
	p.backupsMu.Unlock()
	for _, b := range bs {
		b.restart()
	}
}

// withWriteLock acquires WAL_WRITE_LOCK exclusive via the configured busy
// handler (in multi-process mode) and holds it through fn. In-process and
// in-memory modes skip the lock entirely and pass locked=false.
//
// The unlock is deferred in one place — callers cannot leak the lock on
// early-return or panic. SQLite's equivalent is the explicit unlock pair
// inside sqlite3WalClose (wal.c:2530-2545); we pick the defer idiom
// because our close body has multiple exits.
//
// Must be called with p.mu held (same contract as pager.close).
func (p *pager) withWriteLock(fn func(locked bool) error) error {
	locked := false
	if !p.inProcess && !p.inMemory {
		if err := walBusyLock(p.wal.index, p.wal.busyHandler, lockWrite, lockExclusive); err == nil {
			locked = true
			defer func() { _ = p.wal.index.unlock(lockWrite, lockExclusive) }()
		}
	}
	return fn(locked)
}

// databaseIsUnmoved reports whether the live DB file on disk is still the same
// physical file (same device+inode) that was opened, so that the close-time
// checkpoint is safe to run into p.file. Models SQLite's databaseIsUnmoved
// (pager.c:4142-4159) + fileHasMoved (os_unix.c:1623-1632): if the DB file was
// renamed, unlinked, or relinked out from under the open fd, checkpointing into
// the (now detached or unrelated) inode would silently lose the committed
// transaction or clobber an unrelated file, so the checkpoint must be skipped.
//
// Returns true (unmoved) for:
//   - in-memory DB (analog of C tempFile short-circuit, pager.c:4146);
//   - dbSize==0 (C dbSize==0 short-circuit, pager.c:4147 — a brand-new/empty DB);
//   - !openIdentOK (no real inode available, e.g. non-unix / VFS-injected file):
//     analog of C SQLITE_NOTFOUND "HAS_MOVED unimplemented → assume unmoved"
//     fallback (pager.c:4150-4154), preserving today's behavior there.
//
// Otherwise it stats p.path and returns false on any stat error (file moved or
// gone) or on a (device,inode) mismatch against the identity captured at open.
func (p *pager) databaseIsUnmoved() bool {
	if p.inMemory || p.dbSize.Load() == 0 || !p.openIdentOK {
		return true
	}
	return dbFileUnmoved(p.path, p.openDev, p.openIno)
}

// close closes the pager, WAL, and database file.
// By default the last client checkpoints the WAL and truncates it before closing.
// See sqlite3PagerClose (pager.c:4187-4194) and sqlite3WalClose (wal.c:2522-2555).
// DRIFT: last-client close truncates -wal to zero but never unlinks it (SQLite deletes) See docs/btree/NOTES.md#drift-55-wal-file-truncated-but-never-unlinked-on-last-client-close
func (p *pager) close() error {
	p.mu.Lock()
	defer p.mu.Unlock()

	var walCloseErr error
	if p.wal != nil {
		isLastClient := false
		switch {
		case p.inMemory:
			// InMemory: no peers, always last.
			isLastClient = true
		case p.disableCheckpointOnClose:
			// SQLITE_NoCkptOnClose leaves the buffer NULL (pager.c:4187-4194),
			// skipping the exclusive lock, checkpoint and sidecar deletion.
		case !p.databaseIsUnmoved():
			// databaseIsUnmoved gate: matches SQLite's sqlite3PagerClose
			// (pager.c:4189-4191), which passes a non-NULL buffer to
			// sqlite3WalClose (enabling the close-time checkpoint) only when
			// databaseIsUnmoved(pPager)==SQLITE_OK. A NULL buffer (moved DB)
			// skips the WHOLE lock+checkpoint+truncate arm in sqlite3WalClose
			// (the `if( zBuf!=0 && ...)` gate at wal.c:2522). Skipping is the
			// safe behavior: if the DB file was renamed/unlinked/relinked
			// out from under this fd, checkpointing into p.file would write
			// committed WAL frames into a path that is no longer the real
			// database — silently losing the transaction on the visible
			// path or clobbering an unrelated file now living at p.path.
			if debugTrace {
				trace("close: skipping close-time checkpoint, DB file moved/unlinked since open (path=%s)", p.path)
			}
		default:
			// The exclusive lock on the database file comes first, as in
			// sqlite3WalClose (wal.c:2522-2523 `SQLITE_OK==(rc =
			// sqlite3OsLock(pWal->pDbFd, SQLITE_LOCK_EXCLUSIVE))`): every
			// attached process holds the file shared for as long as it is
			// attached (pager.open), so with the lock this connection is the
			// only one, and stays the only one until the file is closed. The
			// checkpoint and the truncate both run under it: no other process
			// can commit between the checkpoint's last look at the log and
			// the truncate. Without the lock neither runs (the body of that
			// `if` is skipped) and the WAL is left to the processes still
			// attached.
			//
			// In-process mode has held the file exclusively since open
			// (dbLock.exclusive).
			if p.inProcess {
				isLastClient = true
			} else if p.file != nil {
				ok, err := upgradeDBLock(p.file)
				if err != nil {
					if debugTrace {
						trace("close: DB-file exclusive upgrade error: %v", err)
					}
				} else {
					isLastClient = ok
				}
			}
			if !isLastClient {
				if debugTrace {
					trace("close: not the last client, no checkpoint, WAL left alone")
				}
			} else {
				// WAL_WRITE_LOCK is held across checkpoint+truncate.
				// sqlite3WalClose switches the connection to exclusive
				// locking mode instead (wal.c:2525-2527), where its wal-index
				// locks are not taken at all; here the lock is free, its
				// last holder being gone, and taking it lets the torn-header
				// repair below run as a writer's. withWriteLock defers the
				// unlock, so an early return or a panic inside the closure
				// cannot leak it.
				_ = p.withWriteLock(func(lockedWrite bool) error {
					if debugTrace {
						trace("close: starting passive checkpoint before WAL truncation, dbSize=%d lockedWrite=%v", p.dbSize.Load(), lockedWrite)
					}
					// A torn wal-index header must be repaired before the
					// checkpoint reads its frontier. The PASSIVE checkpoint
					// would take the write lock for that itself, but this
					// close already holds it, so do it here, as
					// walIndexReadHdr does for a caller with
					// pWal->writeLock set (wal.c:2706-2711). On failure the
					// checkpoint and the truncate are skipped.
					var cpErr error
					if lockedWrite {
						_, cpErr = p.wal.indexReadHdr(true, false)
					}
					if cpErr == nil {
						cpErr = p.wal.checkpointPassive(p.file, p.master)
					}
					// The WAL is truncated only after a checkpoint that
					// completed (wal.c:2531 `if( rc==SQLITE_OK )`). What C
					// does then depends on the persistent-WAL setting: it
					// deletes the file unless the WAL is persistent
					// (wal.c:2536-2540), and truncates a persistent one to
					// zero only under a non-negative size limit (`else if(
					// pWal->mxWalSize>=0 )`, wal.c:2541-2548), leaving it as
					// it is otherwise. Here it is always truncated, never
					// deleted (drift-55). With a shared wal-index the
					// truncate also needs the write lock: a close that could
					// not take it does not know the log is not being
					// written.
					if cpErr == nil && (lockedWrite || p.inProcess) {
						if debugTrace {
							trace("close: TRUNCATING WAL (cpErr=nil isLastClient=true) nBackfill=%d mxFrame=%d",
								p.wal.index.liveNBackfill(), p.wal.authoritativeMxFrame())
						}
						// Debugging aid: BTREE_KEEP_WAL_ON_CLOSE=1 keeps the exact WAL
						// bytes the close-time checkpoint consumed, so a post-mortem can
						// replay the backfill decision after truncation. Deliberately NOT
						// tied to debugtrace: trace logging serializes the hot paths
						// (logger mutex + write syscalls) and suppresses the very races
						// being hunted. One getenv + one file copy at close is inert.
						// O_EXCL: first close wins (the workload process), so a later
						// verifier open+close cannot clobber the evidence with its
						// already-truncated WAL.
						if os.Getenv("BTREE_KEEP_WAL_ON_CLOSE") == "1" {
							if walBytes, rerr := os.ReadFile(p.path + "-wal"); rerr == nil {
								if f, ferr := os.OpenFile(p.path+"-wal.pretruncate", os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0644); ferr == nil {
									_, _ = f.Write(walBytes)
									_ = f.Close()
								}
							}
						}
						p.wal.truncateFile()
						p.closeCheckpointed = true
					} else if debugTrace {
						trace("close: NOT truncating WAL (cpErr=%v lockedWrite=%v)", cpErr, lockedWrite)
					}
					return nil
				})
				// Still under the exclusive lock on the database file, which
				// goes only with p.closeFile below.
				if p.closeCheckpointed && p.onCloseCheckpointed != nil {
					p.onCloseCheckpointed()
				}
			}
		}
		walCloseErr = p.wal.close(isLastClient)
	}

	if p.wgate.closed() {
		p.destroyEndedWriterCache()
	} else {
		p.writerCache.destroy()
	}
	// The savepoints go with the pager, as sqlite3PagerClose releases them
	// (pager_unlock, releaseAllSavepoints, pager.c:1850; asserted gone at
	// 4228): after a Close that ended a write transaction they hold its
	// page images. So does the last commit's page list, which would keep a
	// lent leaf (destroyEndedWriterCache) reachable from the closed handle
	// after its cursor; SQLite's dirty list is the page cache's, freed with
	// it (sqlite3PcacheClose, pager.c:4227).
	p.freeSavepointPageBuffers(0, len(p.savepoints))
	p.savepoints = nil
	p.dirtyBuf = nil

	var err error
	if p.temp != nil {
		err = p.temp.close()
	}

	// Tear down the mmap reader before closing the file so the fd
	// remains valid during munmap. Matches SQLite's unixUnmapfile
	// ordering (os_unix.c:5562-5566, called before the fd close).
	if p.dbMmap != nil {
		_ = p.dbMmap.unmap()
		p.dbMmap = nil
	}

	if p.file != nil {
		err = p.closeFile()
	}
	// The openDBs entry goes once the fd is closed: a same-process reopen
	// racing this close is refused until the handle is fully gone.
	if f := testBeforeRegistryDeleteHook; f != nil {
		f(p)
	}
	p.leaveOpenDBs()
	if !p.inMemory && !p.closeCheckpointed && walCloseErr != nil {
		// DRIFT: report retained WAL close errors. See docs/btree/NOTES.md#drift-2026-12-03-1-retained-wal-close-errors
		return errors.Join(walCloseErr, err)
	}
	return err
}

// testBeforeRegistryDeleteHook runs in close with every fd of the pager
// closed and its openDBs entry still present.
var testBeforeRegistryDeleteHook func(p *pager)

// createdRoot is a tree created in the write transaction: its root and
// the schema count as it was created.
type createdRoot struct {
	root uint32
	seq  uint64
}

// lentPage is a page buffer that a cursor of an ended write transaction
// still pins: n cursors pin it.
type lentPage struct {
	data []byte
	n    int
}

// destroyEndedWriterCache is the disposal of the writer cache of a write
// transaction that DB.Close ended under its goroutine (writerGate). That
// goroutine makes no further call into the pager, but it can still be
// reading a key or a value an earlier call returned, and those are slices of
// the leaf a cursor pins (Cursor.Key, Cursor.Value); a read or an in-leaf
// step of a cursor that stands on its leaf can also be running, outside
// the gate (Cursor.readsPinnedLeaf). Such a leaf is lent: its buffer
// returned to the pool or to the slab now could be reused by another database
// while its borrower reads it.
//
// So the leaves the transaction's cursors pin are taken out of the cache
// first, untouched: neither the page nor the cursor that pins it is written
// here, only the cache's and the list's links. The rest of the cache is
// destroyed as any other. A lent buffer of the default allocator stays with
// its page and goes when the cursor does. One of the slab is noted in lent
// until the cursor that pins it is moved or closed (Cursor.abandon), which
// is where the slice it handed out stops being valid: the slab is the
// process's fixed budget, and a slot that is not returned is lost to it. A
// cursor that is never used again keeps its slot.
//
// The cursors are taken off the pager's list: they stay their owner's, and
// the closed pager keeps none of them reachable.
//
// SQLite has no counterpart: no close ends a transaction under an open
// statement, and with it a cursor. sqlite3_close refuses while one is
// unfinalized, sqlite3_close_v2 leaves the close to its finalize (main.c:1283,
// 1371), and sqlite3BtreeClose asserts that no cursor of the handle is open
// (btree.c:2924-2935).
// DRIFT: the leaves that cursors of a transaction ended by Close pin outlive the page cache; C cannot close under an open cursor See docs/btree/NOTES.md#drift-2026-11-21-25-close-waits-for-the-writers-call-in-flight
func (p *pager) destroyEndedWriterCache() {
	p.lentMu.Lock()
	defer p.lentMu.Unlock()
	var lent map[*page]lentPage
	for c := p.cursors; c != nil; {
		for i := range c.stack {
			pg := c.stack[i].pg
			if pg == nil {
				continue
			}
			if lent == nil {
				lent = make(map[*page]lentPage)
			}
			l := lent[pg]
			if l.n == 0 {
				l.data = pg.data
				if pg.inCache && pg.cache == p.writerCache {
					p.writerCache.hashRemove(pg)
				}
			}
			l.n++
			lent[pg] = l
		}
		// The link is the list's; linked is the cursor's own flag, which a
		// call running outside the gate reads.
		next := c.nextCursor
		c.nextCursor = nil
		c = next
	}
	p.cursors = nil
	p.writerCache.destroy()
	if p.useSlab {
		p.lent = lent
	}
}

// returnLent ends a cursor's pin of pg, a page of a write transaction that
// DB.Close ended: the last pin of a lent slab buffer returns it. Caller
// holds lentMu.
func (p *pager) returnLent(pg *page) {
	l, ok := p.lent[pg]
	if !ok {
		return
	}
	if l.n--; l.n > 0 {
		p.lent[pg] = l
		return
	}
	delete(p.lent, pg)
	freePageBuffer(l.data, p.useSlab)
}

// linkCursor adds a writer's cursor to the list the writes save
// (btreeCursor, btree.c:4741).
func (p *pager) linkCursor(c *Cursor) {
	c.nextCursor = p.cursors
	c.linked = true
	c.openedSeq = p.schemaSeq
	p.cursors = c
}

// unlinkCursor removes a closed cursor from the list
// (sqlite3BtreeCloseCursor, btree.c:4826). A cursor not on the list —
// closed after the write transaction forgot it — touches nothing.
func (p *pager) unlinkCursor(c *Cursor) {
	if !c.linked {
		return
	}
	if p.cursors == c {
		p.cursors = c.nextCursor
	} else {
		for prev := p.cursors; prev != nil; prev = prev.nextCursor {
			if prev.nextCursor == c {
				prev.nextCursor = c.nextCursor
				break
			}
		}
	}
	c.nextCursor = nil
	c.linked = false
}

// saveAllCursors saves the position of every writer cursor open on the
// tree rooted at root, every tree for root 0, before the tree is modified
// (saveAllCursors, btree.c:806): the next move or read of each seeks its
// key again. The common case, no cursor open, is the caller's nil check.
func (p *pager) saveAllCursors(root uint32) error {
	for c := p.cursors; c != nil; c = c.nextCursor {
		if root != 0 && c.bt.rootPage != root {
			continue
		}
		if err := c.savePosition(); err != nil {
			return err
		}
	}
	return nil
}

// hasPinnedCursor reports whether a writer cursor open on the tree rooted at
// root stands on an entry: its leaf is pinned, and the caller of a write may
// hold slices of it.
func (p *pager) hasPinnedCursor(root uint32) bool {
	for c := p.cursors; c != nil; c = c.nextCursor {
		if c.bt.rootPage == root && (c.state == cursorValid || c.state == cursorSkipNext) {
			return true
		}
	}
	return false
}

// tripCursors ends every writer cursor open on the tree rooted at root,
// every tree for root 0, with err (sqlite3BtreeTripAllCursors,
// btree.c:4467): their pages are released, and every later use reports
// err. seq is the schema event that drops the tree, 0 for the end of a
// failed write. With a root, a cursor that has ended stays as it is: it may
// be of a dropped tree whose root page this one has taken.
func (p *pager) tripCursors(root uint32, err error, seq uint64) {
	for c := p.cursors; c != nil; c = c.nextCursor {
		if root == 0 || c.bt.rootPage == root && c.state != cursorFault {
			c.trip(err, seq)
		}
	}
}

// halt ends every writer cursor with errCode as a call of the write
// transaction returns an error in the error state: SQLite's statement halt
// (sqlite3VdbeHalt closes the statement's cursors, vdbeaux.c:3335, and
// rolls back with a trip code, vdbeaux.c:3378, which trips the others,
// btree.c:4533). The call that met the failed spill has stopped using its
// pages by then. Without the halt, a cursor positioned on another tree
// would go on stepping through the leaf it pins, a step that needs no
// fetch. The cursors are faulted without a save: the transaction can only
// be rolled back, and the rollback ends every cursor for good. Every call
// that returns errCode passes through the halt, as every SQLite statement
// that ends in an error halts: the call that met the failed spill, and
// each later one, whether a fetch failed, the state test of a savepoint
// call did, or a cursor the halt faulted reported its fault. A cursor
// opened since the failure is ended by the next of them. Commit is the
// exception: it rolls the transaction back, and the rollback ends the
// cursors (rollbackLocked, pagerError). A transaction DB.Close ended is
// left as Close left it.
// Writer's goroutine only.
// DRIFT: every cursor is faulted and no read cursor is saved, and the error state outlives the halt See docs/btree/NOTES.md#drift-2026-11-21-13-the-error-state-of-a-failed-spill
func (p *pager) halt() {
	if p.errCode == nil || p.closeInvalidated.Load() {
		return
	}
	for c := p.cursors; c != nil; c = c.nextCursor {
		c.fault(p.errCode)
	}
}

// rootCreated records a tree created in the transaction, for the
// rollback of a savepoint opened before it.
func (p *pager) rootCreated(root uint32) {
	p.schemaSeq++
	p.createdRoots = append(p.createdRoots, createdRoot{root: root, seq: p.schemaSeq})
}

// rootDropped ends the cursors open on a tree the transaction drops,
// before its pages are freed; the drop's rollback revives them.
func (p *pager) rootDropped(root uint32) {
	p.schemaSeq++
	p.tripCursors(root, ErrNamespaceNotFound, p.schemaSeq)
}

// schemaRolledBack is the rollback of a savepoint opened at schema count
// seq: the trees dropped since are back, and their cursors go on from
// their saved keys; the trees created since are gone, and the cursors on
// them are ended for good. The count goes on from where it is: a cursor
// opened since keeps its place in it (openedSeq).
func (p *pager) schemaRolledBack(seq uint64) {
	if p.schemaSeq == seq {
		return
	}
	for c := p.cursors; c != nil; c = c.nextCursor {
		if c.state == cursorFault && c.faultSeq > seq {
			c.revive()
		}
	}
	kept := p.createdRoots[:0]
	for _, cr := range p.createdRoots {
		if cr.seq <= seq {
			kept = append(kept, cr)
			continue
		}
		// A cursor of a dropped tree that had this root page is back, and
		// was opened before.
		for c := p.cursors; c != nil; c = c.nextCursor {
			if c.bt.rootPage == cr.root && c.openedSeq >= cr.seq && c.state != cursorFault {
				c.trip(ErrNamespaceNotFound, 0)
			}
		}
	}
	p.createdRoots = kept
}

// resetCursors ends the cursors on the list and forgets the schema events as
// the write transaction ends, before the writer's cache drops pages. The
// layer above closes an iterator's cursors before its transaction ends; one
// that is still open lets go of its page here, reports ErrTxClosed from then
// on, and its Close touches no list. Left alone, it would keep the page
// pinned while later transactions change it, or unpin it in their hands.
// DRIFT: a cursor ends with its write transaction; SQLite's can outlive it. See docs/btree/NOTES.md#old-drift-readonly-two-state-cursor
func (p *pager) resetCursors() {
	for c := p.cursors; c != nil; {
		if c.state != cursorFault {
			c.fault(ErrTxClosed)
		}
		next := c.nextCursor
		c.nextCursor = nil
		c.linked = false
		c = next
	}
	p.cursors = nil
	p.createdRoots = p.createdRoots[:0]
	p.schemaSeq = 0
}
