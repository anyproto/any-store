package btree

// DB is the public API for the embedded key-value database.
// It manages namespaces, transactions, and the underlying pager/WAL.

import (
	"context"
	// BEGIN ENCRYPTION
	"crypto/rand"
	// END ENCRYPTION
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
)

// openDBs tracks database files currently open in this process. It is the sole
// guard against same-process double-open corruption (two writers each believing
// they hold the exclusive WAL write lock): in-process SHM locks are
// instance-local, and a same-process second SHARED flock on the DB file also
// succeeds, so neither backstops this. SQLite coordinates same-process opens
// through a process-global unixInodeInfo keyed by (dev,ino) (os_unix.c:1282-1349);
// any-store forbids them instead, but must key on the same FILE IDENTITY rather
// than a lexical path so that the same inode reached via a symlink, hardlink,
// bind-mount, or distinct mount path is recognised as already-open. See
// registryKey for how the key is derived.
//
// pager.open registers the handle as soon as the DB fd is open and before it
// takes any lock, opens the WAL or attaches the shm — the point of SQLite's
// findInodeInfo in fillInUnixFile (os_unix.c:6138); the comment there has why
// the order matters. pager.close removes the entry after the fd is closed.
var openDBs sync.Map

// openRegistryKey returns the key under which a database file is tracked in
// openDBs. It prefers FILE IDENTITY (device, inode) over the lexical path so
// that the same physical file opened under two different spellings (symlink,
// hardlink, bind-mount, …) collides in the registry, matching SQLite's
// (dev,ino) unixInodeInfo keying.
//
// It falls back to the lexical canonical path (filepath.Abs) when no inode is
// available — a brand-new file that os.Stat cannot yet see, a platform with no
// portable (dev,ino) (Windows/wasm), or a VFS-injected FileInfo. Those cases
// keep the previous lexical behaviour and never break in-memory/VFS opens.
func openRegistryKey(path string) (string, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return "", fmt.Errorf("btree: cannot resolve path: %w", err)
	}
	if fi, statErr := os.Stat(path); statErr == nil {
		if key, ok := fileIdentityKey(fi); ok {
			return key, nil
		}
	}
	return abs, nil
}

// registryKey derives the openDBs key from an open file's FileInfo: its
// identity (dev,ino), as SQLite's findInodeInfo does from its first fstat,
// else the given absolute path — where no identity exists (Windows/wasm, a
// VFS handle), and for an empty file when emptyByPath is set (pager.open:
// a volume that reports a wrong inode for it).
func registryKey(fi os.FileInfo, fallback string, emptyByPath bool) string {
	if fi != nil && (fi.Size() > 0 || !emptyByPath) {
		if key, ok := fileIdentityKey(fi); ok {
			return key
		}
	}
	return fallback
}

// emptyFileInodeUnstable reports whether the volume holding f reports a
// wrong inode for a zero-size file (macOS msdos and exfat volumes, SQLite
// ticket #3260). A variable so tests can model such a volume.
var emptyFileInodeUnstable = platformEmptyFileInodeUnstable

// unstableOpenMu serializes, within this process, every open on such a
// volume from its key stat until its entry is keyed by inode: what SQLite's
// unixBigLock does around findInodeInfo, held there across the 'S' write
// and fsync too.
var unstableOpenMu sync.Mutex

// Options configures the database.
type Options struct {
	CacheSize int // Maximum number of cached pages (default: 2000)

	// AutoCheckpointAfter is the number of WAL frames after which an
	// automatic passive checkpoint is triggered. 0 means use default (10000).
	// Ignored when DisableAutoCheckpoint is true.
	AutoCheckpointAfter int

	// MaxReaders is the maximum number of concurrent read transactions per DB.
	// Each reader holds a private pcache with up to CacheSize pages that
	// persist across transactions (matching SQLite's per-connection cache).
	// Total reader cache memory per DB is bounded by
	// MaxReaders * CacheSize * PageSize.
	// Default: 4.
	MaxReaders int

	// MmapSize enables mmap-backed reads of the database file up to the
	// given byte limit. Zero disables mmap (reads use pread via ReadAt).
	// Values > 0 allocate a shared mapping of min(DBsize, MmapSize)
	// bytes; reads falling within the mapping memcpy from it instead of
	// issuing pread. Writes still go through WriteAt and are coherent
	// via the OS unified page cache. Matches SQLite's PRAGMA mmap_size
	// (sqlitec/src/os_unix.c:4240 SQLITE_FCNTL_MMAP_SIZE).
	//
	// Linux/darwin + amd64/arm64 only; no-op on other platforms.
	//
	// SAFETY: enabling trades a small perf win for SIGBUS-crash tail
	// risk on file-shrink / device-removal events (USB unplug, iCloud
	// eviction, NFS timeout). Go cannot recover from SIGBUS; the whole
	// process dies. Only enable on stable local storage. Do NOT enable
	// on mobile / networked filesystems / cloud sync paths. See
	// anystore.Config.MmapSize for the full rationale.
	MmapSize int64

	PageSize uint32 // Page size in bytes (default: 4096)

	// SchemaFormat is the on-disk format of a database file this Open
	// creates: 0 for the current one, or 5 for the format of releases before
	// v2.5.0. An existing file keeps its own format whatever is asked. Used by
	// a backup, whose destination must have its source's format.
	SchemaFormat uint32

	// DisableAutoCheckpoint disables the commit-time WAL checkpoint.
	DisableAutoCheckpoint bool

	// DisableCheckpointOnClose skips this handle's final WAL checkpoint,
	// like SQLite's SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE.
	DisableCheckpointOnClose bool

	// InProcess uses heap-backed shared memory for the WAL index instead of
	// mmap'd files with POSIX fcntl locks. Faster, but restricts access to a
	// single OS process. Equivalent to SQLite's PRAGMA locking_mode=EXCLUSIVE
	// (WAL_HEAPMEMORY_MODE): SHM locks become no-ops, memory barriers are
	// skipped, and no .db-wal-shm file is created.
	//
	// Forced to true automatically on platforms without mmap SHM support
	// (e.g. Windows) and when InMemory is true.
	InProcess bool

	// NoCommitSync skips fdatasync on WAL commit. WAL frames are still written
	// to the WAL file on disk, but durability is deferred until checkpoint.
	// Equivalent to SQLite's PRAGMA synchronous=NORMAL in WAL mode:
	//   - false (default) = synchronous=FULL  — fsync every WAL commit
	//   - true            = synchronous=NORMAL — fsync only on checkpoint
	NoCommitSync bool

	// InMemory keeps the entire database in memory with no files on disk.
	// WAL frames are stored in a heap-backed slice (memFrames) instead of
	// being written to a WAL file. Checkpoint moves frames into the in-memory
	// page cache (which is made non-purgeable so pages are never evicted).
	// The database does not survive process crashes.
	//
	// When InMemory is true, InProcess and NoCommitSync are forced to true
	// automatically (heap SHM, no fsync — both meaningless for in-memory).
	// The path argument to Open is ignored and can be any string.
	InMemory bool

	// UsePageSlab opts this DB into the global pre-allocated page buffer slab.
	// The slab must be initialized beforehand via ConfigPageCache (btree) or
	// InitPageBuffer (anystore). When false (default), page buffers use
	// sync.Pool, matching SQLite's default malloc-based allocation.
	UsePageSlab bool

	// BEGIN ENCRYPTION
	// Checksum, when true, installs a no-encryption page-checksum codec
	// (XXH3-128 trailer, 16 bytes per page). Mutually exclusive with
	// Key, Passphrase and Codec — combining them returns an error from
	// Open. Conceptually mirrors SQLite's cksumvfs extension. See
	// docs/btree/specs/integrity.md.
	Checksum bool

	// Key, when non-nil, enables page-level encryption with a raw cipher
	// key, used as it is, with no key derivation: it must be KeyLen bytes,
	// and any other length, empty included, fails Open. KDFIterations does
	// not apply to it. Setting both Key and Passphrase fails Open.
	Key []byte

	// Passphrase, when non-nil, enables page-level encryption with a key
	// that PBKDF2-HMAC-SHA256 derives from it, whatever its length, with
	// the salt in the file's header and KDFIterations rounds. An empty
	// slice (len 0) fails Open; use nil for "no encryption".
	Passphrase []byte

	// KDFIterations controls the PBKDF2 cost of a Passphrase; Key ignores
	// it. Zero means DefaultKDFIterations (256,000). Use lower values only
	// in tests.
	KDFIterations int

	// CipherType selects the built-in cipher when Key or Passphrase is
	// set. Zero value (CipherAES256GCM) is the default. See CipherType
	// constants for the available options.
	CipherType CipherType

	// Codec, when non-nil, replaces the built-in cipher with a caller-
	// provided implementation (e.g. HSM-backed). When Codec is set with
	// one of Key and Passphrase, Codec wins and that field and CipherType
	// are ignored; Key and Passphrase both set fail Open, with a Codec as
	// without one. Callers own the codec's lifetime and must supply an
	// implementation safe for concurrent use.
	Codec Codec

	// OnIntegrityError, if non-nil, is called on every per-page integrity
	// failure of this database (cksum or AEAD; same hook for both modes)
	// and of no other: the pager keeps it and passes it to the codec with
	// each decrypt, so two databases sharing one Codec each get their own
	// failures. Runs on the I/O goroutine; must not block.
	OnIntegrityError func(pgno uint32, inner error)
	// END ENCRYPTION
}

// BEGIN ENCRYPTION

// CipherType selects a built-in AEAD for page encryption.
type CipherType string

const (
	// CipherAES256GCM is AES-256 in Galois/Counter Mode. Hardware-accelerated
	// on modern amd64/arm64 via AES-NI (~5 GB/s). Per-page overhead: 32 bytes
	// (12-byte nonce + 16-byte tag, rounded to 32 for block alignment).
	// Default choice for disk-backed databases.
	CipherAES256GCM CipherType = ""

	// CipherChaCha20Poly1305 is ChaCha20 with Poly1305 authentication.
	// Constant-time in pure software without requiring hardware support.
	// Per-page overhead: 32 bytes. Competitive with AES-GCM on non-AES-NI
	// hardware; slightly slower on AES-NI hardware.
	CipherChaCha20Poly1305 CipherType = "chacha20-poly1305"

	// CipherXChaCha20Poly1305 is the extended-nonce variant of ChaCha20-
	// Poly1305. Uses a 24-byte nonce which makes random-nonce collision
	// vanishingly improbable even at astronomical write rates. Per-page
	// overhead: 48 bytes. Recommended only for workloads exceeding ~2^32
	// page writes per key.
	CipherXChaCha20Poly1305 CipherType = "xchacha20-poly1305"
)

// newCodecFromType constructs a codec of the selected type from a 32-byte key.
// CipherAES256GCM is the zero value (""), so no-CipherType-set == AES-GCM.
func newCodecFromType(ct CipherType, key []byte) (Codec, error) {
	switch ct {
	case CipherAES256GCM:
		return NewAESCodec(key)
	case CipherChaCha20Poly1305:
		return NewChaCha20Poly1305Codec(key)
	case CipherXChaCha20Poly1305:
		return NewXChaCha20Poly1305Codec(key)
	default:
		return nil, fmt.Errorf("btree: unknown CipherType %q", ct)
	}
}

// END ENCRYPTION

// DefaultOptions returns default database options.
func DefaultOptions() Options {
	return Options{
		PageSize:            DefaultPageSize,
		CacheSize:           defaultCacheSize,
		AutoCheckpointAfter: AutoCheckpointThreshold,
	}
}

// BEGIN ENCRYPTION

// buildCodec constructs the Codec from Options. Returns (nil, nil) when no
// encryption is configured. Input modes:
//   - Options.Key and Options.Passphrase both set: rejected, whether
//     Options.Codec is set or not.
//   - Options.Codec set: used as-is.
//   - Options.Key set: the raw key, used as it is; any length but KeyLen is
//     rejected.
//   - Options.Passphrase set: the key is derived via PBKDF2 using the
//     supplied salt and KDFIterations, whatever the passphrase's length; an
//     empty one is rejected.
//
// The field that carries a secret says which of the two it is, never its
// length. SQLCipher never takes a password as a raw key by its length
// either (sqlcipher_cipher_ctx_key_derive, v4.14.0): it takes a raw key
// only as an explicit blob literal, x'...' (the x in either case), of
// exactly 64, 96 or 160 hex digits for its 32-byte key and 16-byte salt,
// which hold the key; the key, then the salt; or the key, the HMAC key,
// then the salt (sqlcipher.c:1767-1798). With 64 or 96 digits it still
// derives the HMAC key from the key, by PBKDF2 at its fast count, when HMAC
// is on, its default (sqlcipher.c:1809-1835). Any other key material, a
// blob literal of another length included, goes through PBKDF2
// (sqlcipher.c:1799-1807). Options.Key does not use the salt, and the file
// carries one all the same: Open draws it for a new file whatever the key
// (settleCodec), as SQLCipher loads its salt from the header or draws one
// before it looks at the key's form (sqlcipher.c:1756-1761, 1392-1411), and
// a non-zero salt is the marker of an encrypted file.
//
// buildCodec constructs the Codec for the resolved mode. `useCksum` is the
// caller's effective checksum decision (file-state-authoritative on reopen,
// opts.Checksum on new DBs). buildCodec rejects combining checksum mode with
// explicit AEAD configuration, but is otherwise mechanical.
func buildCodec(opts Options, salt []byte, useCksum bool) (Codec, error) {
	if opts.Key != nil && opts.Passphrase != nil {
		return nil, fmt.Errorf("btree: Options.Key and Options.Passphrase are both set")
	}
	if opts.Codec != nil {
		if useCksum {
			return nil, fmt.Errorf("btree: Options.Checksum cannot be combined with Options.Codec")
		}
		return opts.Codec, nil
	}
	if opts.Key == nil && opts.Passphrase == nil {
		if useCksum {
			return newCksumCodec(), nil
		}
		return nil, nil
	}
	if useCksum {
		return nil, fmt.Errorf("btree: Options.Checksum cannot be combined with Options.Key or Options.Passphrase")
	}
	var key []byte
	switch {
	case opts.Key != nil:
		if len(opts.Key) != KeyLen {
			return nil, fmt.Errorf("btree: Options.Key is %d bytes, not %d", len(opts.Key), KeyLen)
		}
		key = opts.Key
	default:
		if len(opts.Passphrase) == 0 {
			return nil, fmt.Errorf("btree: Options.Passphrase is empty (use nil for no encryption)")
		}
		if h := testDeriveKeyHook; h != nil {
			h()
		}
		key = DeriveKey(opts.Passphrase, salt, opts.KDFIterations)
	}
	return newCodecFromType(opts.CipherType, key)
}

// testDeriveKeyHook, when non-nil, runs inside buildCodec each time it
// derives a key from a passphrase. Test-only.
var testDeriveKeyHook func()

// readInitialHeader opens the file at path and reads the database header.
// Returns ErrNotExist if the file doesn't exist (distinguished by callers).
// Returns ErrCorrupt if the file exists but is shorter than dbHeaderSize.
func readInitialHeader(path string) (dbHeader, error) {
	var h dbHeader
	f, err := osOpenFile(path, os.O_RDONLY, 0)
	if err != nil {
		return h, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return h, err
	}
	if info.Size() == 0 {
		return h, errEmptyFile
	}
	buf := make([]byte, dbHeaderSize)
	if _, err := f.ReadAt(buf, 0); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			// a file shorter than the header was cut or never was a database
			return h, fmt.Errorf("%w: file of %d bytes is shorter than the header", ErrHeaderCorrupt, info.Size())
		}
		return h, err
	}
	if err := h.deserialize(buf); err != nil {
		return h, err
	}
	return h, nil
}

// errEmptyFile signals that the target path exists but is a freshly-created
// (zero-byte) file. Not exported — used only as a control-flow signal inside
// Open.
var errEmptyFile = errors.New("btree: empty file")

// END ENCRYPTION

// DB represents an open database.
type DB struct {
	mu              sync.RWMutex
	writeSem        chan struct{} // the write lock of this process: see lockWriter
	pager           *pager
	path            string
	opts            Options
	closing         atomic.Bool // set to reject new transactions
	closed          atomic.Bool // set when Close() is actually called
	writerLocksDone atomic.Bool // CAS guard: writer lock cleanup (endRead+RUnlock+Unlock) runs exactly once
	closeOnce       sync.Once   // guards closing closeCh

	// writerRegistered says that the holder of the write lock is a write
	// transaction whose teardown (releaseWriterLocks) is valid: it holds its
	// reader slot, db.mu and the pager's write state. The lock is also held,
	// without any of that, by a BeginWrite still on its way and by a
	// Backup.Step. writerRegMu orders the registration against Close: a
	// BeginWrite that finds the database closing there backs out, and a Close
	// that finds no registered transaction waits for the holder instead of
	// tearing down a transaction that is not one. (SQLite serializes close
	// with everything else through the connection mutex, main.c:1263.)
	writerRegMu      sync.Mutex
	writerRegistered bool

	// Namespace root pages are stored in a master table on page 1.
	// Format: each cell in the master B-tree maps namespace name -> root page number (4 bytes).
	masterBT *btree

	// The schema cookie of this handle's last commit, or of the file as it
	// was opened: LocalSchemaCookie, a backup's capture of the destination's
	// schema. No transaction takes its counters from it. Written by Commit
	// (under the write lock + mu.RLock).
	localSchemaCookie atomic.Uint32

	// dataVersion is a monotonically increasing counter incremented on every
	// write commit. Used by persistent reader caches to detect staleness:
	// when a cache's dataVersion differs from the current DB value, the cache
	// is cleared. Unlike walMaxFrame, this counter never wraps around after
	// checkpoint restart. Matches SQLite's pPager->iDataVersion (pager.c:1776).
	dataVersion atomic.Uint64

	// snapCounters holds the page-1 counters of the last snapshot whose
	// counters were read or written here (see snapCountersMemo).
	snapCounters snapCountersMemo
	// commitHook is the committing transaction's OnCommitted callback while
	// its commit is inside the pager, and published the header that commit
	// made visible, if it is a synthesized one. Writer-owned.
	commitHook   func(fileChangeCounter, schemaCookie uint32)
	published    WalIndexHdr
	hasPublished bool

	readTxPool  sync.Pool
	writeTxPool sync.Pool

	// readerCaches is a GC-stable pool of per-reader pcache instances.
	// Unlike sync.Pool, this channel survives GC cycles, so reader caches
	// (including their pFree buffers) persist across transactions. This
	// matches SQLite's model where PCache persists for the pager's lifetime.
	// Capacity is MaxReaders (same as readerSem).
	readerCaches    chan *pcache
	readerCacheSize int // max(CacheSize/10, 50)

	// readerSem limits the number of concurrent read transactions.
	// Buffered channel with capacity MaxReaders; BeginRead sends, Rollback receives.
	readerSem chan struct{}
	// closeCh is closed when the DB is shutting down, unblocking the
	// goroutines waiting for a reader slot (beginRead) or for the write
	// lock (lockWriter).
	closeCh chan struct{}

	// lastAutoCheckpointErr stores the most recent non-nil error from
	// tx.pager.tryCheckpoint() during auto-checkpoint. Allows monitoring
	// code to detect silent failures (disk full, permissions, etc.) that
	// the auto-checkpoint path otherwise swallows. Reads/writes are
	// atomic via atomic.Value. Nil means "no error seen since open".
	lastAutoCheckpointErr atomic.Value

	// lastWriterUnwindErr records a failure of the writer panic-unwind
	// cleanup itself (see LastWriterUnwindError). Same wrapping as
	// lastAutoCheckpointErr.
	lastWriterUnwindErr atomic.Value
}

// autoCheckpointResult wraps the result of an auto-checkpoint attempt
// so atomic.Value can hold a nil error without tripping its typed-nil
// panic.
type autoCheckpointResult struct{ err error }

// LastAutoCheckpointError returns the error from the most recent
// auto-checkpoint attempt, or nil if the last attempt succeeded (or
// auto-checkpoint has never run since this DB was opened). Use this
// for monitoring / health checks — the auto-checkpoint itself is
// best-effort and its errors are otherwise not surfaced to callers.
func (db *DB) LastAutoCheckpointError() error {
	v := db.lastAutoCheckpointErr.Load()
	if v == nil {
		return nil
	}
	r, _ := v.(autoCheckpointResult)
	return r.err
}

// LastWriterUnwindError returns the error recorded when a writer's
// panic-unwind cleanup (pager.unwindWriter, run while a Commit/Rollback panic
// propagates) itself failed, or nil. A non-nil value means the WAL writer
// state may not have been fully released — treat the database handle as
// unhealthy and restart. It is a monitoring surface, like
// LastAutoCheckpointError: the original panic already propagated to the
// caller and must not be masked by the secondary failure.
func (db *DB) LastWriterUnwindError() error {
	v := db.lastWriterUnwindErr.Load()
	if v == nil {
		return nil
	}
	r, _ := v.(autoCheckpointResult)
	return r.err
}

// releaseWriterLocks is THE writer-lock teardown, shared by Commit, Rollback
// and Close: exactly once per write transaction (the writerLocksDone CAS —
// Close may race a finishing writer), it runs pre (the panic-unwind discard,
// may be nil), releases the writer's WAL read slot, runs post (the
// auto-checkpoint, may be nil), and releases db.mu.RLock + the write lock.
//
// The mutex releases are DEFERRED: once the CAS is consumed, Close's rescue
// path can never fire again, so a panic in pre/endRead/post re-leaking the
// locks would be permanent — the exact bug class this function exists to end.
// A panic there now propagates with the mutexes released. Reports whether
// this call won the CAS.
//
// gate is the writer gate the calling Commit or Rollback entered, nil for
// Close's call, which is not a call of the transaction. It is left here,
// whichever way this goes, and before the write lock passes on: the gate
// counts calls, not transactions, and a count of this transaction still in
// it when the next writer begins would let that writer's calls in as
// nested ones after Close has closed the gate, its Commit included. In
// SQLite the COMMIT's step releases the write lock under the connection
// mutex (sqlite3VdbeHalt, vdbe.c:4042, down to
// sqlite3WalEndWriteTransaction, pager.c:2142; the mutex from
// vdbeapi.c:923), and the next BEGIN is another step, which takes it first.
// A Close waiting at the gate goes on before the write lock is released,
// and waits for it in its turn.
func (db *DB) releaseWriterLocks(pager *pager, slot int, gate *writerGate, pre, post func()) bool {
	if !db.writerLocksDone.CompareAndSwap(false, true) {
		if gate != nil {
			gate.leave()
		}
		return false
	}
	defer func() {
		db.unlockWriter()
		if gate != nil && testWriterLocksReleasedHook != nil {
			testWriterLocksReleasedHook()
		}
	}()
	if gate != nil {
		defer gate.leave()
	}
	defer db.mu.RUnlock()
	defer db.unregisterWriter()
	if pre != nil {
		pre()
	}
	// Whatever way the transaction ended, the backups do not go on with
	// pages it sent them and did not commit, or without pages it committed
	// and did not send (pager.backupOwed). Before the write lock goes: no
	// Step runs until then.
	pager.dischargeBackups()
	pager.endRead(slot)
	if post != nil {
		post()
	}
	return true
}

// unregisterWriter ends the registration of the write transaction whose
// locks releaseWriterLocks is releasing.
func (db *DB) unregisterWriter() {
	db.writerRegMu.Lock()
	db.writerRegistered = false
	db.writerRegMu.Unlock()
}

// Test hooks of the Close / BeginWrite handshake: testWriterRegisterHook runs
// in BeginWrite once it holds everything a write transaction holds, before
// it registers; testCloseWriterCheckedHook in Close once it found the write
// lock held and looked for a registered transaction.
var (
	testWriterRegisterHook     func()
	testCloseWriterCheckedHook func(registered bool)
)

// lockWriter takes the write lock: one writer at a time in this process (the
// writer lock across processes is the WAL's, taken in pager.beginWrite). A
// capacity-1 channel, not a sync.Mutex, so that the wait can end with ctx or
// with Close. Blocked senders queue FIFO and a release hands the slot to the
// first of them, so a newcomer never overtakes a waiter; the k-th receive is
// synchronized before the (k+1)-th send completes, which is the
// happens-before the writer-owned state (writerLocksDone, writerCache, the
// header, the codec) relies on. ctx is checked before the wait, as SQLite
// checks isInterrupted before a statement starts (vdbe.c:902): a ctx that
// has ended takes no lock. SQLite's default build never blocks on a lock:
// its busy handler sleeps and retries, and sqlite3_interrupt does not end
// that sleep; the waits taken here while the lock is held (the busy handler
// behind another process's writer, a BUSY_SNAPSHOT retry, the WAL_RETRY
// loop) keep that shape and are bounded by the busy timeout and the retry
// limit, not by ctx.
func (db *DB) lockWriter(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case db.writeSem <- struct{}{}:
		return nil
	default:
	}
	select {
	case db.writeSem <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-db.closeCh:
		return ErrClosed
	}
}

// tryLockWriter takes the write lock when it is free.
func (db *DB) tryLockWriter() bool {
	select {
	case db.writeSem <- struct{}{}:
		return true
	default:
		return false
	}
}

// unlockWriter releases the write lock. A release of a lock nobody holds is
// the bug sync.Mutex reports as "unlock of unlocked mutex"; a receive on the
// empty channel would block forever instead, so it panics here.
func (db *DB) unlockWriter() {
	select {
	case <-db.writeSem:
	default:
		panic("btree: unlock of unlocked write lock")
	}
}

// writerUnwind returns the panic-unwind discard step for releaseWriterLocks:
// pager.unwindWriter behind a shield. The shield does NOT swallow silently —
// a secondary failure here means the WAL write lock may still be held
// (blocking every future writer in every process), so it is recorded for
// monitoring (LastWriterUnwindError) while the ORIGINAL panic, which the
// caller is unwinding with, stays the one that propagates.
func (db *DB) writerUnwind(pager *pager) func() {
	return func() {
		defer func() {
			if r := recover(); r != nil {
				db.lastWriterUnwindErr.Store(autoCheckpointResult{
					err: fmt.Errorf("btree: writer panic-unwind cleanup failed (WAL writer state may be leaked): %v", r),
				})
			}
		}()
		pager.unwindWriter()
	}
}

// Open opens or creates a database at the given path.
func Open(path string, opts Options) (*DB, error) {
	if opts.PageSize == 0 {
		opts.PageSize = DefaultPageSize
	}
	if opts.PageSize < MinPageSize || opts.PageSize > MaxPageSize {
		return nil, errors.New("btree: invalid page size")
	}
	// Page size must be a power of 2
	if opts.PageSize&(opts.PageSize-1) != 0 {
		return nil, errors.New("btree: page size must be a power of 2")
	}
	if opts.CacheSize <= 0 {
		opts.CacheSize = defaultCacheSize
	}
	// DisableAutoCheckpoint wins over a threshold set alongside it: no commit
	// checkpoints, as with SQLite's wal_autocheckpoint=0. The commit-time
	// check (WriteTx.Commit) reads only the threshold.
	if opts.DisableAutoCheckpoint {
		opts.AutoCheckpointAfter = 0
	} else if opts.AutoCheckpointAfter == 0 {
		opts.AutoCheckpointAfter = AutoCheckpointThreshold
	}

	if opts.InMemory {
		opts.InProcess = true
		opts.NoCommitSync = true
	}
	if !hasMmapShm {
		// Platform lacks mmap SHM (e.g. Windows); force heap SHM.
		opts.InProcess = true
	}

	if opts.UsePageSlab && !globalPageSlab.initialized.Load() {
		return nil, ErrPageSlabNotInitialized
	}

	if err := initPageBufferPool(opts.PageSize); err != nil {
		return nil, err
	}

	// The database's full name, resolved once (sqlite3OsFullPathname,
	// pager.c:4792): the first look at the header below and the pager open
	// the database by it.
	// canonicalPath is the lexical absolute path, used for db.path.
	var canonicalPath string
	if !opts.InMemory {
		var err error
		if path, err = FullPathname(path); err != nil {
			return nil, err
		}
		canonicalPath, err = filepath.Abs(path)
		if err != nil {
			return nil, fmt.Errorf("btree: cannot resolve path: %w", err)
		}
	}

	if opts.SchemaFormat != 0 && (opts.SchemaFormat < minSchemaFormat || opts.SchemaFormat > maxSchemaFormat) {
		return nil, fmt.Errorf("btree: cannot create a database of schema format %d", opts.SchemaFormat)
	}
	p := newPager(path, opts.PageSize, opts.CacheSize, !opts.InMemory)
	p.createFormat = opts.SchemaFormat
	// The slab is used only when it serves this database's page size: a
	// mismatched or empty slab leaves the database as if it had not opted
	// in, with its caches' bulk allocation and without the slab's lock on
	// every buffer return. The page size cannot change after this point: the
	// file's header page size must match the buffer pool's (pager open).
	useSlab := opts.UsePageSlab && globalPageSlab.serves(int(opts.PageSize))
	p.useSlab = useSlab
	p.writerCache.useSlab = useSlab
	p.inProcess = opts.InProcess
	p.noCommitSync = opts.NoCommitSync
	p.disableCheckpointOnClose = opts.DisableCheckpointOnClose
	p.inMemory = opts.InMemory
	p.mmapSize = opts.MmapSize

	// BEGIN ENCRYPTION
	// The codec goes with the file's header: a passphrase key is derived
	// from the header's salt, and the checksum mode is read from it. For an
	// existing file the header is read to discover them; for a new file a
	// fresh salt is drawn, also for a raw Options.Key, which does not use
	// it: the salt is the file's encryption marker. InMemory databases skip
	// encryption entirely (encryption.md §7).
	//
	// The encryption marker on disk is a non-zero Salt field (bytes 72-87
	// of page 1). ReservedSpace alone is NOT the marker, because the same
	// byte is used by SQLite-compat tests that exercise reserve-related
	// code paths on plaintext databases.
	//
	// The codec is settled twice. Here, before p.open() and with no lock,
	// from a first look at the file: a key option that cannot make a codec
	// for a new file is refused before anything is created, and a key
	// derivation is usually done before any lock is held. Then by p.open(),
	// with the DB-file lock held, on the header it read under that lock;
	// a file with content whose header is unreadable, or that the options
	// do not fit, is refused there, before the WAL is opened.
	// The second call does nothing while the file carries the salt the
	// codec was built for: in every open of a database that already
	// existed, and in an open that created the database, whose page 1
	// carries the salt drawn for it. So an open derives a passphrase key
	// once, as SQLCipher derives a codec context's key once, at its first
	// use (sqlcipher_codec_key_derive, sqlcipher.c:1849-1880, v4.14.0).
	// Between the two calls another process may create the database, or
	// win its creation from this open; the second call then builds the
	// codec again, from the salt that is in the file.
	wantEncryption := opts.Key != nil || opts.Passphrase != nil || opts.Codec != nil
	var zeroSalt [SaltLen]byte
	// Resolve effective codec mode. Encryption is opt-in (errors if it
	// doesn't match the file). Checksum is auto-detected from the file's
	// ReservedSpace marker on existing DBs and honored from Options.Checksum
	// on new DBs — file state is authoritative on reopen, so users can't
	// accidentally upgrade or downgrade a live database via config drift.
	if !opts.InMemory {
		// What the installed codec was built for.
		var settled struct {
			done   bool
			exists bool
			salt   [SaltLen]byte
			cksum  bool
		}
		p.settleCodec = func(hdr *dbHeader) error {
			fileExists := hdr != nil
			useCksum := opts.Checksum
			if fileExists {
				fileEncrypted := hdr.Salt != zeroSalt
				// Checksum-mode marker: zero salt + ReservedSpace == cksumOverhead (16).
				// Any other non-zero ReservedSpace is left to higher-level
				// integrity validation (e.g. tests synthesizing off-page cells).
				fileCksum := !fileEncrypted && hdr.ReservedSpace == cksumOverhead
				switch {
				case fileEncrypted && !wantEncryption:
					return ErrKeyRequired
				case !fileEncrypted && wantEncryption:
					return ErrNotEncrypted
				}
				useCksum = fileCksum
			}
			// The codec stays while it was built for the salt the file
			// carries: the salt in the header of a database, or, for a file
			// with no database yet, a salt drawn for a new file. A database
			// this open created carries the salt drawn for it.
			if settled.done && settled.cksum == useCksum &&
				(fileExists && settled.salt == hdr.Salt || !fileExists && !settled.exists) {
				return nil
			}
			var salt [SaltLen]byte
			var codec Codec
			if wantEncryption || useCksum {
				if fileExists {
					salt = hdr.Salt
				} else if wantEncryption {
					if _, err := rand.Read(salt[:]); err != nil {
						return fmt.Errorf("btree: generate salt: %w", err)
					}
				}
				var cerr error
				codec, cerr = buildCodec(opts, salt[:], useCksum)
				if cerr != nil {
					return cerr
				}
			}
			p.setCodec(codec, salt, opts.OnIntegrityError)
			// A codec made from Options.Key, Options.Passphrase or
			// Options.Codec: the open proves the key on page 1
			// (readPage1AtOpen).
			p.keyed = wantEncryption && codec != nil
			settled.done, settled.exists, settled.salt, settled.cksum = true, fileExists, salt, useCksum
			return nil
		}
		// A file with content is not judged by this look. Whatever it
		// finds (a header the options refuse, one that does not parse, a
		// file that ends before its header) can be gone by the time
		// p.open() holds the DB-file lock: another process may roll a dead
		// creator's page 1 back and create the database in between. So
		// this look only builds a codec when it can, and p.open() settles
		// it on the header it reads under the lock and returns that read's
		// errors, as sqlite3PagerSharedLock reads the header only once it
		// holds SHARED (pager.c:5272-5282). The options of a new file are
		// checked here, before anything is created.
		existingHeader, herr := readInitialHeader(path)
		switch {
		case herr == nil:
			_ = p.settleCodec(&existingHeader)
		case errors.Is(herr, os.ErrNotExist) || errors.Is(herr, errEmptyFile):
			if err := p.settleCodec(nil); err != nil {
				return nil, err
			}
		}
	} else if opts.InMemory && (wantEncryption || opts.Checksum) {
		// InMemory: build codec from zero salt; no on-disk marker.
		var salt [SaltLen]byte
		codec, cerr := buildCodec(opts, salt[:], opts.Checksum)
		if cerr != nil {
			return nil, cerr
		}
		p.installCodec(codec, opts.OnIntegrityError)
	}
	// END ENCRYPTION

	// p.open registers the handle in openDBs; a same-process second open
	// returns ErrDatabaseOpen from here with nothing locked or attached.
	if err := p.open(); err != nil {
		return nil, err
	}

	readerCacheSize := opts.CacheSize

	maxReaders := opts.MaxReaders
	if maxReaders <= 0 {
		maxReaders = defaultMaxReaders
	}

	db := &DB{
		pager: p,
		path:  path,
		opts:  opts,
		masterBT: &btree{
			pager:    p,
			rootPage: 1,
		},
		readerCacheSize: readerCacheSize,
		readerCaches:    make(chan *pcache, maxReaders),
		readerSem:       make(chan struct{}, maxReaders),
		writeSem:        make(chan struct{}, 1),
		closeCh:         make(chan struct{}),
	}
	// No write transaction: its teardown has nothing to run on (Close).
	db.writerLocksDone.Store(true)
	p.testOwner = db

	// A reader that pins a commit while it is still on its way out of
	// pager.commit finds its counters remembered: the pager has them in its
	// header before the frames are written. The dataVersion is the one such
	// a reader loads.
	p.wal.onPublish = func(hdr WalIndexHdr) {
		db.snapCounters.put(db.dataVersion.Load(), &hdr, p.header.FileChangeCount, p.header.SchemaCookie)
		if hdr.synthesized() {
			db.published, db.hasPublished = hdr, true
		}
		if f := db.commitHook; f != nil {
			f(p.header.FileChangeCount, p.header.SchemaCookie)
		}
	}

	// Initialize local counters from the on-disk state (reading through WAL).
	maxFrame, slot, err := p.beginRead()
	if err != nil {
		p.close()
		return nil, err
	}
	_, sc, err := p.readHeaderCounters(maxFrame)
	p.endRead(slot)
	if err != nil {
		p.close()
		return nil, err
	}
	db.localSchemaCookie.Store(sc)

	if canonicalPath != "" {
		db.path = canonicalPath
	}
	return db, nil
}

// Close closes the database.
//
// Close waits for every read transaction of this handle to end
// (db.mu.Lock against the RLock each ReadTx holds), with no timeout and no
// error: a ReadTx that is never rolled back blocks Close forever, and Close
// called on the goroutine that holds one deadlocks. In serialized mode, the
// default build, SQLite's sqlite3_close and sqlite3_close_v2 wait for the
// connection mutex, so for a step running on another thread (main.c:1263,
// vdbeapi.c:923). Neither waits for a statement to be finalized: with a
// statement unfinalized, or a backup that reads from the connection
// unfinished (backup.c:204), sqlite3_close returns SQLITE_BUSY
// (main.c:1283) and sqlite3_close_v2 leaves a zombie that is closed with
// the last of them (main.c:1307, 1371). On the way a close takes other
// mutexes too, and can wait for them: the shared b-tree mutexes of a shared
// cache (disconnectAllVtab, main.c:1213), the Unix VFS's global mutex as it
// closes a file (unixClose, os_unix.c:2350). In multi-thread mode an
// ordinary build gives the connection no mutex (main.c:3388-3393), and a
// close during another thread's step is the application's error.
// DRIFT: Close waits, with no timeout, for every read transaction to end; C waits for none: an unfinalized statement makes sqlite3_close return SQLITE_BUSY and sqlite3_close_v2 leave a zombie See docs/btree/NOTES.md#drift-2026-11-21-26-close-waits-for-every-read-transaction-to-end
//
// A registered write transaction is not waited for: Close rolls it back and
// releases its locks, as sqlite3Close rolls back a transaction left open
// with no statement running (sqlite3RollbackAll, main.c:1386). What Close
// does wait for is the one call of that transaction that is in flight
// (writerGate): a Put, a cursor move, a Commit, a Rollback, a Backup.Step
// into this database. That call completes, a Commit included: a Commit in
// flight when Close closed the gate runs to its end and returns its own
// result, nil once the transaction is committed.
// Every call of the transaction that comes later returns ErrClosed and
// touches nothing, its Commit returns ErrClosed and its Rollback nil. The
// wait has no bound of its own: a call is as long as its work, a Count or
// the drop of a namespace walks a whole tree, and a Step copies as many
// pages as it was asked to. A cursor's read or step served entirely from
// the leaf it pins is not waited for: it runs outside the gate, on a page
// the teardown keeps back (Cursor.readsPinnedLeaf). An overflow read
// enters the gate.
//
// Close must therefore not be called from inside a call of the write
// transaction on that call's goroutine: it would wait for itself. That is
// any code a call runs synchronously: Options.OnIntegrityError, a method of
// the VFS a page read goes through, the Err of a caller's context, which a
// count polls. Between two calls of its transaction the writer's goroutine
// may call Close.
// See docs/btree/NOTES.md#drift-2026-11-21-25-close-waits-for-the-writers-call-in-flight.
//
// A second Close returns ErrClosed.
func (db *DB) Close() error {
	_, err := db.CloseCheckpointed(nil)
	return err
}

// CloseCheckpointed closes the database and reports whether the close
// checkpointed the whole log into the database file as the last client: it
// held the exclusive DB-file lock, so no other process was attached, and its
// checkpoint completed (the branch of sqlite3WalClose that sets isDelete,
// wal.c:2522-2540). It reports false for a close that left the log to the
// processes still attached, for DisableCheckpointOnClose, for a moved file,
// and for a failed checkpoint: commits may then exist only in the log. An
// in-memory database has no database file and reports false.
//
// When the close checkpointed, onCheckpointed (if not nil) runs after the
// checkpoint, while the close still holds the exclusive DB-file lock: no
// other process can attach, and so none can commit, until it has returned.
func (db *DB) CloseCheckpointed(onCheckpointed func()) (checkpointed bool, err error) {
	if !db.closed.CompareAndSwap(false, true) {
		return false, ErrClosed
	}
	db.closing.Store(true)
	db.closeOnce.Do(func() { close(db.closeCh) })

	if !db.tryLockWriter() {
		// The write lock is held: by a write transaction, by a BeginWrite
		// that has not got that far, or by a Backup.Step. Only a registered
		// write transaction is rescued; the other two end by themselves (a
		// BeginWrite sees closing when it comes to register).
		db.writerRegMu.Lock()
		registered := db.writerRegistered
		db.writerRegMu.Unlock()
		if testCloseWriterCheckedHook != nil {
			testCloseWriterCheckedHook(registered)
		}
		if registered {
			// The transaction's goroutine may be inside a call: a b-tree
			// operation, which holds no lock, or its Commit or Rollback.
			// Wait for that one call to return, and refuse every later call
			// of the transaction, its Commit included, before anything it
			// uses is taken from under it (writerGate). Closing the gate is
			// the one decision: from here the transaction neither changes
			// nor commits anything, so what it holds is rolled back.
			db.pager.wgate.close()
			if testWriterGateDrainedHook != nil {
				testWriterGateDrainedHook()
			}
			// Force-rollback the abandoned tx. A Commit or a Rollback that
			// was in flight has ended it already, and released its locks:
			// rollbackForClose and releaseWriterLocks then find nothing to
			// do. writerOpMu is rollbackForClose's contract; nothing
			// contends for it once the gate is empty.
			// rollbackForClose ends a transaction in pagerWriter or in
			// pagerError (a failed spill, which holds the WAL write lock
			// until its rollback) and leaves any other state alone.
			db.pager.writerOpMu.Lock()
			db.pager.rollbackForClose()
			db.pager.writerOpMu.Unlock()

			// Exactly-once writer lock cleanup (endRead + RUnlock + Unlock) via
			// the shared teardown: the writerLocksDone CAS inside
			// releaseWriterLocks makes it a no-op after a Commit or a
			// Rollback that ended the transaction while Close waited.
			db.releaseWriterLocks(db.pager, db.pager.writerWalSlot, nil, nil, nil)
		}
		// A plain send, not lockWriter: closeCh is closed already, and this
		// wait is for the holder to leave.
		db.writeSem <- struct{}{}
	}
	db.unlockWriter()
	if testCloseWaitingReadersHook != nil {
		testCloseWaitingReadersHook()
	}
	// Wait for all active readers to finish
	db.mu.Lock()
	db.mu.Unlock()
	// Drain reader cache pool — return buffers to slab.
	for {
		select {
		case c := <-db.readerCaches:
			c.destroy()
		default:
			goto drained
		}
	}
drained:
	db.pager.onCloseCheckpointed = onCheckpointed
	err = db.pager.close()
	return db.pager.closeCheckpointed, err
}

// testCloseWaitingReadersHook, when non-nil, runs in Close once the write
// transaction is dealt with, before the wait for the read transactions.
// Test-only.
var testCloseWaitingReadersHook func()

// SetClosing marks the database as closing, causing new transactions to fail.
// Also unblocks the goroutines waiting for a reader slot or the write lock.
func (db *DB) SetClosing() {
	db.closing.Store(true)
	db.closeOnce.Do(func() { close(db.closeCh) })
}

// Path returns the database file path.
// For in-memory databases it returns the empty string, matching SQLite's
// sqlite3BtreeGetFilename (btree.c:11302), which calls
// sqlite3PagerFilename(pPager, /*nullIfMemDb=*/1) and returns "" (&zFake[4])
// for memDb/TEMP databases (pager.c:7088).
func (db *DB) Path() string {
	if db.opts.InMemory {
		return ""
	}
	return db.path
}

// OpenFiles is what DB.OpenFiles reports: the files a database has open,
// identified by their descriptors, and the spelling they were opened by.
type OpenFiles struct {
	// Path is the database's full name (FullPathname), not cleaned: the
	// spelling the database file and the files beside it (Path+"-wal",
	// Path+"-wal-shm") were opened by. Path() is its lexically cleaned
	// absolute form, which names another file when a ".." in it follows a
	// symbolic link to a directory: the system resolves the link first.
	Path string
	// DB, WAL and SHM are the FileInfo, from fstat of its descriptor, of
	// the database file, its log and the log's index: the files the
	// database reads and writes, whatever names they have now. SHM is nil
	// when the log's index is in memory (InProcess, and every platform
	// without mmap shared memory).
	DB, WAL, SHM os.FileInfo
}

// OpenFiles returns the files db has open. A closed database returns
// ErrClosed, in memory or not; an open in-memory one has none, and returns
// the zero OpenFiles.
func (db *DB) OpenFiles() (OpenFiles, error) {
	if db.closed.Load() {
		return OpenFiles{}, ErrClosed
	}
	if db.opts.InMemory {
		return OpenFiles{}, nil
	}
	p := db.pager
	// pager.close holds p.mu while it closes the descriptors.
	p.mu.RLock()
	defer p.mu.RUnlock()
	if db.closed.Load() || p.file == nil || p.wal == nil {
		return OpenFiles{}, ErrClosed
	}
	files := OpenFiles{Path: p.path}
	var err error
	if files.DB, err = p.file.Stat(); err != nil {
		return OpenFiles{}, err
	}
	if files.WAL, files.SHM, err = p.wal.fileInfos(); err != nil {
		return OpenFiles{}, err
	}
	return files, nil
}

// PageSize returns the fixed page size in bytes for this database.
// ~ sqlite3BtreeGetPageSize (btree.c). Unlike SQLite, our page size is
// immutable after Open — set from Options.PageSize or read from the header.
func (db *DB) PageSize() uint32 {
	return db.pager.pageSize
}

// DatabaseSize returns the current number of pages in the database,
// including page 1 (the header page). It reads the live, process-global
// writer counter (atomic pager.dbSize) and provides NO read-snapshot
// guarantee: unlike SQLite's sqlite3BtreeLastPage / sqlite3PagerPagecount
// (btree.c:2371, pager.c:3925), which return the caller's per-connection
// snapshot count, this value can be advanced by a concurrent writer at any
// time. It is meaningful only when called inside the writer (where p.dbSize
// is the writer's own live count) or when there are no concurrent writers.
// Callers that need a count consistent with a read snapshot must use
// ReadTx.DatabaseSize() instead, which returns the snapshot-faithful bound.
// DB has no tx handle to derive a snapshot from, so this method intentionally
// keeps the global-counter semantics.
func (db *DB) DatabaseSize() uint32 {
	return db.pager.dbSize.Load()
}

// HasOpenTransaction returns true if the DB has an active read or write
// transaction. Write state is tracked on the pager; reader state lives
// on the DB's readerSem (pager.state only transitions for writers).
// ~ sqlite3BtreeTxnState != SQLITE_TXN_NONE (backup.c:125).
func (db *DB) HasOpenTransaction() bool {
	if pagerState(db.pager.state.Load()) != pagerOpen {
		return true
	}
	return len(db.readerSem) > 0
}

// Options returns a copy of the options this DB was opened with. Used
// by high-level callers (e.g. anystore.Backup) to open a destination
// DB with matching page size. No direct SQLite counterpart — SQLite
// uses attached-db paths to imply options.
func (db *DB) Options() Options {
	return db.opts
}

// SchemaFormat returns the on-disk format of the open file (5 or 6; 0 for a
// file whose header never recorded one, which is read as 5). A file keeps the
// format it was created with.
func (db *DB) SchemaFormat() uint32 {
	return db.pager.schemaFormat.Load()
}

// beginRead starts a read-only transaction.
// DRIFT: a read begin has its snapshot's page-1 counters from a memo keyed by the wal-index header; SQLite has them from the page 1 its pager cache keeps under the same key See docs/btree/NOTES.md#drift-45-beginreadfast-skips-page-1-staleness-counter-reads
// When wait is false, a held-up reader slot is ErrReadersBusy, not a wait.
// A wait ends with a slot, with ctx (its Err) or with Close (ErrClosed). ctx
// is checked before the wait, so a ctx that has ended takes no slot.
func (db *DB) beginRead(ctx context.Context, wait bool) (*ReadTx, error) {
	if db.closing.Load() {
		return nil, ErrClosed
	}

	// Acquire reader semaphore — limits concurrent read transactions.
	if wait {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		select {
		case db.readerSem <- struct{}{}:
		default:
			select {
			case db.readerSem <- struct{}{}:
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-db.closeCh:
				return nil, ErrClosed
			}
		}
	} else {
		select {
		case db.readerSem <- struct{}{}:
		case <-db.closeCh:
			return nil, ErrClosed
		default:
			return nil, ErrReadersBusy
		}
	}

	db.mu.RLock()
	if db.closing.Load() {
		db.mu.RUnlock()
		<-db.readerSem
		return nil, ErrClosed
	}

	hdr, maxFrame, minFrame, slot, err := db.pager.beginReadHdr()
	if err != nil {
		db.mu.RUnlock()
		<-db.readerSem
		return nil, err
	}
	if testReadSlotClaimedHook != nil {
		testReadSlotClaimedHook()
	}

	// The snapshot's identity: the FULL WAL-index header (not just mxFrame —
	// aSalt is re-randomized on every WAL restart, so a peer process's
	// checkpoint-restart cycle that happens to land on the same mxFrame is a
	// different snapshot) plus dataVersion (monotonic, never wraps), which
	// additionally covers in-process commits, whose synthesized header
	// carries no salts. Keys the reader cache and the counters memo below.
	// Matches SQLite's pChanged signal from walIndexReadHdr (raw header
	// memcmp, wal.c:2611) driving pager_reset in pagerBeginReadTransaction
	// (pager.c:3246-3267).
	curDV := db.dataVersion.Load()
	// Normalize the snapshot header once; the same value becomes the cache
	// validity key, the memo key and tx.walHdr below.
	snapHdr := hdr
	if hdr.isInit == 0 {
		snapHdr = db.pager.wal.index.synthHdr(maxFrame, hdr.nPage)
	}

	// The page-1 counters of the snapshot. SQLite takes the schema cookie
	// from the transaction's page 1 (btree.c:3786), which lockBtree fetches
	// through the pager cache, and in WAL mode that cache outlives the
	// transaction unless the wal-index header changed (walIndexTryHdr's
	// memcmp, wal.c:2624-2626; pager_reset, pager.c:3246-3267): page 1 is
	// read from the WAL or the file once per snapshot, not once per
	// transaction. The memo is that cached page 1, cut down to the two
	// counters and keyed by the same header: a begin at the remembered
	// snapshot reads nothing, a begin at any other reads page 1 within the
	// snapshot's own bounds and remembers it. Nothing is read past the
	// snapshot.
	snapFCC, snapSC, ok := db.snapCounters.get(curDV, &snapHdr)
	if !ok {
		snapFCC, snapSC, err = db.pager.readHeaderCountersAt(maxFrame, minFrame)
		if err == nil {
			db.snapCounters.put(curDV, &snapHdr, snapFCC, snapSC)
		}
	} else if checkPage1Invariant.Load() {
		err = db.pager.checkSnapshotCounters(maxFrame, minFrame, snapFCC, snapSC)
	}
	if err != nil {
		db.pager.endRead(slot)
		db.mu.RUnlock()
		<-db.readerSem
		return nil, err
	}

	// Allocate reader cache from pool for per-connection page caching.
	// Persistent cache: keep cached pages only if the DB snapshot hasn't
	// changed (curDV and snapHdr, above).
	// Snapshot DB page count for this reader: the size its snapshot's last
	// commit recorded (effectiveReaderDbSize), never the writer's live
	// p.dbSize. Carried on the cache so reader bound checks accept pages a
	// peer allocated after open and pages above a truncation that an open
	// write transaction has not committed. Set in lockstep with walHdr.
	snapDbSize, err := db.pager.effectiveReaderDbSize(hdr)
	if err != nil {
		db.pager.endRead(slot)
		db.mu.RUnlock()
		<-db.readerSem
		return nil, err
	}
	var cache *pcache
	select {
	case cache = <-db.readerCaches:
		if cache.dataVersion != curDV || cache.walHdr != snapHdr {
			if debugTrace && cache.dataVersion == curDV && cache.walHdr.mxFrame == maxFrame {
				trace("beginRead: reader cache ABA averted: mxFrame=%d cachedSalt=%x liveSalt=%x",
					maxFrame, cache.walHdr.aSalt, snapHdr.aSalt)
			}
			cache.clear()
			cache.dataVersion = curDV
			cache.walHdr = snapHdr
			cache.walMaxFrame = maxFrame
		}
		cache.dbSize = snapDbSize
		// Refresh on every BeginRead, even when the cache is kept: a backfill
		// between two same-header read txs raises the floor (harmless), and a
		// slot-0 snapshot (minFrame == maxFrame+1) must not inherit a lower
		// floor from an earlier slot-1..4 tx, or a peer's WAL restart could
		// serve new-generation frames into it. See pcache.minFrame.
		cache.minFrame = minFrame
	default:
		cache = newPcache(int(db.pager.pageSize), db.readerCacheSize, true)
		cache.useSlab = db.pager.useSlab
		cache.dataVersion = curDV
		cache.walHdr = snapHdr
		cache.walMaxFrame = maxFrame
		cache.dbSize = snapDbSize
		cache.minFrame = minFrame
	}

	tx := db.getReadTx()
	tx.db = db
	tx.pager = db.pager
	tx.cache = cache
	tx.closed = false
	tx.writable = false
	tx.aux = nil
	// Dual-write during per-connection-hdr migration. Step 5 will remove
	// walMaxFrame; until then, tests still read it directly.
	tx.walMaxFrame = maxFrame
	tx.walHdr = snapHdr
	tx.walSlot = slot
	tx.snapFileChangeCounter = snapFCC
	tx.snapSchemaCookie = snapSC
	return tx, nil
}

// BeginRead starts a read-only transaction. Its wait for a reader slot ends
// with the slot or with Close; BeginReadContext's also ends with a ctx.
func (db *DB) BeginRead() (*ReadTx, error) {
	return db.beginRead(context.Background(), true)
}

// BeginReadContext is BeginRead whose wait for a reader slot also ends with
// ctx: ctx.Err() when ctx ends first, at once when ctx has ended already.
func (db *DB) BeginReadContext(ctx context.Context) (*ReadTx, error) {
	return db.beginRead(ctx, true)
}

// TryBeginRead is BeginRead that does not wait for a reader slot:
// ErrReadersBusy when every one is held. For a caller that may hold one
// itself.
func (db *DB) TryBeginRead() (*ReadTx, error) {
	return db.beginRead(context.Background(), false)
}

// BeginWrite starts a read-write transaction. Only one write transaction
// can be active at a time (single-writer semantics). Waits until the
// existing write transaction completes or the DB closes.
//
// busySnapshotInnerRetries is the tight-loop budget inside BeginWrite
// for the BUSY_SNAPSHOT race (wal.c:3714 SQLITE_BUSY_SNAPSHOT). Most
// races resolve in 1-2 attempts (another writer just committed, we
// re-read and proceed). If we exceed this budget, we hand off to the
// wal busyHandler for the standard delays[]/totals[] backoff
// (DefaultBusyTimeout, matching SQLite's sqliteDefaultBusyCallback in
// main.c:1717). After busyHandler exhausts its budget, ErrBusySnapshot
// surfaces to the caller — matching SQLite's caller contract.
const busySnapshotInnerRetries = 3

func (db *DB) BeginWrite() (*WriteTx, error) {
	return db.BeginWriteContext(context.Background())
}

// pagerBeginWrite is BeginWriteContext's pager.beginWrite, on the read
// snapshot it holds in slot. A panic out of it (the integrity hook is the
// caller's code, and beginWrite's read of page 1 calls it) releases what
// the begin holds before it goes on: the read slot, db.mu and the writer
// lock, which beginWrite's error returns leave to BeginWriteContext.
// beginWrite releases the WAL write lock itself. Unreleased, the writer
// lock would keep every later write begin waiting, and Close, which waits
// for it, would never return.
func (db *DB) pagerBeginWrite(readSnap WalIndexHdr, slot int) error {
	returned := false
	defer func() {
		if !returned {
			db.pager.endRead(slot)
			db.mu.RUnlock()
			db.unlockWriter()
		}
	}()
	err := db.pager.beginWrite(readSnap)
	returned = true
	return err
}

// BeginWriteContext is BeginWrite whose wait for the write lock also ends
// with ctx: ctx.Err() when ctx ends first, at once when ctx has ended
// already. Only the wait for this process's lock is ctx's; see lockWriter
// for the waits behind another process's writer.
func (db *DB) BeginWriteContext(ctx context.Context) (*WriteTx, error) {
	if db.closing.Load() {
		return nil, ErrClosed
	}
	if err := db.lockWriter(ctx); err != nil {
		return nil, err
	}
	if db.closing.Load() {
		db.unlockWriter()
		return nil, ErrClosed
	}
	db.mu.RLock()
	if db.closing.Load() {
		db.mu.RUnlock()
		db.unlockWriter()
		return nil, ErrClosed
	}

	var maxFrame uint32
	var slot int
	var readSnap WalIndexHdr

	// One loop and one busy count for the whole begin, as
	// sqlite3BtreeBeginTrans (btree.c:3730-3737): a peer's recovery in
	// progress (ErrBusyRecovery), the write lock held by another connection
	// (ErrBusy: the lock is tried once per attempt, walBeginWriteTransaction,
	// wal.c:3714-3717) and a snapshot that moved (ErrBusySnapshot, after its
	// tight retries) share the handler's budget, which is spent once, not
	// once per retry. Every retry starts from a fresh read snapshot.
	busy := beginBusy{xBusy: db.pager.wal.busyHandler}
	for attempt := 0; ; {
		var err error
		readSnap, maxFrame, _, slot, err = db.pager.beginReadHdrBusy(nil)
		if err != nil {
			if errors.Is(err, ErrBusyRecovery) && busy.retry() {
				continue
			}
			db.mu.RUnlock()
			db.unlockWriter()
			return nil, err
		}

		// Store WAL slot on pager BEFORE beginWrite() so that Close can
		// read it after observing pagerWriter via the atomic state store
		// inside beginWrite() (happens-before guarantee).
		db.pager.writerWalSlot = slot

		err = db.pagerBeginWrite(readSnap, slot)
		if err == nil {
			break
		}
		db.pager.endRead(slot)
		if testBeginWriteRetryHook != nil {
			testBeginWriteRetryHook(err)
		}
		if errors.Is(err, ErrBusy) && busy.retry() {
			continue
		}
		if !errors.Is(err, ErrBusySnapshot) {
			db.mu.RUnlock()
			db.unlockWriter()
			return nil, err
		}
		// Clear writerCache: another process committed, our cached pages are stale
		db.pager.writerCache.clear()
		// After a small tight-retry budget, route through the busy handler so
		// we back off instead of spinning. When busyHandler returns false
		// (budget exhausted) or is nil, surface ErrBusySnapshot to the caller.
		if attempt >= busySnapshotInnerRetries && !busy.retry() {
			db.mu.RUnlock()
			db.unlockWriter()
			return nil, ErrBusySnapshot
		}
		attempt++
	}

	// Read the committed page-1 counters for staleness detection from the
	// in-memory header instead of re-reading page 1 from the WAL on every
	// write tx. After beginWrite, p.header is authoritative: beginWrite
	// invokes refreshHeaderFromPage1 on the exact stateChanged edge
	// (wal.beginWriteWithSnapshot: live SHM hdr != writerHdr) that signals a
	// peer process committed or checkpointed — the same WAL-index-change edge
	// SQLite uses to pager_reset and re-read page 1 (pager.c:3246-3267
	// pagerBeginReadTransaction). When stateChanged is false the SHM header
	// equals what this process last wrote, so the on-disk counters are
	// unchanged and p.header still matches. SQLite likewise keeps the header
	// in the in-memory page-1 PgHdr and does not re-read it from the WAL per
	// statement.
	fcc, sc := db.pager.committedCounters()

	// Register the write transaction and reset its cleanup guard, unless
	// the database started closing while this begin was on its way: Close
	// then waits for the lock and rescues nothing (writerRegistered).
	if testWriterRegisterHook != nil {
		testWriterRegisterHook()
	}
	db.writerRegMu.Lock()
	if db.closing.Load() {
		db.writerRegMu.Unlock()
		_ = db.pager.rollback()
		db.pager.endRead(slot)
		db.mu.RUnlock()
		db.unlockWriter()
		return nil, ErrClosed
	}
	db.writerRegistered = true
	db.writerLocksDone.Store(false)
	db.writerRegMu.Unlock()

	tx := db.getWriteTx()
	tx.ReadTx.db = db
	tx.ReadTx.pager = db.pager
	tx.ReadTx.cache = nil // writer uses shared pcache, not a reader cache
	tx.ReadTx.closed = false
	tx.ReadTx.aux = nil
	tx.ReadTx.walMaxFrame = maxFrame
	// Reuse the readSnap hdr captured above for BUSY_SNAPSHOT. In-process
	// mode has readSnap=zero; synthesize minimal hdr so read paths consuming
	// walHdr.mxFrame see the correct frame ceiling.
	if readSnap.isInit != 0 {
		tx.ReadTx.walHdr = readSnap
	} else {
		_, nPage := db.pager.wal.index.mxCommitFrame.LoadPos()
		tx.ReadTx.walHdr = db.pager.wal.index.synthHdr(maxFrame, nPage)
	}
	tx.ReadTx.walSlot = slot
	tx.ReadTx.writable = true
	// The write lock excludes concurrent commits: the writer's snapshot is
	// the latest state, and its counters are the refreshed header's.
	tx.ReadTx.snapFileChangeCounter = fcc
	tx.ReadTx.snapSchemaCookie = sc
	tx.dataChanged = false   // pool reuse safety
	tx.schemaChanged = false // pool reuse safety
	tx.onCommitted = nil
	return tx, nil
}

func (db *DB) getReadTx() *ReadTx {
	if tx, ok := db.readTxPool.Get().(*ReadTx); ok {
		return tx
	}
	return &ReadTx{}
}

func (db *DB) putReadTx(tx *ReadTx) {
	db.readTxPool.Put(tx)
}

func (db *DB) getWriteTx() *WriteTx {
	if tx, ok := db.writeTxPool.Get().(*WriteTx); ok {
		return tx
	}
	return &WriteTx{}
}

func (db *DB) putWriteTx(tx *WriteTx) {
	db.writeTxPool.Put(tx)
}

// WriterCacheLen returns the number of pages in the writer cache (test helper).
func (db *DB) WriterCacheLen() int {
	return db.pager.writerCache.nPage
}

// Checkpoint triggers a WAL checkpoint with the specified mode, writing
// committed WAL frames back to the database file.
// DRIFT: DB.Checkpoint omits SQLite's same-handle open-tx SQLITE_LOCKED guard See docs/btree/NOTES.md#drift-47-checkpoint-omits-open-transaction-guard
// DRIFT: DB.Checkpoint drops pnLog/pnCkpt out-parameters See docs/btree/NOTES.md#drift-48-checkpoint-drops-frame-count-out-parameters
func (db *DB) Checkpoint(mode CheckpointMode) error {
	if db.closing.Load() {
		return ErrClosed
	}
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.closing.Load() {
		return ErrClosed
	}
	return db.pager.checkpointWithMode(mode)
}

// LocalSchemaCookie returns the schema cookie of this process's last commit,
// or of the database as it was opened if it has not committed.
func (db *DB) LocalSchemaCookie() uint32 {
	return db.localSchemaCookie.Load()
}

// ForgetSeenHeader makes the next transaction begin find the committed state
// as another process's: the change state forgets the wal-index header it
// holds, so the begin's snapshot is news and the change epoch moves
// (ReadTx.ChangeEpoch). For tests, which model a peer's commit with it; no
// effect on an in-process or in-memory database.
func (db *DB) ForgetSeenHeader() {
	w := db.pager.wal
	for {
		cur := w.chg.Load()
		if cur == nil || w.chg.CompareAndSwap(cur, &walChange{epoch: cur.epoch, pending: cur.pending}) {
			return
		}
	}
}

// CreateNamespace creates a new namespace. Must be called within a write transaction.
func (db *DB) CreateNamespace(tx *WriteTx, name string) error {
	if tx.closed {
		return ErrTxClosed
	}
	if err := db.pager.wgate.enter(); err != nil {
		return err
	}
	defer db.pager.wgate.leave()

	// Check if namespace already exists using proper tree traversal
	// (page 1 may be an interior node after splits).
	// Uses getNamespaceLocked which sees dirty pages from the current write tx.
	_, err := db.getNamespaceLocked(name)
	if err == nil {
		return ErrNamespaceExists
	}
	if !errors.Is(err, ErrNamespaceNotFound) {
		return tx.halt(err)
	}
	// The master-table record is the name and the 4-byte root page number.
	// Put would refuse one over the record size limit; refuse it before the
	// root page is allocated.
	if err = recordSizeErr(len(name), 4); err != nil {
		return err
	}

	// Allocate a new page for the namespace's B-tree root
	rootPg, err := db.pager.allocatePage()
	if err != nil {
		return tx.halt(err)
	}
	db.pager.rootCreated(rootPg.pgno)

	// Initialize as empty leaf page
	hdrOff := 0
	rootPg.header.pageType = pageTypeLeafIdx
	rootPg.header.cellCount = 0
	rootPg.header.cellContentOff = uint16(db.pager.usableSize())
	rootPg.header.serialize(rootPg.data[hdrOff:])
	rootPgno := rootPg.pgno
	db.pager.releasePage(rootPg)

	// Store namespace -> root page mapping in master table using proper
	// btree Put which handles multi-level trees and splits correctly.
	var rootPgBuf [4]byte
	binary.BigEndian.PutUint32(rootPgBuf[:], rootPgno)

	bt := &btree{pager: db.pager, rootPage: 1, walMaxFrame: tx.walHdr.mxFrame, writable: true}
	return tx.halt(bt.Put([]byte(name), rootPgBuf[:]))
}

// DeleteNamespace deletes a namespace. Must be called within a write transaction.
// All pages belonging to the namespace's B-tree are freed to the freelist.
func (db *DB) DeleteNamespace(tx *WriteTx, name string) error {
	if tx.closed {
		return ErrTxClosed
	}
	if err := db.pager.wgate.enter(); err != nil {
		return err
	}
	defer db.pager.wgate.leave()

	// Look up the namespace's root page using proper tree traversal
	// (page 1 may be an interior node after splits).
	// Uses getNamespaceLocked which sees dirty pages from the current write tx.
	ns, err := db.getNamespaceLocked(name)
	if err != nil {
		return tx.halt(err)
	}
	rootPage := ns.rootPage

	// Delete namespace entry from master table
	bt := &btree{pager: db.pager, rootPage: 1, walMaxFrame: tx.walHdr.mxFrame, writable: true}
	if err := bt.Delete([]byte(name)); err != nil {
		return tx.halt(err)
	}

	// Free all pages in the namespace's B-tree. A cursor still open on it
	// is ended first: its pages go to the freelist, and its key has no tree
	// to be sought in; the rollback of a savepoint that undoes the drop
	// revives it. SQLite refuses the drop instead, while any other
	// statement is running (vdbe.c OP_Destroy, SQLITE_LOCKED).
	if rootPage != 0 {
		db.pager.rootDropped(rootPage)
		return tx.halt(db.freeTreePages(rootPage))
	}
	return nil
}

// RenameNamespace renames a namespace: the master-table entry is re-keyed from
// oldName to newName; the root page (and the whole tree) is untouched. This is
// the analog of SQLite's ALTER TABLE ... RENAME sqlite_master name update —
// except the master table here is keyed BY the name, so the re-key is a
// Delete+Put within the same transaction (atomic at commit).
// Must be called within a write transaction. Like CreateNamespace and
// DeleteNamespace, it does NOT bump the schema cookie — the caller must call
// tx.MarkSchemaChanged(). On a mid-way error the enclosing transaction must be
// rolled back (the master table may be missing the entry), the same contract
// as a CreateNamespace failure after page allocation.
// Existing *Namespace handles for oldName remain valid for data operations
// (they address the tree by root page); only their Name() goes stale.
func (db *DB) RenameNamespace(tx *WriteTx, oldName, newName string) error {
	if tx.closed {
		return ErrTxClosed
	}
	if err := db.pager.wgate.enter(); err != nil {
		return err
	}
	defer db.pager.wgate.leave()

	// Resolve the old namespace via the writer path (sees dirty pages from
	// the current write tx; page 1 may be an interior node after splits).
	ns, err := db.getNamespaceLocked(oldName)
	if err != nil {
		return tx.halt(err)
	}
	if oldName == newName {
		return nil
	}

	// The target name must be free.
	_, err = db.getNamespaceLocked(newName)
	if err == nil {
		return ErrNamespaceExists
	}
	if !errors.Is(err, ErrNamespaceNotFound) {
		return tx.halt(err)
	}

	// The Put below would refuse a name over the record size limit; refuse
	// it before the old name is deleted.
	if err = recordSizeErr(len(newName), 4); err != nil {
		return err
	}

	// Re-key the master-table cell; the root page is reused, no pages freed.
	bt := &btree{pager: db.pager, rootPage: 1, walMaxFrame: tx.walHdr.mxFrame, writable: true}
	if err = bt.Delete([]byte(oldName)); err != nil {
		return tx.halt(err)
	}
	var rootPgBuf [4]byte
	binary.BigEndian.PutUint32(rootPgBuf[:], ns.rootPage)
	if err = bt.Put([]byte(newName), rootPgBuf[:]); err != nil {
		return tx.halt(err)
	}

	// Read-back guard: the rename must be resolvable before it is allowed to
	// commit. A Put that succeeds but cannot be read back (e.g. a master-cell
	// read defect) would otherwise durably brick the namespace — the caller
	// rolls back on error per the contract above.
	// A missing entry is corruption, and is reported without
	// ErrNamespaceNotFound in the chain: callers tolerate not-found on
	// rename (already-missing index namespaces) and would swallow the guard,
	// committing the very brick it exists to prevent. Any other error is the
	// lookup's own (a read error, the error of a spill the lookup needed)
	// and is returned as it is.
	readBack, err := db.getNamespaceLocked(newName)
	if errors.Is(err, ErrNamespaceNotFound) {
		return fmt.Errorf("%w: rename read-back found no entry for %q", ErrCorrupt, newName)
	}
	if err != nil {
		return tx.halt(err)
	}
	if readBack.rootPage != ns.rootPage {
		return fmt.Errorf("%w: rename read-back for %q resolved root %d, want %d",
			ErrCorrupt, newName, readBack.rootPage, ns.rootPage)
	}
	return nil
}

// maxTreeDepth bounds freeTreePages recursion. It is a conservative cap far
// above any real B-tree height for this page size; exceeding it implies a
// cyclic/self-referencing child pointer and is treated as corruption. This is
// the practical stand-in for clearDatabasePage's pager-refcount guard
// (btree.c:10233-10238), which any-store does not port verbatim (its single
// writer goroutine has a different ref/pin model than SQLite's shared cache).
const maxTreeDepth = 64

// freeTreePages recursively frees all pages in a B-tree, including the root
// and any overflow page chains attached to leaf cells. Its only caller is
// DeleteNamespace, which also removes the namespace's master-table entry, so
// this implements drop-table semantics (root reclaimed) matching SQLite's
// sqlite3BtreeDropTable (btree.c:10331), not clear-table (root retained).
func (db *DB) freeTreePages(pgno uint32) error {
	return db.freeTreePagesDepth(pgno, 0)
}

// freeTreePagesDepth is the recursive worker for freeTreePages. The depth
// parameter bounds recursion against a cyclic child pointer.
func (db *DB) freeTreePagesDepth(pgno uint32, depth int) error {
	// Up-front page-count guard, mirroring clearDatabasePage's
	// `if(pgno>btreePagecount(pBt)) return SQLITE_CORRUPT_PGNO` (btree.c:10228).
	// Catching an out-of-range child up front matches C and avoids touching a
	// zero-filled buffer (getPageWriter zero-fills pages within dbSize).
	if pgno == 0 || pgno > db.pager.dbSize.Load() {
		return ErrCorrupt
	}
	// Bound recursion to prevent infinite recursion / stack overflow on a
	// cyclic child pointer (stand-in for the C refcount guard at
	// btree.c:10233-10238).
	if depth > maxTreeDepth {
		return ErrCorrupt
	}

	pg, err := db.pager.getPage(pgno)
	if err != nil {
		return err
	}

	if pg.header.isInterior() {
		// Collect child page numbers before freeing
		usableSize := db.pager.usableSize()
		n := int(pg.header.cellCount)
		cpOff := pg.cellPointerOffset()
		children := make([]uint32, 0, n+1)
		var overflowHeads []uint32
		for i := range n {
			// Bounds-check the interior child-pointer read: a corrupt 16-bit
			// cell offset near page end must yield ErrCorrupt, not a panic in
			// the writer goroutine (C equivalent: btreeInitPage validation via
			// getAndInitPage, btree.c:10231).
			off, oerr := pg.getCellOffsetSafe(i)
			if oerr != nil {
				db.pager.releasePage(pg)
				return oerr
			}
			if int(off) < cpOff+(n*2) || int(off)+4 > len(pg.data) {
				db.pager.releasePage(pg)
				return ErrCorrupt
			}
			childPgno := binary.BigEndian.Uint32(pg.data[off : off+4])
			children = append(children, childPgno)
			// Free the overflow chain hanging off this interior divider cell.
			// clearDatabasePage runs BTREE_CLEAR_CELL on EVERY cell including
			// interior dividers (btree.c:10240-10248); the macro frees the
			// cell's overflow chain whenever the payload spills off-page
			// (btree.c:7056-7062). Collect the chain heads while the page is
			// held; free them after releasing the page.
			c, _, perr := parseInteriorCell(pg.data, int(off), usableSize)
			if perr != nil {
				db.pager.releasePage(pg)
				return perr
			}
			if c.overflowPg != 0 {
				overflowHeads = append(overflowHeads, c.overflowPg)
			}
		}
		children = append(children, pg.header.rightChild)
		db.pager.releasePage(pg)

		// Free the divider-cell overflow chains collected above.
		for _, ovfl := range overflowHeads {
			if err := db.pager.freeOverflowChain(ovfl); err != nil {
				return err
			}
		}

		// Recurse into children first (free leaves before interior)
		for _, child := range children {
			if err := db.freeTreePagesDepth(child, depth+1); err != nil {
				return err
			}
		}
	} else {
		// Leaf page: free any overflow chains
		lim := db.pager.leafLimits()
		n := int(pg.header.cellCount)
		for i := range n {
			off := pg.getCellOffset(i)
			cell, _, cerr := parseLeafCellWithSize(pg.data, int(off), lim)
			if cerr != nil {
				db.pager.releasePage(pg)
				return cerr
			}
			if cell.overflowPg != 0 {
				db.pager.releasePage(pg)
				if err := db.pager.freeOverflowChain(cell.overflowPg); err != nil {
					return err
				}
				// Re-get page since we released it
				pg, err = db.pager.getPage(pgno)
				if err != nil {
					return err
				}
			}
		}
		db.pager.releasePage(pg)
	}

	// Free this page
	return db.pager.freePage(pgno)
}

// GetNamespace returns a Namespace handle for the given name.
// Always uses the reader path with snapshot isolation. Safe to call from any
// goroutine. To resolve namespaces from the writer goroutine (seeing dirty
// pages), use getNamespaceLocked directly.
func (db *DB) GetNamespace(name string) (*Namespace, error) {
	hdr, maxFrame, minFrame, slot, err := db.pager.beginReadHdr()
	if err != nil {
		return nil, err
	}
	defer db.pager.endRead(slot)

	dbSize, err := db.pager.effectiveReaderDbSize(hdr)
	if err != nil {
		return nil, err
	}
	cache := newPcache(int(db.pager.pageSize), 200, true)
	cache.useSlab = db.pager.useSlab
	cache.dbSize = dbSize
	cache.minFrame = minFrame
	defer cache.destroy()

	return db.getNamespaceAt(name, maxFrame, cache)
}

// getNamespaceLocked returns a Namespace handle (caller must hold read lock).
// Uses pager.getPage which reads from the writer cache — safe only when called
// from the writer goroutine (e.g. WriteTx.CreateNamespace after modifying page 1).
func (db *DB) getNamespaceLocked(name string) (*Namespace, error) {
	bt := &btree{pager: db.pager, rootPage: 1, writable: true}
	return db.resolveNamespace(name, bt)
}

// getNamespaceAt returns a Namespace handle using snapshot isolation.
// When cache is non-nil, pages are cached in the reader's private cache.
// When cache is nil, falls back to uncached reads.
// Safe to call from any goroutine (readers or writer).
func (db *DB) getNamespaceAt(name string, walMaxFrame uint32, cache *pcache) (*Namespace, error) {
	bt := &btree{pager: db.pager, cache: cache, rootPage: 1, walMaxFrame: walMaxFrame, writable: false}
	return db.resolveNamespace(name, bt)
}

// resolveNamespace searches the master table btree for the given namespace
// and returns a Namespace handle. Uses proper tree traversal that works
// whether page 1 is a leaf or interior node.
func (db *DB) resolveNamespace(name string, bt *btree) (*Namespace, error) {
	nameKey := []byte(name)

	// Search through the master btree (handles multi-level trees).
	pg, err := bt.getPage(bt.rootPage)
	if err != nil {
		return nil, err
	}
	// The database's size, which bounds the root found below: for a
	// reader, the snapshot's by lockBtree's rule, read from the page 1 the
	// search starts on (page1DatabaseSize), not the pager's count, which a
	// file holding pages past the database makes larger; for the writer,
	// its live count, which its own allocations grow (sqlite3BtreeLastPage).
	nPage := bt.pager.readerDbSizeBound(bt.cache)
	if bt.cache != nil && bt.rootPage == 1 {
		nPage = page1DatabaseSize(pg.data, nPage)
	}

	usableSize := bt.usablePageSize()
	lim := bt.leafLimits()
	depth := 0 // child pointers followed: see btCursorMaxDepth
	for {
		if pg.header.isLeaf() {
			idx, found, serr := searchLeafWithOverflow(pg, nameKey, lim, bt.pager, bt.walMaxFrame, bt.cache)
			if serr != nil {
				bt.pager.releasePage(pg)
				return nil, serr
			}
			if !found {
				bt.pager.releasePage(pg)
				return nil, ErrNamespaceNotFound
			}
			off := pg.getCellOffset(idx)
			cell, _, cerr := parseLeafCellWithSize(pg.data, int(off), lim)
			if cerr != nil {
				bt.pager.releasePage(pg)
				return nil, cerr
			}
			// cell.value holds only the local portion; a long name can push
			// the 4-byte root value (wholly or partially) into the overflow
			// chain, so reassemble it the way accessPayload does.
			value := cell.value
			if cell.overflowPg != 0 {
				value, cerr = leafFullValue(pg.data, int(off), lim, bt.pager, bt.walMaxFrame, bt.cache)
				if cerr != nil {
					bt.pager.releasePage(pg)
					return nil, cerr
				}
			}
			if len(value) < 4 {
				bt.pager.releasePage(pg)
				return nil, ErrCorrupt
			}
			rootPage := binary.BigEndian.Uint32(value)
			bt.pager.releasePage(pg)
			// The root is checked here, when the name is resolved, and not
			// on every page get: a root outside 2..nPage is damage, as the
			// schema load refuses a root page past the database ("invalid
			// rootpage", prepare.c:135-140), btreeCursor a root below 1
			// (btree.c:4715-4717), getAndInitPage any page past
			// btreePagecount (btree.c:2386-2389), and as IntegrityCheck
			// reports a namespace root outside 2..nPage. A root past the
			// count would read as a zero page, an empty tree, or as a stale
			// page the file holds past the database: the namespace would
			// look empty or hold records that are no longer the database's,
			// and a write would build on that page. A root of 1 is the
			// master table itself: a check of the namespace would walk the
			// master and pass.
			// DRIFT: a namespace whose root is page 1 is ErrCorrupt; btreeCursor opens a b-tree on root 1, the schema table's. See docs/btree/NOTES.md#drift-a-namespace-whose-root-is-page-1-is-corrupt
			if rootPage < 2 || rootPage > nPage {
				return nil, fmt.Errorf("%w: namespace %q: root page %d is outside the database's pages 2..%d", ErrCorrupt, name, rootPage, nPage)
			}
			return &Namespace{
				name:     name,
				rootPage: rootPage,
				db:       db,
			}, nil
		}

		// Interior page — descend to the correct child
		childPgno, _, serr := searchInteriorWithOverflow(pg, nameKey, usableSize, bt.pager, bt.walMaxFrame, bt.cache)
		if serr != nil {
			bt.pager.releasePage(pg)
			return nil, serr
		}
		bt.pager.releasePage(pg)
		if depth >= btCursorMaxDepth-1 {
			return nil, ErrCorrupt
		}
		depth++
		pg, err = bt.descendChild(childPgno)
		if err != nil {
			return nil, err
		}
	}
}

// ListNamespaces returns the names of all namespaces.
func (db *DB) ListNamespaces() ([]string, error) {
	hdr, maxFrame, minFrame, slot, err := db.pager.beginReadHdr()
	if err != nil {
		return nil, err
	}
	defer db.pager.endRead(slot)

	dbSize, err := db.pager.effectiveReaderDbSize(hdr)
	if err != nil {
		return nil, err
	}
	cache := newPcache(int(db.pager.pageSize), 200, true)
	cache.useSlab = db.pager.useSlab
	cache.dbSize = dbSize
	cache.minFrame = minFrame
	defer cache.destroy()

	bt := &btree{pager: db.pager, cache: cache, rootPage: 1, walMaxFrame: maxFrame, writable: false}
	cursor := bt.NewCursor()
	defer cursor.Close()

	if err := cursor.First(); err != nil {
		return nil, nil // empty master table
	}

	var names []string
	for cursor.Valid() {
		key, err := cursor.Key()
		if err != nil {
			return nil, err
		}
		names = append(names, string(key))
		if err := cursor.Next(); err != nil {
			return nil, err
		}
	}
	return names, nil
}

// Namespace represents a named key-value namespace (separate B-tree).
type Namespace struct {
	db       *DB
	name     string
	rootPage uint32
}

// Name returns the namespace name.
func (ns *Namespace) Name() string {
	return ns.name
}

// RootPage returns the root page number (for internal use).
func (ns *Namespace) RootPage() uint32 {
	return ns.rootPage
}

// ReadTx is a read-only transaction.
type ReadTx struct {
	db          *DB
	pager       *pager
	cache       *pcache // per-reader private page cache (nil for write transactions)
	walSlot     int     // reader slot number (for endRead)
	walMaxFrame uint32  // WAL snapshot for this transaction (TODO: migrate to walHdr.mxFrame)
	// walHdr is the full SHM header snapshot captured at BeginRead time.
	// Populated in parallel with walMaxFrame.
	walHdr WalIndexHdr

	// The page-1 counters of the transaction's snapshot, fixed at begin:
	// FileChangeCount and SchemaCookie as the page 1 its tree reads resolve
	// holds them. A read transaction has them from the counters memo or a
	// page-1 read within its own frame bounds (beginRead), a write
	// transaction from the header it refreshed from page 1 (BeginWrite).
	snapFileChangeCounter uint32
	snapSchemaCookie      uint32
	closed                bool
	writable              bool // true when embedded in a WriteTx (MVCC: allows seeing dirty pages)
	// aux is the caller's per-transaction state (see Aux).
	aux any
}

// WalMaxFrame returns the reader's snapshot mxFrame. Prefer this over
// direct walMaxFrame field access — the field is being migrated to
// walHdr.mxFrame per the per-connection-hdr spec.
func (tx *ReadTx) WalMaxFrame() uint32 { return tx.walHdr.mxFrame }

// halt is the error exit of a call of a write transaction: when the call
// left the transaction in the error state, the transaction's cursors are
// ended (pager.halt). A read transaction has no error state. It returns
// err.
func (tx *ReadTx) halt(err error) error {
	if err != nil && tx.writable && !tx.closed {
		tx.pager.halt()
	}
	return err
}

// txGetPage fetches a page respecting MVCC snapshot isolation.
// For write transactions, pages are fetched from the writer cache or WAL.
// For read transactions, getPageReader uses a private cache for snapshot isolation.
func (tx *ReadTx) txGetPage(pgno uint32) (*page, error) {
	if tx.writable {
		// Use pager.getPage which uses wal.nFrame (not the frozen
		// tx.walHdr.mxFrame) so the writer sees its own spilled pages.
		return tx.pager.getPage(pgno)
	}
	return tx.pager.getPageReader(pgno, tx.walHdr.mxFrame, tx.cache)
}

// txDescendChild fetches a child page reached from an interior cell during a
// cursor-free descent, after rejecting an out-of-range pgno as corruption.
// ~ C's getAndInitPage upfront guard `if( pgno>btreePagecount(pBt) ) return
// SQLITE_CORRUPT_BKPT` (btree.c:2396-2399). The pager getters keep zero-filling
// above-bound pages (drift-4); this guard lives at the descent call site so a
// wild or freed child pointer fails fast with ErrCorrupt instead of descending
// into a fabricated zero page. The bound is the snapshot page count: the
// writer's live p.dbSize (cache==nil) or the reader cache's frozen snapshot
// bound, exactly as readerDbSizeBound resolves.
func (tx *ReadTx) txDescendChild(childPgno uint32) (*page, error) {
	if childPgno == 0 || childPgno > tx.pager.readerDbSizeBound(tx.cache) {
		if debugTrace {
			trace("txDescendChild: CORRUPT childPgno=%d bound=%d walMaxFrame=%d hdr.nPage=%d",
				childPgno, tx.pager.readerDbSizeBound(tx.cache), tx.walHdr.mxFrame, tx.walHdr.nPage)
		}
		return nil, ErrCorrupt
	}
	return tx.txGetPage(childPgno)
}

// AppendValue retrieves a value by key from the given namespace, appending it to buf.
// Pass nil for buf to allocate a new slice (equivalent to Get).
func (tx *ReadTx) AppendValue(ns *Namespace, key []byte, buf []byte) ([]byte, error) {
	if tx.closed {
		return buf, ErrTxClosed
	}
	if tx.writable {
		if err := tx.pager.wgate.enter(); err != nil {
			return buf, err
		}
		defer tx.pager.wgate.leave()
	}
	pg, err := tx.txGetPage(ns.rootPage)
	if err != nil {
		return buf, tx.halt(err)
	}

	// Search without starting a new read tx (we're already in one)
	usableSize := tx.pager.usableSize()
	lim := tx.pager.leafLimits()
	depth := 0 // child pointers followed: see btCursorMaxDepth
	for {
		if pg.header.isLeaf() {
			idx, found, serr := searchLeafWithOverflow(pg, key, lim, tx.pager, tx.walHdr.mxFrame, tx.cache)
			if serr != nil {
				tx.pager.releasePage(pg)
				return buf, tx.halt(serr)
			}
			if !found {
				tx.pager.releasePage(pg)
				return buf, ErrKeyNotFound
			}
			off := pg.getCellOffset(idx)
			cell, _, cerr := parseLeafCellWithSize(pg.data, int(off), lim)
			if cerr != nil {
				tx.pager.releasePage(pg)
				return buf, cerr
			}
			if cell.overflowPg != 0 {
				// Unified payload format: read keyLen, valLen, compute nLocal
				pos := int(off)
				keyLen, kn, verr := getVarintSafe(pg.data[pos:])
				if verr != nil {
					tx.pager.releasePage(pg)
					return buf, ErrCorrupt
				}
				pos += kn
				valLen, _, verr := getVarintSafe(pg.data[pos:])
				if verr != nil {
					tx.pager.releasePage(pg)
					return buf, ErrCorrupt
				}

				totalPayload := int(keyLen) + int(valLen)
				nLocal := localPayloadSize(totalPayload, lim)
				localKeyBytes := min(nLocal, int(keyLen))
				localValBytes := nLocal - localKeyBytes
				keyOverflow := int(keyLen) - localKeyBytes
				valOverflow := int(valLen) - localValBytes

				// Grow buf to hold the full value — no intermediate allocations.
				if !payloadInFile(tx.pager, tx.cache, totalPayload) {
					tx.pager.releasePage(pg)
					return buf, ErrCorrupt
				}
				start := len(buf)
				buf = slices.Grow(buf, int(valLen))[:start+int(valLen)]
				fullVal := buf[start:]

				// Copy local value portion from the page
				if localValBytes > 0 {
					copy(fullVal, cell.value)
				}

				// Read overflow value bytes directly into destination,
				// skipping key overflow. Uses readOverflowAt to avoid
				// allocating an intermediate overflow buffer.
				if valOverflow > 0 {
					if err := tx.pager.readOverflowAt(
						cell.overflowPg, keyOverflow, valOverflow,
						fullVal[localValBytes:], tx.walHdr.mxFrame, tx.cache,
					); err != nil {
						tx.pager.releasePage(pg)
						return buf[:start], tx.halt(err)
					}
				}
				tx.pager.releasePage(pg)
				return buf, nil
			}
			buf = append(buf, cell.value...)
			tx.pager.releasePage(pg)
			return buf, nil
		}
		childPgno, _, serr := searchInteriorWithOverflow(pg, key, usableSize, tx.pager, tx.walHdr.mxFrame, tx.cache)
		if serr != nil {
			tx.pager.releasePage(pg)
			return buf, tx.halt(serr)
		}
		tx.pager.releasePage(pg)
		if depth >= btCursorMaxDepth-1 {
			return buf, ErrCorrupt
		}
		depth++
		pg, err = tx.txDescendChild(childPgno)
		if err != nil {
			return buf, tx.halt(err)
		}
	}
}

// Get retrieves a value by key from the given namespace.
// The returned slice is a copy and is safe to retain after pages are released.
func (tx *ReadTx) Get(ns *Namespace, key []byte) ([]byte, error) {
	return tx.AppendValue(ns, key, nil)
}

// Has reports whether key exists in ns. Equivalent to tx.Get(ns, key)
// returning a non-ErrKeyNotFound result, but never reads the cell value
// — no parseLeafCellWithSize, no value-buffer allocation. Mirrors
// SQLite's sqlite3BtreeIndexMoveto + (*pRes==0) idiom (btree.c:6024),
// minus the cursor: we use the same cursor-free per-call descent
// established by AppendValue and AppendSeekKey.
func (tx *ReadTx) Has(ns *Namespace, key []byte) (bool, error) {
	if tx.closed {
		return false, ErrTxClosed
	}
	if tx.writable {
		if err := tx.pager.wgate.enter(); err != nil {
			return false, err
		}
		defer tx.pager.wgate.leave()
	}
	pg, err := tx.txGetPage(ns.rootPage)
	if err != nil {
		return false, tx.halt(err)
	}

	usableSize := tx.pager.usableSize()
	lim := tx.pager.leafLimits()
	depth := 0 // child pointers followed: see btCursorMaxDepth
	for {
		if pg.header.isLeaf() {
			_, found, serr := searchLeafWithOverflow(
				pg, key, lim, tx.pager, tx.walHdr.mxFrame, tx.cache,
			)
			tx.pager.releasePage(pg)
			if serr != nil {
				return false, tx.halt(serr)
			}
			return found, nil
		}
		childPgno, _, serr := searchInteriorWithOverflow(
			pg, key, usableSize, tx.pager, tx.walHdr.mxFrame, tx.cache,
		)
		if serr != nil {
			tx.pager.releasePage(pg)
			return false, tx.halt(serr)
		}
		tx.pager.releasePage(pg)
		if depth >= btCursorMaxDepth-1 {
			return false, ErrCorrupt
		}
		depth++
		pg, err = tx.txDescendChild(childPgno)
		if err != nil {
			return false, tx.halt(err)
		}
	}
}

// SeekKey finds the first key >= prefix in ns and returns it.
// Convenience wrapper around AppendSeekKey with a nil buffer.
// Returns ErrKeyNotFound if no key >= prefix exists.
func (tx *ReadTx) SeekKey(ns *Namespace, prefix []byte) ([]byte, error) {
	return tx.AppendSeekKey(ns, prefix, nil)
}

// AppendSeekKey finds the first key >= prefix in ns and appends it to buf.
// This is a single-shot traversal without cursor allocation, modeled after
// AppendValue but returning the key at the seek position instead of the value.
// Returns ErrKeyNotFound if no key >= prefix exists.
func (tx *ReadTx) AppendSeekKey(ns *Namespace, prefix []byte, buf []byte) ([]byte, error) {
	if tx.closed {
		return buf, ErrTxClosed
	}
	if tx.writable {
		if err := tx.pager.wgate.enter(); err != nil {
			return buf, err
		}
		defer tx.pager.wgate.leave()
	}
	pg, err := tx.txGetPage(ns.rootPage)
	if err != nil {
		return buf, tx.halt(err)
	}

	usableSize := tx.pager.usableSize()
	lim := tx.pager.leafLimits()
	cache := tx.cache // nil for writers, per-connection pcache for readers
	rightmost := true // tracks if we're on the rightmost path through the tree

	// When we take a non-rightChild branch at an interior page, we save that
	// page number and cell index. If the leaf search overshoots (idx >= n),
	// we re-read this interior page and descend into the next sibling subtree
	// to find its leftmost key — no cursor allocation needed.
	// depth counts the child pointers followed (see btCursorMaxDepth);
	// fallbackDepth is its value on the saved page, where the walk into the
	// next subtree resumes — the cursor's pop back to that ancestor.
	var fallbackPgno uint32
	var fallbackIdx int
	var depth, fallbackDepth int

	for {
		if pg.header.isLeaf() {
			idx, _, serr := searchLeafWithOverflow(pg, prefix, lim, tx.pager, tx.walHdr.mxFrame, cache)
			if serr != nil {
				tx.pager.releasePage(pg)
				return buf, tx.halt(serr)
			}
			n := int(pg.header.cellCount)
			if idx >= n {
				tx.pager.releasePage(pg)
				if rightmost {
					// On the rightmost leaf with prefix > all keys:
					// no key >= prefix exists anywhere in the tree.
					return buf, ErrKeyNotFound
				}
				// Non-rightmost leaf: navigate to the leftmost key of
				// the next sibling subtree (saved during descent).
				buf, err = tx.leftmostKeyAfter(fallbackPgno, fallbackIdx, buf, fallbackDepth)
				return buf, tx.halt(err)
			}
			// A read of the key bounds the key only (leafFullKey), as
			// Cursor.Key does. leafFullKey returns a slice into pg.data
			// when the key is local: copy before the release.
			key, kerr := leafFullKey(pg.data, int(pg.getCellOffset(idx)), lim, tx.pager, tx.walHdr.mxFrame, cache)
			if kerr == nil {
				buf = append(buf, key...)
			}
			tx.pager.releasePage(pg)
			return buf, tx.halt(kerr)
		}
		childPgno, cellIdx, serr := searchInteriorWithOverflow(pg, prefix, usableSize, tx.pager, tx.walHdr.mxFrame, cache)
		if serr != nil {
			tx.pager.releasePage(pg)
			return buf, tx.halt(serr)
		}
		// Track the deepest non-rightChild branch for cross-page navigation.
		if childPgno != pg.header.rightChild {
			rightmost = false
			fallbackPgno = pg.pgno
			fallbackIdx = cellIdx
			fallbackDepth = depth
		}
		tx.pager.releasePage(pg)
		if depth >= btCursorMaxDepth-1 {
			return buf, ErrCorrupt
		}
		depth++
		pg, err = tx.txDescendChild(childPgno)
		if err != nil {
			return buf, tx.halt(err)
		}
	}
}

// leftmostKeyAfter navigates to the first key in the subtree immediately
// following cell[cellIdx].leftChild on interior page interiorPgno.
// Used when a leaf search overshoots and needs the next sibling's first key.
// depth is the number of child pointers the caller followed from the root to
// reach interiorPgno; the walk below it counts on from there, so the whole
// chain is held to btCursorMaxDepth.
// DRIFT: descent omits moveToChild's per-child nCell>=1 corruption guard See docs/btree/NOTES.md#drift-11-movetochild-child-page-ncell-greater-than-equal-one-descent-
func (tx *ReadTx) leftmostKeyAfter(interiorPgno uint32, cellIdx int, buf []byte, depth int) ([]byte, error) {
	pg, err := tx.txGetPage(interiorPgno)
	if err != nil {
		return buf, err
	}

	// Find the next child pointer after cell[cellIdx].leftChild.
	n := int(pg.header.cellCount)
	var nextPgno uint32
	if cellIdx+1 < n {
		off, oerr := pg.getCellOffsetSafe(cellIdx + 1)
		if oerr != nil {
			tx.pager.releasePage(pg)
			return buf, oerr
		}
		if int(off)+4 > len(pg.data) {
			tx.pager.releasePage(pg)
			return buf, ErrCorrupt
		}
		nextPgno = binary.BigEndian.Uint32(pg.data[off : off+4])
	} else {
		nextPgno = pg.header.rightChild
	}
	tx.pager.releasePage(pg)

	// Descend to the leftmost key of this subtree.
	lim := tx.pager.leafLimits()
	cache := tx.cache // nil for writers, per-connection pcache for readers
	if depth >= btCursorMaxDepth-1 {
		return buf, ErrCorrupt
	}
	depth++
	pg, err = tx.txDescendChild(nextPgno)
	if err != nil {
		return buf, err
	}
	for {
		if pg.header.isLeaf() {
			if pg.header.cellCount == 0 {
				tx.pager.releasePage(pg)
				return buf, ErrKeyNotFound
			}
			// The key alone is read and bounded, as in AppendSeekKey.
			key, kerr := leafFullKey(pg.data, int(pg.getCellOffset(0)), lim, tx.pager, tx.walHdr.mxFrame, cache)
			if kerr == nil {
				buf = append(buf, key...)
			}
			tx.pager.releasePage(pg)
			return buf, kerr
		}
		// Interior page: descend to cell[0].leftChild.
		off, oerr := pg.getCellOffsetSafe(0)
		if oerr != nil {
			tx.pager.releasePage(pg)
			return buf, oerr
		}
		if int(off)+4 > len(pg.data) {
			tx.pager.releasePage(pg)
			return buf, ErrCorrupt
		}
		childPgno := binary.BigEndian.Uint32(pg.data[off : off+4])
		tx.pager.releasePage(pg)
		if depth >= btCursorMaxDepth-1 {
			return buf, ErrCorrupt
		}
		depth++
		pg, err = tx.txDescendChild(childPgno)
		if err != nil {
			return buf, err
		}
	}
}

// NewCursor creates a cursor for iterating over the namespace. A write
// transaction's cursor is saved by the transaction's writes to the
// namespace and restored by its next move or read (see Cursor); it is
// closed before the transaction ends.
func (tx *ReadTx) NewCursor(ns *Namespace) *Cursor {
	return tx.newCursor(ns)
}

// NewCursorContext is NewCursor with a ctx the cursor polls once per leaf it
// leaves, in Next and Previous: a ctx that has ended fails the move with its
// error and leaves the cursor on the entry it stood on, not tripped. Skip,
// SkipBackward and CountUntil fail the same way at the leaf they were
// crossing, their count partial. SQLite's VDBE checks isInterrupted once per
// visited row at the loop bottom (vdbe.c:1078-1092); the port checks once
// per leaf, where the cursor does its I/O.
// DRIFT: ctx polled once per leaf, not once per row See docs/btree/NOTES.md#drift-16-count-traversal-missing-interrupt-cancellation-check
func (tx *ReadTx) NewCursorContext(ctx context.Context, ns *Namespace) *Cursor {
	c := tx.newCursor(ns)
	c.ctx = ctx
	return c
}

func (tx *ReadTx) newCursor(ns *Namespace) *Cursor {
	c := &Cursor{}
	c.btData = btree{pager: tx.pager, cache: tx.cache, rootPage: ns.rootPage, walMaxFrame: tx.walHdr.mxFrame, writable: tx.writable}
	c.bt = &c.btData
	// The page stack lives in the cursor (BtCursor.apPage/aiIdx, btreeInt.h);
	// without it every descent regrows the stack from nil.
	c.stack = c.stackBuf[:0]
	// Joining the writer's list is a call of the write transaction: a
	// cursor made after DB.Close ended the transaction stays off the list,
	// which Close has disposed of, and every use of it is refused.
	if tx.writable && !tx.closed && tx.pager.wgate.enter() == nil {
		tx.pager.linkCursor(c)
		tx.pager.wgate.leave()
	}
	return c
}

// Count returns the total number of key-value pairs in the namespace.
// This is a lightweight operation that only reads page headers without parsing cell data.
func (tx *ReadTx) Count(ns *Namespace) (int, error) {
	return tx.CountContext(context.Background(), ns)
}

// CountContext is Count polling ctx once per interior page
// (btree.CountContext): a ctx that has ended fails the count with its error.
func (tx *ReadTx) CountContext(ctx context.Context, ns *Namespace) (int, error) {
	if tx.closed {
		return 0, ErrTxClosed
	}
	if tx.writable {
		if err := tx.pager.wgate.enter(); err != nil {
			return 0, err
		}
		defer tx.pager.wgate.leave()
	}
	bt := &btree{pager: tx.pager, cache: tx.cache, rootPage: ns.rootPage, walMaxFrame: tx.walHdr.mxFrame, writable: tx.writable}
	n, err := bt.CountContext(ctx)
	return n, tx.halt(err)
}

// DatabaseSize returns the number of pages in the database, including page 1
// (the header page), as of this transaction's snapshot: sqlite3BtreeLastPage
// (btree.c:2364-2369), the btree's nPage. lockBtree takes that from page 1
// when page 1's size is non-zero and its change counter matches
// VersionValidFor, and from the pager's count otherwise (btree.c:3294-3298);
// lockBtreePageCount applies the rule to the snapshot's page 1. The pager's
// count (sqlite3WalDbsize, or the database file's size when the WAL has no
// commit) is the bound page reads use (tx.cache.dbSize, from
// effectiveReaderDbSize). It can be larger: a file may hold pages past the
// logical size, which are no part of the database, and a backup that copied
// them would leave pages nothing uses in its destination.
//
// For a write transaction (embedded ReadTx, cache==nil) it is p.dbSize, the
// writer's live page count, which beginWrite derived by the same rule and
// which matches sqlite3BtreeLastPage's pBt->nPage for the writing connection.
func (tx *ReadTx) DatabaseSize() (uint32, error) {
	if tx.cache == nil {
		// Once DB.Close has ended the transaction the count is one of a
		// transaction that was rolled back.
		if tx.pager.wgate.closed() {
			return 0, ErrClosed
		}
		return tx.pager.dbSize.Load(), nil
	}
	pg, err := tx.pager.getPageReader(1, tx.walMaxFrame, tx.cache)
	if err != nil {
		return 0, err
	}
	var h dbHeader
	err = h.deserialize(pg.data[:dbHeaderSize])
	tx.pager.releasePage(pg)
	if err != nil {
		return 0, err
	}
	return lockBtreePageCount(&h, tx.pager.readerDbSizeBound(tx.cache))
}

// CloseState returns the handle that tells whether DB.Close has ended this
// write transaction under its owner (CloseState.EndedByClose). Take it while
// the transaction is open; it stays valid after the transaction ends, when
// the transaction goes back to the pool and the next one rewrites it. A read
// transaction's is the zero CloseState: Close waits for readers.
func (tx *ReadTx) CloseState() CloseState {
	if !tx.writable {
		return CloseState{}
	}
	return CloseState{g: &tx.pager.wgate}
}

// GetNamespace returns a Namespace handle for the given name, respecting the
// same page-visibility rule as txGetPage: a write transaction's embedded view
// resolves through the writer cache and sees its own uncommitted
// Create/Delete/RenameNamespace — read-your-writes for the master table,
// matching data reads (SQLite reads sqlite_master through the shared pager
// cache inside a write tx the same way; the snapshot-bounded master read on a
// writable view was the drift, and it broke any reopen of namespaces touched
// earlier in the same tx: resolution returned stale committed roots while
// page reads took the writer path). A read transaction resolves at its WAL
// snapshot via getPageReader with the reader's private cache; that branch is
// safe to call concurrently with the writer goroutine, the writable branch is
// writer-goroutine-only (the txGetPage contract).
func (tx *ReadTx) GetNamespace(name string) (*Namespace, error) {
	if tx.closed {
		return nil, ErrTxClosed
	}
	if tx.writable {
		if err := tx.pager.wgate.enter(); err != nil {
			return nil, err
		}
		defer tx.pager.wgate.leave()
	}
	if tx.writable {
		ns, err := tx.db.getNamespaceLocked(name)
		return ns, tx.halt(err)
	}
	return tx.db.getNamespaceAt(name, tx.walHdr.mxFrame, tx.cache)
}

// IsWriteTx reports whether this ReadTx is the read view embedded in a write
// transaction (i.e. the caller is inside a WriteTx and holds the write lock, so it is
// the sole in-process mutator and can see this tx's own uncommitted pages). It is
// false for a standalone read-only transaction. The advisory sketch tier uses
// this to choose an in-place reload (write-tx path, safe to mutate the live
// sketch) vs a reload of the reader-owned published copy (read-tx path).
func (tx *ReadTx) IsWriteTx() bool {
	return tx.writable
}

// DiskSchemaCookie returns the SchemaCookie of page 1 as of this
// transaction's snapshot: SnapshotSchemaCookie under the name the write
// paths use for "the committed cookie this transaction started from".
func (tx *ReadTx) DiskSchemaCookie() uint32 {
	return tx.snapSchemaCookie
}

// ChangeEpoch returns the invalidation epoch of this process, and whether
// this transaction's snapshot is exact for it: it holds every change of
// another process the epoch counts and none it does not count.
//
// The epoch moves when a transaction of this process, of any kind, begins at
// a wal-index header the process neither wrote nor had seen (another
// process's commit or WAL reset), and when the process rebuilds the wal-index
// (pager_reset's iDataVersion++, pager.c:1772-1773, with own commits
// cancelled as btree.c:4417 does). State derived from the database content
// and kept across transactions is valid for an epoch: it is loaded through a
// transaction that is exact for the epoch, and loaded again when the epoch
// has moved.
//
// In-process and in-memory databases have no other process: the epoch stays
// 0 and every snapshot is exact.
func (tx *ReadTx) ChangeEpoch() (epoch uint64, exact bool) {
	return tx.pager.wal.changeEpoch(&tx.walHdr)
}

// SnapshotHeaderCounters returns the page-1 FileChangeCount and SchemaCookie
// as of THIS tx's snapshot — fixed at begin for the tx's captured
// [minFrame, maxFrame] window, both sides fixed for the tx's life
// (SQLite's pWal->minFrame/mxFrame). They never exceed what the tx's tree
// reads can actually see: a begin that raced a commit, or a reader slot
// pinned to an older snapshot, reports the older counters here. This is the
// cookie sqlite3BtreeBeginTrans returns from the transaction's own page 1
// (btree.c:3786). Field reads: no I/O, safe on hot paths.
func (tx *ReadTx) SnapshotHeaderCounters() (fileChangeCount, schemaCookie uint32, err error) {
	if tx.closed {
		return 0, 0, ErrTxClosed
	}
	return tx.snapFileChangeCounter, tx.snapSchemaCookie, nil
}

// Aux returns the caller's per-transaction state: whatever SetAux stored
// since the transaction began, nil otherwise. The transaction neither reads
// nor interprets it.
func (tx *ReadTx) Aux() any {
	return tx.aux
}

// SetAux stores the caller's per-transaction state; it is dropped when the
// transaction ends.
func (tx *ReadTx) SetAux(v any) {
	tx.aux = v
}

// SnapshotSchemaCookie is the schema-cookie half of SnapshotHeaderCounters
// without the error plumbing — for per-query visibility checks.
func (tx *ReadTx) SnapshotSchemaCookie() uint32 {
	return tx.snapSchemaCookie
}

// Rollback ends the read transaction (for ReadTx, this is the same as commit).
func (tx *ReadTx) Rollback() error {
	if tx.closed {
		return ErrTxClosed
	}
	tx.closed = true
	tx.aux = nil
	// Return the reader cache to the channel pool for reuse. Pages are kept
	// intact (persistent cache): the next BeginRead() will check dataVersion
	// and clear the cache only if a write committed since this transaction.
	// Uses a channel instead of sync.Pool so caches survive GC cycles.
	if tx.cache != nil {
		select {
		case tx.db.readerCaches <- tx.cache:
		default:
			// Pool full (shouldn't happen — capacity matches MaxReaders).
			tx.cache.destroy()
		}
		tx.cache = nil
	}
	tx.pager.endRead(tx.walSlot)
	db := tx.db
	db.mu.RUnlock()
	// Release reader semaphore after all other cleanup so that a new
	// BeginRead can proceed immediately.
	<-db.readerSem
	db.putReadTx(tx)
	return nil
}

// WriteTx is a read-write transaction.
type WriteTx struct {
	ReadTx
	dataChanged   bool // set by MarkDataChanged; causes FileChangeCount++ on commit
	schemaChanged bool // set by MarkSchemaChanged; causes SchemaCookie++ on commit
	// onCommitted runs as the commit becomes visible to readers (see
	// OnCommitted).
	onCommitted func(fileChangeCounter, schemaCookie uint32)
}

// OnCommitted registers f to run inside Commit at the point the commit
// becomes visible to readers, with the page-1 counters it carries. The write
// lock is held: what f publishes is in place before the next writer begins,
// and within instructions of the first reader that can pin the commit. f
// must not begin a transaction, nor wait on anything a transaction or a
// commit holds: a mutex no holder of which waits on the database is the
// most it may take. It does not run for a commit that writes nothing, a
// failed commit or a rollback.
func (tx *WriteTx) OnCommitted(f func(fileChangeCounter, schemaCookie uint32)) {
	tx.onCommitted = f
}

// GetNamespace returns a Namespace handle for the given name.
// Uses pager.getPage which sees dirty pages from the current write transaction.
func (tx *WriteTx) GetNamespace(name string) (*Namespace, error) {
	if tx.closed {
		return nil, ErrTxClosed
	}
	if err := tx.pager.wgate.enter(); err != nil {
		return nil, err
	}
	defer tx.pager.wgate.leave()
	ns, err := tx.db.getNamespaceLocked(name)
	return ns, tx.halt(err)
}

// MarkDataChanged signals that this transaction modifies data, causing
// FileChangeCount to be incremented on commit.
func (tx *WriteTx) MarkDataChanged() {
	tx.dataChanged = true
}

// SchemaChanged reports whether MarkSchemaChanged was called on this
// transaction — i.e. whether its view may already include uncommitted schema
// changes and its commit will bump the SchemaCookie.
func (tx *WriteTx) SchemaChanged() bool {
	return tx.schemaChanged
}

// MarkSchemaChanged signals that this transaction modifies schema, causing
// SchemaCookie to be incremented on commit.
func (tx *WriteTx) MarkSchemaChanged() {
	tx.schemaChanged = true
}

// HasChanges reports whether the transaction has written anything so far.
// A commit without changes is empty: FileChangeCount and SchemaCookie stay
// as they are whatever MarkDataChanged and MarkSchemaChanged said.
func (tx *WriteTx) HasChanges() bool {
	if tx.pager.wgate.enter() != nil {
		return false // ended by DB.Close: rolled back
	}
	defer tx.pager.wgate.leave()
	return tx.pager.hasChanges()
}

// Put inserts or updates a key-value pair in the given namespace.
func (tx *WriteTx) Put(ns *Namespace, key, value []byte) error {
	if tx.closed {
		return ErrTxClosed
	}
	if err := tx.pager.wgate.enter(); err != nil {
		return err
	}
	defer tx.pager.wgate.leave()
	bt := &btree{pager: tx.pager, rootPage: ns.rootPage, walMaxFrame: tx.walHdr.mxFrame, writable: true}
	return tx.halt(bt.Put(key, value))
}

// Delete removes a key from the given namespace.
func (tx *WriteTx) Delete(ns *Namespace, key []byte) error {
	if tx.closed {
		return ErrTxClosed
	}
	if err := tx.pager.wgate.enter(); err != nil {
		return err
	}
	defer tx.pager.wgate.leave()
	bt := &btree{pager: tx.pager, rootPage: ns.rootPage, walMaxFrame: tx.walHdr.mxFrame, writable: true}
	return tx.halt(bt.Delete(key))
}

// AutoCheckpointThreshold is the default number of WAL frames after which
// an automatic passive checkpoint is triggered.
var AutoCheckpointThreshold = 10000

// testReadSlotClaimedHook, when non-nil, runs inside beginRead once the
// reader slot and the snapshot bounds are taken, before the page-1 counters
// are read. Test-only.
var testReadSlotClaimedHook func()

// testBeginWriteRetryHook, when non-nil, runs inside BeginWriteContext after
// the write half of an attempt failed and its read snapshot was released,
// before the begin decides whether to retry. Test-only.
var testBeginWriteRetryHook func(err error)

// testWriterFinishHook, when non-nil, runs inside Commit/Rollback after the
// closed flag is set and before the pager operation — the exact spot where a
// pager panic used to leak the writer locks. Test-only.
var testWriterFinishHook func()

// testWriterLocksReleasedHook, when non-nil, runs in the releaseWriterLocks
// of a Commit or a Rollback, in the deferred release of the write lock,
// right after it: the next write transaction can begin while it runs, and
// finds the writer gate as the handoff left it. Test-only.
var testWriterLocksReleasedHook func()

// Commit commits the transaction, writing all changes to the WAL.
//
// Lock ownership is NOT tied to the operation's success (the SQLite shape:
// lock lifetime is structural, never conditional on outcome). The writer-lock
// release lives in a defer, so a panic inside pager.commit — btree code can
// panic on corrupt pages — propagates with no locks held. Without this, the
// panic skipped the release, a later Rollback saw closed=true and returned
// ErrTxClosed without releasing either lock, and every subsequent WriteTx()
// and Close() deadlocked permanently; no caller-side recover could help,
// because the anystore layer has already consumed its version CAS and pooled
// its wrapper by commit time.
func (tx *WriteTx) Commit() error {
	if tx.closed {
		return ErrTxClosed
	}
	// A Commit is a call of the transaction like any other (writerGate):
	// DB.Close waits for one in flight, through the release of the locks
	// and the unwind of a panic, and refuses one that comes after it closed
	// the gate. The refused transaction is Close's to roll back and to
	// release; this handle only ends. The call leaves the gate in
	// releaseWriterLocks, deferred below, before the write lock passes on.
	gate := &tx.pager.wgate
	if err := gate.enter(); err != nil {
		tx.closed = true
		tx.aux = nil
		tx.onCommitted = nil
		return err
	}
	tx.closed = true
	tx.aux = nil
	// Captured for the defer: on the normal path tx is returned to the pool
	// before the defer runs (safe — the pool is only drained under the write lock,
	// still held here — but the defer must not reach through a pooled tx).
	db, pager, slot := tx.db, tx.pager, tx.walSlot
	var (
		err            error
		needCheckpoint bool
		completed      bool
	)
	defer func() {
		// Unwinding from a panic inside pager.commit: pager.unwindWriter
		// discards the writer state so the locks about to be released don't
		// hand the next writer a half-committed pager — WITHOUT ever rewinding
		// a commit that was already published (that would silently destroy
		// durable data; see unwindWriter). writerOpMu was released by
		// pager.commit's own defer during the unwind.
		var pre func()
		if !completed {
			pre = db.writerUnwind(pager)
		}
		// Auto-checkpoint before releasing db.mu.RLock to avoid deadlock with
		// Close(). Checkpoint does NOT block readers — it only blocks new
		// writers. Errors are stored on db.lastAutoCheckpointErr instead of
		// silently discarded so monitoring code can observe them via
		// LastAutoCheckpointError(). Never runs on the panic path:
		// needCheckpoint is still false while unwinding.
		var post func()
		if err == nil && needCheckpoint {
			post = func() {
				cpErr := pager.tryCheckpoint()
				db.lastAutoCheckpointErr.Store(autoCheckpointResult{err: cpErr})
			}
		}
		db.releaseWriterLocks(pager, slot, gate, pre, post)
	}()
	if testWriterFinishHook != nil {
		testWriterFinishHook()
	}
	var nFrame, newFCC, newSC uint32
	db.commitHook, db.hasPublished = tx.onCommitted, false
	nFrame, newFCC, newSC, err = pager.commit(tx.dataChanged, tx.schemaChanged)
	db.commitHook = nil
	completed = true
	if err == nil {
		db.localSchemaCookie.Store(newSC)
		// Increment dataVersion so persistent reader caches detect staleness.
		// Unlike walMaxFrame, this counter never wraps after checkpoint restart.
		dv := db.dataVersion.Add(1)
		// The memo keeps a synthesized header with the dataVersion (a
		// backstop, see snapCountersMemo), which just moved: the entry made
		// as the commit became visible (wal.onPublish) is stored again under
		// the new one.
		if db.hasPublished {
			db.snapCounters.put(dv, &db.published, newFCC, newSC)
		}
	}
	tx.onCommitted = nil
	threshold := db.opts.AutoCheckpointAfter
	needCheckpoint = threshold > 0 && int(nFrame) >= threshold
	// Not on the panic path: a tx that panicked mid-commit is dropped, never
	// pooled — its internal state is undefined.
	db.putWriteTx(tx)
	return err
}

// Rollback discards all changes in the transaction. The writer-lock release
// lives in a defer for the same reason as Commit's: a panic inside
// pager.rollback must not leak the locks.
func (tx *WriteTx) Rollback() error {
	if tx.closed {
		return ErrTxClosed
	}
	// As in Commit: a Rollback that DB.Close refused has nothing to do,
	// Close rolls the transaction back and releases its locks. One let in
	// leaves the gate in releaseWriterLocks, before the write lock passes on.
	gate := &tx.pager.wgate
	if gate.enter() != nil {
		tx.closed = true
		tx.aux = nil
		tx.onCommitted = nil
		return nil
	}
	tx.closed = true
	tx.aux = nil
	tx.onCommitted = nil
	db, pager, slot := tx.db, tx.pager, tx.walSlot
	var completed bool
	defer func() {
		// Unwinding from a panic inside pager.rollback: retry the discard —
		// the pager also owns releasing the WAL writer state, without which
		// the next BeginWrite blocks on the WAL write lock forever even with
		// the Go mutexes released.
		var pre func()
		if !completed {
			pre = db.writerUnwind(pager)
		}
		db.releaseWriterLocks(pager, slot, gate, pre, nil)
	}()
	if testWriterFinishHook != nil {
		testWriterFinishHook()
	}
	err := pager.rollback()
	completed = true
	// Not on the panic path: a tx that panicked mid-rollback is dropped,
	// never pooled.
	db.putWriteTx(tx)
	return err
}

// Savepoint creates a savepoint within the transaction.
// Returns a savepoint ID that can be used with RollbackToSavepoint or ReleaseSavepoint.
func (tx *WriteTx) Savepoint() (int, error) {
	if tx.closed {
		return 0, ErrTxClosed
	}
	if err := tx.pager.wgate.enter(); err != nil {
		return 0, err
	}
	defer tx.pager.wgate.leave()
	id, err := tx.pager.savepoint()
	return id, tx.halt(err)
}

// RollbackToSavepoint rolls back all changes made since the given savepoint.
// The open cursors are saved first (sqlite3BtreeSavepoint, btree.c:4614):
// none pins a page while the pager plays the savepoint back, and each
// seeks its key again in the restored tree. A cursor on a tree the
// rollback drops is ended, one on a tree it brings back goes on
// (pager.schemaRolledBack); the layer above ends the cursors positioned
// inside the savepoint before this (tx.go tripItersFrom).
func (tx *WriteTx) RollbackToSavepoint(id int) error {
	if tx.closed {
		return ErrTxClosed
	}
	if err := tx.pager.wgate.enter(); err != nil {
		return err
	}
	defer tx.pager.wgate.leave()
	if _, err := tx.pager.saveAllCursors(0); err != nil {
		return tx.halt(err)
	}
	return tx.halt(tx.pager.rollbackToSavepoint(id))
}

// ReleaseSavepoint releases a savepoint, merging its changes into the parent.
func (tx *WriteTx) ReleaseSavepoint(id int) error {
	if tx.closed {
		return ErrTxClosed
	}
	if err := tx.pager.wgate.enter(); err != nil {
		return err
	}
	defer tx.pager.wgate.leave()
	return tx.halt(tx.pager.releaseSavepoint(id))
}

// CreateNamespace creates a new namespace within this transaction.
func (tx *WriteTx) CreateNamespace(name string) (*Namespace, error) {
	if tx.closed {
		return nil, ErrTxClosed
	}
	if err := tx.pager.wgate.enter(); err != nil {
		return nil, err
	}
	defer tx.pager.wgate.leave()
	if err := tx.db.CreateNamespace(tx, name); err != nil {
		return nil, err
	}
	ns, err := tx.db.getNamespaceLocked(name)
	return ns, tx.halt(err)
}

// DeleteNamespace deletes a namespace within this transaction.
func (tx *WriteTx) DeleteNamespace(name string) error {
	if tx.closed {
		return ErrTxClosed
	}
	if err := tx.pager.wgate.enter(); err != nil {
		return err
	}
	defer tx.pager.wgate.leave()
	return tx.db.DeleteNamespace(tx, name)
}

// RenameNamespace renames a namespace within this transaction. See
// DB.RenameNamespace for the contract (root page unchanged, caller bumps the
// schema cookie, existing handles keep working by root page).
func (tx *WriteTx) RenameNamespace(oldName, newName string) error {
	if tx.closed {
		return ErrTxClosed
	}
	if err := tx.pager.wgate.enter(); err != nil {
		return err
	}
	defer tx.pager.wgate.leave()
	return tx.db.RenameNamespace(tx, oldName, newName)
}
