package btree

// WAL (Write-Ahead Log) implementation modeled after SQLite's wal.c.
//
// WAL file format:
//
//	WAL Header (32 bytes):
//	  Offset  Size  Description
//	  0       4     Magic number (0x42540601 for big-endian checksums)
//	  4       4     File format version (1000000)
//	  8       4     Database page size
//	  12      4     Checkpoint sequence number
//	  16      4     Salt-1 (random value, changes with each WAL reset)
//	  20      4     Salt-2 (random value)
//	  24      4     Checksum-1 (of first 24 bytes)
//	  28      4     Checksum-2
//
//	Frame Header (24 bytes):
//	  Offset  Size  Description
//	  0       4     Page number
//	  4       4     For commit frames: size of database in pages after commit
//	  8       4     Salt-1 (must match WAL header)
//	  12      4     Salt-2 (must match WAL header)
//	  16      4     Checksum-1 (cumulative of frame header + page data)
//	  20      4     Checksum-2
//
// A frame is a "commit frame" if the database-size field (offset 4) is non-zero.
// The WAL is read during recovery and by readers to find the latest version of pages.
//
// Shared memory (.shm file):
//
// The WAL index is stored in a memory-mapped .shm file, enabling multiple
// processes to coordinate access to the WAL. On linux/amd64, this uses mmap
// with POSIX fcntl locks. On other platforms, a heap-based fallback is used
// (single-process only).
//
// The shm contains:
//   - WAL index header (region 0): metadata about WAL state
//   - Hash tables: mapping page numbers to WAL frame positions
//   - Lock slots: coordinating readers, writer, and checkpoint
//
import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math/bits"
	"math/rand/v2"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"golang.org/x/sys/cpu"
)

// DiagReuseFrames and DiagAppendFrames are diagnostic counters incremented
// from writeFrames. Used by benchmarks to verify the in-tx frame-reuse path
// fires under a given workload. Cheap atomic adds; lifetime totals.
//
// DiagDisableReuse, when true, skips the in-tx frame-reuse branch in
// writeFrames so benchmarks can A/B-compare against the no-reuse baseline
// without checking out a separate revision.
var (
	DiagReuseFrames  atomic.Uint64
	DiagAppendFrames atomic.Uint64
	DiagDisableReuse atomic.Bool
)

const (
	walHeaderSize = 32
	walFrameSize  = 24 // frame header only, page data follows

	walMagic   = 0x42540601 // "BT" prefix + version, distinct from SQLite's 0x377f0682
	walVersion = 1000000    // our own version, distinct from SQLite's 3007000

	// WAL index (shared memory) constants
	walIndexHeaderSize = 48
	walHashSize        = 4096 // entries per hash table segment

	// SHM hash table layout constants (matching SQLite's wal-index hash tables).
	// Each shm region (32KB) stores a hash table segment mapping page numbers
	// to WAL frame positions. Region 0 also contains the WAL index header.
	htNPage = 4096 // max frame entries per hash segment (power of 2)
	htNSlot = 8192 // hash slots per segment (2 * htNPage, power of 2)
	htHash1 = 383  // hash multiplier (prime)

	htHdrSize = 136 // header area in region 0 (two copies of WalIndexHdr + WalCkptInfo)

	// Checkpoint info offsets in region 0
	htCkptOff     = 96  // nBackfill (4 bytes)
	htReadMarkOff = 100 // aReadMark[0..4] (5 * 4 = 20 bytes)

	// nBackfillAttempted offset in region 0 (after aReadMark + aLock).
	// Layout: nBackfill(4) + aReadMark(20) + aLock(8) = 32 bytes from offset 96.
	// nBackfillAttempted is at offset 128, matching SQLite's WalCkptInfo layout.
	htNBackfillAttemptedOff = 128

	// Hash table data offsets
	htPgnoOff0     = htHdrSize   // aPgno start in region 0 (byte 136)
	htHashArrayOff = htNPage * 4 // aHash start in all regions (byte 16384)

	// Number of frame entries in region 0 (reduced by header)
	htNPageOne = htNPage - (htHdrSize / 4) // 4062
)

// CheckpointMode specifies the type of checkpoint to perform.
// Modeled after SQLite's SQLITE_CHECKPOINT_* constants.
type CheckpointMode int

const (
	// CheckpointPassive checkpoints as many frames as possible without waiting
	// for any database readers or writers to finish. The busy handler is never
	// invoked. Might leave the checkpoint unfinished if there are concurrent
	// readers or writers.
	CheckpointPassive CheckpointMode = iota

	// CheckpointFull blocks (invokes the busy handler) until there is no
	// database writer and all readers are reading from the most recent
	// database snapshot. It then checkpoints all frames in the log file and
	// syncs the database file. Blocks new writers while pending, but new
	// readers are allowed to continue. Does not reset the WAL.
	//
	// Returns ErrBusy if active readers/writers prevented copying the entire
	// WAL into the database, or if the requested mode had to be downgraded to
	// PASSIVE because the writer lock was busy. This mirrors SQLite's
	// SQLITE_BUSY contract for non-PASSIVE checkpoints (wal.c:2352-2356,
	// wal.c:4425): BUSY means "retry" — the data path is unchanged and the
	// frames that could be copied were copied.
	CheckpointFull

	// CheckpointRestart works the same as CheckpointFull with the addition
	// that after checkpointing the log file it blocks (calls the busy
	// handler) until all readers are reading from the database file only.
	// This ensures that the next writer starts the log file over from its
	// beginning (wal.restartLogLocked). The checkpoint itself leaves the
	// wal-index header and the WAL file as they are (wal.c:2357-2362, 2380).
	//
	// Returns ErrBusy if the backfill was incomplete because active
	// readers/writers blocked it, if a reader still used the log when the
	// busy handler gave up (wal.c:2361), or if the mode was downgraded to
	// PASSIVE because the writer lock was busy (wal.c:4439).
	CheckpointRestart

	// CheckpointTruncate works the same as CheckpointRestart with the addition
	// that it also resets the wal-index header and truncates the log file to
	// zero bytes (wal.c:2363-2378). It does so with no committed frame in
	// the log as well.
	//
	// Returns ErrBusy (and does NOT truncate/reset the WAL) under the same
	// conditions as CheckpointRestart.
	CheckpointTruncate
)

// BusyHandler is a callback invoked when a lock cannot be acquired.
// It is called repeatedly with an incrementing count (starting at 0)
// until it returns false (give up) or the lock is acquired.
// Modeled after SQLite's sqlite3_busy_handler() callback.
type BusyHandler func(count int) bool

// DefaultBusyTimeout returns a BusyHandler that retries with exponential
// backoff up to the given total timeout duration. Modeled after SQLite's
// sqliteDefaultBusyCallback (main.c): the handler is stateless, computing
// the cumulative sleep from the count parameter alone. This makes it safe
// for concurrent use from multiple walBusyLock call sites.
//
// Delay schedule (ms): 1, 2, 5, 10, 15, 20, 25, 25, 25, 50, 50, 100, ...
// Matches SQLite's delays[] table; after the table is exhausted the last
// delay (100ms) repeats.
func DefaultBusyTimeout(timeout time.Duration) BusyHandler {
	if timeout <= 0 {
		return nil
	}
	tmout := timeout.Milliseconds()
	return func(count int) bool {
		// SQLite's delays[] and totals[] tables (main.c:1717-1720).
		// delays[i] is the sleep for attempt i; totals[i] is the
		// cumulative sleep before attempt i.
		var delays = [...]int64{1, 2, 5, 10, 15, 20, 25, 25, 25, 50, 50, 100}
		var totals = [...]int64{0, 1, 3, 8, 18, 33, 53, 78, 103, 128, 178, 228}
		nDelay := len(delays)

		var delay, prior int64
		if count < nDelay {
			delay = delays[count]
			prior = totals[count]
		} else {
			delay = delays[nDelay-1]
			prior = totals[nDelay-1] + delay*int64(count-(nDelay-1))
		}
		if prior+delay > tmout {
			delay = tmout - prior
			if delay <= 0 {
				return false
			}
		}
		time.Sleep(time.Duration(delay) * time.Millisecond)
		return true
	}
}

// walBusyLock attempts to acquire a lock on the given slot, retrying via
// the busy handler if the lock is busy.
// If xBusy is nil, returns ErrBusy immediately on failure.
// Modeled after SQLite's walBusyLock().
// DRIFT: busy-handler retry count resets per walBusyLock call vs C per-connection nBusy See docs/btree/NOTES.md#drift-108-busy-handler-retry-count-resets-per-call
// DRIFT: walBusyLock locks single slot; C locks n consecutive slots atomically See docs/btree/NOTES.md#drift-109-walbusylock-locks-single-slot-not-n-consecutive
func walBusyLock(wi *walIndex, xBusy BusyHandler, slot int, lockType int) error {
	var count int
	for {
		err := wi.lock(slot, lockType)
		if err == nil {
			return nil
		}
		if err != ErrBusy {
			return err
		}
		if xBusy == nil || !xBusy(count) {
			return ErrBusy
		}
		count++
	}
}

// beginBusy is the busy-handler state of one transaction begin: SQLite's
// BusyHandler and its nBusy count (sqlite3InvokeBusyHandler,
// main.c:1770-1780). sqlite3BtreeBeginTrans retries the whole begin from one
// loop for every SQLITE_BUSY flavour (btree.c:3730-3737), so the count runs
// across all of the begin's retries, and once the handler has declined it is
// not asked again: the begin's budget is the handler's, once.
type beginBusy struct {
	xBusy BusyHandler
	n     int
}

// retry invokes the handler with the begin's count and reports whether to
// try again.
func (b *beginBusy) retry() bool {
	if b == nil || b.xBusy == nil || b.n < 0 {
		return false
	}
	if !b.xBusy(b.n) {
		b.n = -1
		return false
	}
	b.n++
	return true
}

// walHeader represents the WAL file header.
type walHeader struct {
	magic      uint32
	version    uint32
	pageSize   uint32
	checkpoint uint32
	salt1      uint32
	salt2      uint32
	checksum1  uint32
	checksum2  uint32
}

func (wh *walHeader) serialize(buf []byte) {
	binary.BigEndian.PutUint32(buf[0:4], wh.magic)
	binary.BigEndian.PutUint32(buf[4:8], wh.version)
	binary.BigEndian.PutUint32(buf[8:12], wh.pageSize)
	binary.BigEndian.PutUint32(buf[12:16], wh.checkpoint)
	binary.BigEndian.PutUint32(buf[16:20], wh.salt1)
	binary.BigEndian.PutUint32(buf[20:24], wh.salt2)
	c1, c2 := walChecksum(buf[0:24], 0, 0)
	binary.BigEndian.PutUint32(buf[24:28], c1)
	binary.BigEndian.PutUint32(buf[28:32], c2)
}

// errWalHeaderInvalid is walHeader.deserialize's error for a header that is
// not a WAL header of this format: too short, another magic, a checksum
// that does not match, a page size that is not one. Recovery treats the log
// as empty and starts it over (recoverLocked); it reaches no caller.
var errWalHeaderInvalid = errors.New("btree: WAL header is not valid")

func (wh *walHeader) deserialize(buf []byte) error {
	if len(buf) < walHeaderSize {
		return errWalHeaderInvalid
	}
	wh.magic = binary.BigEndian.Uint32(buf[0:4])
	if wh.magic != walMagic {
		return errWalHeaderInvalid
	}
	wh.version = binary.BigEndian.Uint32(buf[4:8])
	wh.pageSize = binary.BigEndian.Uint32(buf[8:12])
	wh.checkpoint = binary.BigEndian.Uint32(buf[12:16])
	wh.salt1 = binary.BigEndian.Uint32(buf[16:20])
	wh.salt2 = binary.BigEndian.Uint32(buf[20:24])
	wh.checksum1 = binary.BigEndian.Uint32(buf[24:28])
	wh.checksum2 = binary.BigEndian.Uint32(buf[28:32])

	// Verify header checksum
	c1, c2 := walChecksum(buf[0:24], 0, 0)
	if c1 != wh.checksum1 || c2 != wh.checksum2 {
		return errWalHeaderInvalid
	}

	// Validate version — matches SQLite walIndexRecover (wal.c:1441-1446):
	// version != WAL_MAX_VERSION returns SQLITE_CANTOPEN, never a
	// destructive recovery. The header checksum already validated above,
	// so this is a genuine version difference, not corruption —
	// ErrWALVersion makes recoverLocked refuse to open instead of
	// truncating a WAL full of committed transactions written by a newer
	// binary.
	if wh.version != walVersion {
		return fmt.Errorf("%w: wal version %d, this binary supports %d", ErrWALVersion, wh.version, walVersion)
	}

	// Validate page size — matches SQLite walIndexRecover (wal.c:1414-1419).
	// Must be a power of two within [MinPageSize, MaxPageSize]. A corrupted
	// value would give recovery wrong frame sizes and could cause
	// out-of-bounds allocation.
	if wh.pageSize < MinPageSize || wh.pageSize > MaxPageSize || wh.pageSize&(wh.pageSize-1) != 0 {
		return errWalHeaderInvalid
	}

	return nil
}

// walFrame represents a single WAL frame header.
type walFrame struct {
	pgno      uint32
	dbSize    uint32 // non-zero for commit frames
	salt1     uint32
	salt2     uint32
	checksum1 uint32
	checksum2 uint32
}

func (wf *walFrame) serialize(buf []byte) {
	binary.BigEndian.PutUint32(buf[0:4], wf.pgno)
	binary.BigEndian.PutUint32(buf[4:8], wf.dbSize)
	binary.BigEndian.PutUint32(buf[8:12], wf.salt1)
	binary.BigEndian.PutUint32(buf[12:16], wf.salt2)
	binary.BigEndian.PutUint32(buf[16:20], wf.checksum1)
	binary.BigEndian.PutUint32(buf[20:24], wf.checksum2)
}

func (wf *walFrame) deserialize(buf []byte) {
	wf.pgno = binary.BigEndian.Uint32(buf[0:4])
	wf.dbSize = binary.BigEndian.Uint32(buf[4:8])
	wf.salt1 = binary.BigEndian.Uint32(buf[8:12])
	wf.salt2 = binary.BigEndian.Uint32(buf[12:16])
	wf.checksum1 = binary.BigEndian.Uint32(buf[16:20])
	wf.checksum2 = binary.BigEndian.Uint32(buf[20:24])
}

// walChecksum computes the WAL checksum over 32-bit big-endian words.
// Matches SQLite's walChecksumBytes() paired-word recurrence:
//
//	s1 += x[i]   + s2;
//	s2 += x[i+1] + s1;
//
// Data is interpreted as big-endian 32-bit words (since our walMagic has the
// big-endian checksum bit set), processed in pairs. The input length must be
// a multiple of 8 bytes.
//
// Uses unsafe pointer arithmetic to eliminate bounds checking in the hot loop.
func walChecksum(data []byte, s1, s2 uint32) (uint32, uint32) {
	if len(data) < 8 {
		return s1, s2
	}
	n := len(data) / 4
	p := unsafe.Pointer(&data[0])
	i := 0
	// Unrolled 8x (4 pairs) for throughput
	for ; i+7 < n; i += 8 {
		base := unsafe.Add(p, uintptr(i)*4)
		w0 := bits.ReverseBytes32(*(*uint32)(base))
		w1 := bits.ReverseBytes32(*(*uint32)(unsafe.Add(base, 4)))
		s1 += w0 + s2
		s2 += w1 + s1

		w2 := bits.ReverseBytes32(*(*uint32)(unsafe.Add(base, 8)))
		w3 := bits.ReverseBytes32(*(*uint32)(unsafe.Add(base, 12)))
		s1 += w2 + s2
		s2 += w3 + s1

		w4 := bits.ReverseBytes32(*(*uint32)(unsafe.Add(base, 16)))
		w5 := bits.ReverseBytes32(*(*uint32)(unsafe.Add(base, 20)))
		s1 += w4 + s2
		s2 += w5 + s1

		w6 := bits.ReverseBytes32(*(*uint32)(unsafe.Add(base, 24)))
		w7 := bits.ReverseBytes32(*(*uint32)(unsafe.Add(base, 28)))
		s1 += w6 + s2
		s2 += w7 + s1
	}
	// Handle remaining pairs (n is always even since len is multiple of 8)
	for ; i+1 < n; i += 2 {
		w0 := bits.ReverseBytes32(*(*uint32)(unsafe.Add(p, uintptr(i)*4)))
		w1 := bits.ReverseBytes32(*(*uint32)(unsafe.Add(p, uintptr(i+1)*4)))
		s1 += w0 + s2
		s2 += w1 + s1
	}
	return s1, s2
}

// readMarkNotUsed is the sentinel value for an unused read mark slot.
const readMarkNotUsed = uint32(0xFFFFFFFF)

// errWALRetry is an internal sentinel signaling that the caller should retry.
// Used by tryBeginRead when SHM state changed between metadata read and lock
// acquisition, or when the wal-index header is invalid and a lock its repair
// needs is busy (indexReadHdr); beginReadHdr's retry loop consumes it.
// Callers outside beginReadHdr must implement their own retry loop or
// propagate as BUSY-equivalent.
var errWALRetry = errors.New("btree: WAL retry")

// walIndexHdrSize is the size of one WalIndexHdr in the SHM (48 bytes),
// matching SQLite's struct WalIndexHdr.
const walIndexHdrSize = 48

// WalIndexHdr mirrors SQLite's WalIndexHdr struct (48 bytes).
// Two copies are stored at the start of SHM region 0, followed by WalCkptInfo.
// The dual-copy design allows readers to detect torn writes by comparing both copies.
//
// Layout (matching SQLite):
//
//	Offset  Size  Field
//	0       4     iVersion      -- wal-index format version
//	4       4     unused        -- padding
//	8       4     iChange       -- counter incremented each transaction
//	12      1     isInit        -- 1 when initialized
//	13      1     bigEndCksum   -- 1 if WAL checksums are big-endian
//	14      2     szPage        -- database page size (1 means 65536)
//	16      4     mxFrame       -- index of last valid frame in WAL
//	20      4     nPage         -- size of database in pages
//	24      8     aFrameCksum   -- checksum of last frame in log
//	32      8     aSalt         -- salt values from WAL header
//	40      8     aCksum        -- checksum over all prior fields (bytes 0..39)
type WalIndexHdr struct {
	iVersion    uint32
	unused      uint32
	iChange     uint32
	isInit      uint8
	bigEndCksum uint8
	szPage      uint16
	mxFrame     uint32
	nPage       uint32
	aFrameCksum [2]uint32
	aSalt       [2]uint32
	aCksum      [2]uint32
}

// serialize writes the WalIndexHdr into a 48-byte buffer (little-endian,
// matching SQLite's native byte order for the wal-index on little-endian platforms).
func (h *WalIndexHdr) serialize(buf []byte) {
	binary.LittleEndian.PutUint32(buf[0:4], h.iVersion)
	binary.LittleEndian.PutUint32(buf[4:8], h.unused)
	binary.LittleEndian.PutUint32(buf[8:12], h.iChange)
	buf[12] = h.isInit
	buf[13] = h.bigEndCksum
	binary.LittleEndian.PutUint16(buf[14:16], h.szPage)
	binary.LittleEndian.PutUint32(buf[16:20], h.mxFrame)
	binary.LittleEndian.PutUint32(buf[20:24], h.nPage)
	binary.LittleEndian.PutUint32(buf[24:28], h.aFrameCksum[0])
	binary.LittleEndian.PutUint32(buf[28:32], h.aFrameCksum[1])
	binary.LittleEndian.PutUint32(buf[32:36], h.aSalt[0])
	binary.LittleEndian.PutUint32(buf[36:40], h.aSalt[1])
	binary.LittleEndian.PutUint32(buf[40:44], h.aCksum[0])
	binary.LittleEndian.PutUint32(buf[44:48], h.aCksum[1])
}

// deserialize reads a WalIndexHdr from a 48-byte buffer.
func (h *WalIndexHdr) deserialize(buf []byte) {
	h.iVersion = binary.LittleEndian.Uint32(buf[0:4])
	h.unused = binary.LittleEndian.Uint32(buf[4:8])
	h.iChange = binary.LittleEndian.Uint32(buf[8:12])
	h.isInit = buf[12]
	h.bigEndCksum = buf[13]
	h.szPage = binary.LittleEndian.Uint16(buf[14:16])
	h.mxFrame = binary.LittleEndian.Uint32(buf[16:20])
	h.nPage = binary.LittleEndian.Uint32(buf[20:24])
	h.aFrameCksum[0] = binary.LittleEndian.Uint32(buf[24:28])
	h.aFrameCksum[1] = binary.LittleEndian.Uint32(buf[28:32])
	h.aSalt[0] = binary.LittleEndian.Uint32(buf[32:36])
	h.aSalt[1] = binary.LittleEndian.Uint32(buf[36:40])
	h.aCksum[0] = binary.LittleEndian.Uint32(buf[40:44])
	h.aCksum[1] = binary.LittleEndian.Uint32(buf[44:48])
}

// computeCksum computes the aCksum field over bytes 0..39 of the header.
// Uses the WAL checksum with native byte order (nativeCksum=true in SQLite,
// which on little-endian means we interpret as native u32 words).
func (h *WalIndexHdr) computeCksum() {
	var buf [40]byte
	binary.LittleEndian.PutUint32(buf[0:4], h.iVersion)
	binary.LittleEndian.PutUint32(buf[4:8], h.unused)
	binary.LittleEndian.PutUint32(buf[8:12], h.iChange)
	buf[12] = h.isInit
	buf[13] = h.bigEndCksum
	binary.LittleEndian.PutUint16(buf[14:16], h.szPage)
	binary.LittleEndian.PutUint32(buf[16:20], h.mxFrame)
	binary.LittleEndian.PutUint32(buf[20:24], h.nPage)
	binary.LittleEndian.PutUint32(buf[24:28], h.aFrameCksum[0])
	binary.LittleEndian.PutUint32(buf[28:32], h.aFrameCksum[1])
	binary.LittleEndian.PutUint32(buf[32:36], h.aSalt[0])
	binary.LittleEndian.PutUint32(buf[36:40], h.aSalt[1])
	// Use walChecksumNative for native-endian word processing (like SQLite does
	// for the wal-index header checksum).
	h.aCksum[0], h.aCksum[1] = walChecksumNative(buf[:], 0, 0)
}

// walChecksumNative computes the WAL checksum treating data as native-endian
// 32-bit words (no byte swap). Used for wal-index header checksums.
// Same paired-word recurrence as walChecksum but without byte swapping.
func walChecksumNative(data []byte, s1, s2 uint32) (uint32, uint32) {
	if len(data) < 8 {
		return s1, s2
	}
	n := len(data) / 4
	p := unsafe.Pointer(&data[0])
	i := 0
	for ; i+1 < n; i += 2 {
		w0 := *(*uint32)(unsafe.Add(p, uintptr(i)*4))
		w1 := *(*uint32)(unsafe.Add(p, uintptr(i+1)*4))
		s1 += w0 + s2
		s2 += w1 + s1
	}
	return s1, s2
}

// walIndex manages the WAL index stored in shared memory.
// It maps page numbers to their latest WAL frame positions.
// The index is backed by the shm interface, which may be mmap'd
// for multi-process access or heap-backed for single-process.
type walIndex struct {
	// mu protects pageMap only. All scalar fields (maxFrame, maxPage,
	// nBackfill, nBackfillAttempted, aReadMark) are atomic.Uint32 and
	// must be accessed via Load/Store without holding mu. This matches
	// SQLite's lock-free walTryBeginRead design. Do NOT add mu.RLock/Lock
	// around atomic field accesses.
	//
	// SQLite has no process-local copies of mxCommitFrame, nBackfill, or
	// aReadMark — those values live ONLY in the mmap'd SHM region (via volatile
	// WalCkptInfo* pointer). We maintain process-local atomic.Uint32 copies
	// alongside SHM because:
	//   - In-process mode (heapShm) has no mmap'd region — process-local atomics
	//     ARE the single source of truth.
	//   - A reset or a recovery sets the marks here and publishes them slot by
	//     slot (shmPublishReadMarks).
	// A multi-process read begin takes nBackfill and the marks from SHM
	// (shmNBackfill, shmReadMark) and leaves the nBackfill copy alone.
	mu       sync.RWMutex
	shm      shm                 // platform-specific shared memory
	pageMap  map[uint32][]uint32 // pgno -> sorted list of frame indices (1-based)
	maxFrame atomic.Uint32       // highest valid frame (committed + spilled)
	// mxCommitFrame is the process-local committed position: the
	// commit-frame cursor and the database size at that commit. Do NOT read
	// via bare .Load — the compiler blocks that. For local reads use
	// mxCommitFrame.LoadLocal() or LoadPos(); for cross-process authoritative
	// reads use (*wal).authoritativeMxFrame(). See mxframe.go for rationale.
	mxCommitFrame commitFrameCounter
	nBackfill     atomic.Uint32 // frames already checkpointed

	// restarts counts the WAL restarts of this process's index (reset),
	// twice each: odd while one is zeroing the frame numbers (a seqlock).
	// The synthesized header of the in-process and in-memory modes carries
	// it (synthHdr), so a snapshot taken before a restart and a commit
	// after it that ends on the same frame number are not the same key to
	// what is remembered per snapshot (snapCountersMemo, the reader cache).
	restarts atomic.Uint32

	// nBackfillAttempted is the highest frame that a checkpoint has attempted
	// to copy back to the database. It is set BEFORE backfilling begins, so
	// that after a crash during checkpoint, recovery knows which frames may
	// have been partially written. A checkpoint, a recovery and a reset keep
	// nBackfillAttempted >= nBackfill in shared memory; the process-local
	// copies of the two are refreshed separately and need not agree.
	// Matches SQLite's WalCkptInfo.nBackfillAttempted (issue 7.7).
	nBackfillAttempted atomic.Uint32

	// hdr is the current WalIndexHdr, matching SQLite's pWal->hdr.
	// Contains all 11 fields from the SQLite WalIndexHdr struct.
	hdr WalIndexHdr

	// inProcess indicates heap-backed shm (no multi-process coordination needed).
	inProcess bool

	// szPage is the page size of the log this index describes, in the
	// wal-index header's encoding (walIndexSzPage), published in every
	// header this process writes. Zero when the owner never set it (an index
	// used without a wal): the header then names no page size.
	szPage uint16

	// aReadMark tracks each reader's WAL snapshot position.
	// Slot 0 is special: readers on slot 0 read entirely from the DB (nBackfill == maxFrame).
	// Slots 1-4 are for readers that need WAL frames.
	aReadMark [5]atomic.Uint32
}

func newWalIndex(shmPath string, inProcess bool) (*walIndex, error) {
	var s shm
	if inProcess {
		s = newHeapShm()
	} else {
		var err error
		s, err = newPlatformShm(shmPath)
		if err != nil {
			return nil, err
		}
	}
	wi := &walIndex{
		shm:       s,
		pageMap:   make(map[uint32][]uint32),
		inProcess: inProcess,
	}
	// Initialize all read marks as unused
	for i := range wi.aReadMark {
		wi.aReadMark[i].Store(readMarkNotUsed)
	}
	return wi, nil
}

// set records a page at a given frame position.
// In-process mode writes the process-local pageMap (which is the sole source
// of truth when there is no multi-process SHM to consult). Multi-process mode
// relies on the SHM hash written below — matching SQLite's walFrames →
// walIndexAppend (wal.c:2900, 1295-1338) where SHM hash is the authoritative
// page→frame index.
func (wi *walIndex) set(pgno, frame uint32) error {
	if wi.inProcess {
		wi.mu.Lock()
		frames := wi.pageMap[pgno]
		if frames == nil {
			frames = make([]uint32, 0, 4)
		}
		wi.pageMap[pgno] = append(frames, frame)
		wi.mu.Unlock()
	}
	// mxFrame is the last frame of the log before this append: pWal->hdr.mxFrame
	// while walFrames runs its walIndexAppend loop (it is advanced after the
	// loop, wal.c:4243).
	mxFrame := wi.maxFrame.Load()
	if frame > mxFrame {
		wi.maxFrame.Store(frame)
	}
	// Propagate an ErrCorrupt (full/over-probed hash segment) so a single-frame
	// write aborts like C's walFrames loop (wal.c:4229) instead of silently
	// dropping the mapping.
	return wi.shmHashWrite(pgno, frame, mxFrame)
}

// setBatch records multiple page->frame mappings under a single lock and
// publishes them to the SHM hash tables.
// DRIFT: wal-index updated by one post-loop setBatch (eager shmHashWrite); C replays PGHDR_WAL_APPEND See docs/btree/NOTES.md#old-drift-batched-walindex-setbatch
func (wi *walIndex) setBatch(pages []*page, startFrame uint32, commit bool) error {
	_ = commit
	if wi.inProcess {
		wi.mu.Lock()
		for i, p := range pages {
			frame := startFrame + uint32(i)
			frames := wi.pageMap[p.pgno]
			if frames == nil {
				frames = make([]uint32, 0, 4)
			}
			wi.pageMap[p.pgno] = append(frames, frame)
		}
		wi.mu.Unlock()
	}
	// last is the last frame whose index entry is this log's: the last frame
	// before the batch, then each frame of the batch once it is indexed. It
	// is the limit of the dead-writer cleanup in shmHashWrite.
	// DRIFT: the cleanup limit follows the batch; C's is pWal->hdr.mxFrame for the whole batch See docs/btree/NOTES.md#drift-2026-11-19-dead-writer-cleanup-limit-follows-the-batch
	last := wi.maxFrame.Load()
	if f := startFrame + uint32(len(pages)) - 1; f > last {
		wi.maxFrame.Store(f)
	}
	// Propagate the first ErrCorrupt (full/over-probed hash segment) so the
	// commit aborts like C's walFrames loop (wal.c:4229 stops the loop, skips
	// walIndexWriteHdr, returns rc) instead of silently dropping the mapping.
	for i, p := range pages {
		frame := startFrame + uint32(i)
		if err := wi.shmHashWrite(p.pgno, frame, last); err != nil {
			return err
		}
		if frame > last {
			last = frame
		}
	}
	return nil
}

// rollbackToFrame removes all pageMap entries with frame > target and restores
// maxFrame to target. Also cleans up SHM hash entries for the rolled-back
// frames — matches SQLite's walCleanupHash (wal.c:1247-1282) invoked on
// savepoint rollback from sqlite3WalSavepointUndo.
// Called under w.index exclusive write lock.
// DRIFT: shmCleanupFromFrame zeros all segments above target; C zeros only mxFrame's segment See docs/btree/NOTES.md#drift-95-shmcleanupfromframe-zeros-all-segments-above-target
func (wi *walIndex) rollbackToFrame(target uint32) {
	oldMax := wi.maxFrame.Load()
	if wi.inProcess {
		wi.mu.Lock()
		for pgno, frames := range wi.pageMap {
			// Find cutoff: keep only frames <= target
			n := len(frames)
			for n > 0 && frames[n-1] > target {
				n--
			}
			if n == 0 {
				delete(wi.pageMap, pgno)
			} else if n < len(frames) {
				wi.pageMap[pgno] = frames[:n]
			}
		}
		wi.mu.Unlock()
	}
	wi.maxFrame.Store(target)
	if oldMax > target {
		wi.shmCleanupFromFrame(target, oldMax)
	}
}

// resetIReCksumIfPast clears w.iReCksum if it refers to a frame that
// has been rolled back past newMxFrame. Mirrors SQLite wal.c:3832-3834
// in sqlite3WalSavepointUndo.
func (w *wal) resetIReCksumIfPast(newMxFrame uint32) {
	if w.iReCksum > newMxFrame {
		w.iReCksum = 0
	}
}

// shmCleanupFromFrame zeros out SHM hash entries for frames in (target, maxFrame].
// Caller must hold lockWrite exclusively so no peer can read or write SHM hash
// concurrently — this matches SQLite's walCleanupHash invariant (wal.c:1236,
// "assert( pWal->writeLock )").
//
// For the segment containing target+1: SQLite's selective approach —
// `if aHash[i] > iLimit then aHash[i] = 0`, then `memset(&aPgno[iLimit], 0, …)`
// (wal.c:1258-1271). This preserves linear-probe chains for the idx <= iLimit
// entries that remain valid.
//
// For strictly-later segments: zero the full region body (aPgno + aHash).
// SQLite does not need this step because `walIndexAppend` zero-inits a new
// segment on its first write (wal.c:1315-1319). any-store's setBatch does not
// have that zero-init step, so trailing segments would retain dangling entries
// from the rolled-back writes without this cleanup.
func (wi *walIndex) shmCleanupFromFrame(target, maxFrame uint32) {
	if maxFrame <= target {
		return
	}
	startSeg, _ := htFrameSegIdx(target + 1)
	endSeg, _ := htFrameSegIdx(maxFrame)
	for seg := startSeg; seg <= endSeg; seg++ {
		region, err := wi.shm.region(seg, false)
		if err != nil {
			continue
		}
		pgnoBase, _, iZero := htSegmentInfo(seg)
		if target <= iZero {
			// Trailing segment: every frame indexed here is > target. Zero both
			// aPgno and aHash wholesale. The preceding `target == iZero` case
			// means this segment's aPgno[0] == frame (iZero+1) > target.
			clear(region[pgnoBase:])
			continue
		}
		shmCleanupHashSegment(region, seg, target)
	}
}

// shmCleanupHashSegment is SQLite's walCleanupHash (wal.c:1233-1288) on the
// hash table that holds frame mxFrame, mapped as region: it zeroes every
// aHash slot whose frame is above mxFrame (`if( sLoc.aHash[i]>iLimit )
// sLoc.aHash[i] = 0`, wal.c:1260-1264) and the aPgno entries of those frames
// (`memset(&sLoc.aPgno[iLimit], 0, nByte)`, wal.c:1271). The slots of
// frames up to mxFrame keep their places, so their probe chains still end at
// the first empty slot after them. seg must be mxFrame's segment
// (htFrameSegIdx) and the caller holds the write lock.
func shmCleanupHashSegment(region []byte, seg int, mxFrame uint32) {
	pgnoBase, nEntry, iZero := htSegmentInfo(seg)
	iLimit := uint16(mxFrame - iZero) // mxFrame's 1-based index in this segment
	// The slots, two to a word, are stored like htSlotStore's: readers of
	// this process and of others probe the table meanwhile. They never use
	// what is removed here, which is above every snapshot, and the entries
	// they do use keep their places. The page numbers removed are never
	// read by a reader (shmHashGet tests the bounds first) and are cleared
	// as C's memset clears them.
	for h := 0; h < htNSlot; h += 2 {
		p, _ := htSlotWord(region, h)
		w := atomic.LoadUint32(p)
		nw := w
		if uint16(w) > iLimit {
			nw &^= 0xffff
		}
		if uint16(w>>16) > iLimit {
			nw &^= 0xffff0000
		}
		if nw != w {
			atomic.StoreUint32(p, nw)
		}
	}
	clear(region[pgnoBase+int(iLimit)*4 : pgnoBase+nEntry*4])
}

// getInTxRange returns the frame for pgno within [minFrame, maxFrame],
// or 0 if none exists. Used by the frame-reuse path in writeFrames to
// locate an existing frame from the current transaction's range. Direct
// analog of SQLite's walFindFrame with a caller-supplied minFrame
// (wal.c:3554 uses pWal->minFrame; we let the caller pass iFirst).
//
// In-process mode walks pageMap; multi-process mode consults the SHM
// hash via shmHashGet.
func (wi *walIndex) getInTxRange(pgno, maxFrame, minFrame uint32) (uint32, error) {
	if f := testInTxRangeErrHook; f != nil {
		if err := f(); err != nil {
			return 0, err
		}
	}
	if minFrame > maxFrame {
		return 0, nil // an empty window, see shmHashGet
	}
	if wi.inProcess {
		wi.mu.RLock()
		frames := wi.pageMap[pgno]
		wi.mu.RUnlock()
		for i := len(frames) - 1; i >= 0; i-- {
			if frames[i] <= maxFrame && frames[i] >= minFrame {
				return frames[i], nil
			}
		}
		return 0, nil
	}
	return wi.shmHashGet(pgno, maxFrame, minFrame)
}

// testInTxRangeErrHook, when non-nil, makes getInTxRange fail with the error
// it returns, as an over-probed hash chain of the shared wal-index fails it.
// The in-process index, which InMemory databases use, has no such failure.
// Test-only.
var testInTxRangeErrHook func() error

// liveMinFrame returns the CURRENT checkpoint frontier bound (nBackfill+1)
// for WAL lookups. Valid only for callers that cannot race a WAL restart:
// the writer (restart needs the write lock) and open/recovery paths. Reader
// transactions must NOT use this — they capture minFrame once at beginRead
// (like SQLite's pWal->minFrame, wal.c:3253) so a peer's restart cannot
// make recycled frame numbers of the NEW WAL generation pass their old
// snapshot's maxFrame bound.
func (wi *walIndex) liveMinFrame() uint32 {
	return wi.liveNBackfill() + 1
}

// liveNBackfill returns the current checkpoint frontier: the shared
// WalCkptInfo.nBackfill in multi-process mode (SQLite reads pInfo->nBackfill
// from shared memory every time), the process-local counter for heap shm.
// The process-local wi.nBackfill mirror is refreshed only when this process
// opens, begins a write, recovers, resets or checkpoints, so in multi-process
// mode it can be left over from an earlier WAL generation and exceed the
// current log; no decision to reset or truncate the WAL may be taken on it.
func (wi *walIndex) liveNBackfill() uint32 {
	if wi.inProcess {
		return wi.nBackfill.Load()
	}
	return wi.shmNBackfill()
}

// testInProcessReadSnapshotHook, when non-nil, runs in the in-process read
// begin between its lock-free reads of the restart count and of the frame
// numbers; testInProcessFramesReadHook after the frame numbers, before any
// lock; testInProcessReuseSlotHook between the scan of the marks and the
// shared lock on the slot it chose; testInProcessFreshSlotHook once a fresh
// slot is held shared, before its re-validation; testResetMidHook inside a
// WAL restart, the frame numbers zeroed and the count still odd;
// testResetWALHook at each step of a WAL reset, named by the step about to
// run ("publish", "truncate") or just done ("truncated"). Test-only.
var (
	testInProcessReadSnapshotHook func()
	testInProcessFramesReadHook   func()
	testInProcessReuseSlotHook    func()
	testInProcessFreshSlotHook    func()
	testResetMidHook              func()
	testResetWALHook              func(step string)
)

// testCommitPublishErrHook, when non-nil, runs in writeFrames and
// writeFramesMem once a commit's frames are written (and, with a WAL file,
// synced), before the commit is made visible; an error it returns fails the
// commit there, as a failed sync does. Test-only.
var testCommitPublishErrHook func() error

// committedSize is the database size a commit records: the size the pager
// passes, or, for a caller that passes none (tests driving the WAL
// directly), the last commit's.
func (w *wal) committedSize(dbSize uint32) uint32 {
	if dbSize > 0 {
		return dbSize
	}
	_, n := w.index.mxCommitFrame.LoadPos()
	return n
}

// synthHdr is the header of a snapshot in the in-process and in-memory
// modes, which keep no WAL-index header: the frame ceiling, the database size
// at that commit, and the restart count (iChange, unused otherwise), no salts
// (WalIndexHdr.synthesized).
func (wi *walIndex) synthHdr(mxFrame, nPage uint32) WalIndexHdr {
	return WalIndexHdr{isInit: 1, mxFrame: mxFrame, nPage: nPage, iChange: wi.restarts.Load()}
}

// get returns the frame containing the latest version of pgno within
// [minFrame, maxFrame], or 0 if not in WAL. maxFrame is the snapshot's
// visibility ceiling; minFrame is the snapshot's checkpoint-frontier floor
// (frames below it were already backfilled to the DB file). Both come from
// the caller's snapshot — readers thread the beginRead-captured value,
// writers pass liveMinFrame(). Matches SQLite walFindFrame (wal.c:3554-3582)
// with pWal->minFrame supplied by walTryBeginRead.
// DRIFT: WAL hash-probe full-chain (nCollide) CORRUPT signal dropped in get/shmHashGet See docs/btree/NOTES.md#drift-93-wal-hash-probe-full-chain-corruption-signal-dropped
// DRIFT: in-process WAL lookup via Go map (O(1)) vs SQLite hash scan; cross-process still uses SHM See docs/btree/NOTES.md#old-drift-pagemap-same-process-lookup
func (wi *walIndex) get(pgno, maxFrame, minFrame uint32) (uint32, error) {
	if minFrame > maxFrame {
		return 0, nil // an empty window, see shmHashGet
	}
	if wi.inProcess {
		// In-process: no SHM to consult; pageMap is the sole source of truth.
		wi.mu.RLock()
		frames := wi.pageMap[pgno]
		wi.mu.RUnlock()
		for i := len(frames) - 1; i >= 0; i-- {
			if frames[i] <= maxFrame && frames[i] >= minFrame {
				return frames[i], nil
			}
		}
		return 0, nil
	}
	// Multi-process: SHM hash tables are the sole source of truth, matching
	// SQLite's walFindFrame (wal.c:3554-3582).
	return wi.shmHashGet(pgno, maxFrame, minFrame)
}

// getLatest returns the latest WAL frame for pgno, or 0 if the page is not
// in the WAL. Used to detect whether a cached page may have been updated
// beyond a reader's snapshot. The caller compares the result against its
// walMaxFrame (which is bounded by mxCommitFrame from beginRead) to decide
// whether the cached page is still valid.
//
// In multi-process mode this consults SHM hash exclusively (the SQLite-
// aligned source of truth per walFindFrame). In in-process mode it walks
// pageMap — there is no SHM to query in that mode.
// DRIFT: getLatest reads one shared pageMap; spill frames (>walMaxFrame) cause transient reader cache miss See docs/btree/NOTES.md#old-drift-shared-pagemap-transient-cache-miss
func (wi *walIndex) getLatest(pgno uint32) (uint32, error) {
	if wi.inProcess {
		wi.mu.RLock()
		frames := wi.pageMap[pgno]
		wi.mu.RUnlock()
		if len(frames) > 0 {
			return frames[len(frames)-1], nil
		}
		return 0, nil
	}
	// Multi-process: SHM hash only. Use mxCommitFrame as upper bound so
	// cross-process readers never observe uncommitted spill frames (readers
	// gate on hdr.mxFrame / mxCommitFrame, not raw hash entries).
	minFrame := wi.shmNBackfill() + 1
	return wi.shmHashGet(pgno, wi.mxCommitFrame.LoadLocal(), minFrame)
}

// reset clears the WAL index when the log is started over.
// readMarksLocked tells shmPublishReadMarks whether the caller already holds
// exclusive locks on reader slots 1-4 (a TRUNCATE checkpoint, a writer's restart)
// or the marks must be published under per-slot try-locks (recovery/open).
// DRIFT: reset() clobbers aReadMark[0]/[1] to NOT_USED See docs/btree/NOTES.md#drift-99-wal-restart-read-mark-reset-diverges-from-walrestarthdr
func (wi *walIndex) reset(readMarksLocked bool) {
	wi.mu.Lock()
	clear(wi.pageMap)
	wi.mu.Unlock()
	// The restart count is a seqlock around the frame numbers: odd while
	// they are being zeroed, even once they are. A read begin reads it
	// before the frame numbers and retries while it is odd or once it has
	// moved by the time it holds its slot (tryBeginReadInProcessHdr), so no
	// begin pairs one generation's frame numbers with another's count —
	// nor keys the file at this generation's end as the generation's start
	// snapshot, which a begin inside the zeroing would do.
	wi.restarts.Add(1)
	wi.maxFrame.Store(0)
	wi.mxCommitFrame.Store(0)
	wi.nBackfill.Store(0)
	if testResetMidHook != nil {
		testResetMidHook()
	}
	wi.restarts.Add(1)
	wi.nBackfillAttempted.Store(0)
	for i := range wi.aReadMark {
		wi.aReadMark[i].Store(readMarkNotUsed)
	}
	// The hash tables are left as they are, as walRestartHdr leaves them
	// (wal.c:2146-2160): the next log zeroes each segment when it writes
	// its first entry there (shmHashWrite), and until then no lookup
	// reaches an entry, every lookup being bounded by its snapshot's frames.
	// A reset that dies before its header is published therefore leaves
	// the old header over the index it describes.
	wi.shmWriteNBackfill(0)
	wi.shmWriteNBackfillAttempted(0)
	// Best-effort here: with readMarksLocked no locking is performed (no error
	// possible), and the fresh-init open paths follow the SHM layer's existing
	// no-op-on-failure convention. recoverLocked's own publish propagates.
	_ = wi.shmPublishReadMarks(readMarksLocked)
}

// writeHeader writes the WAL index header to region 0 of the shm.
// Matches SQLite's walIndexWriteHdr():
//   - Computes aCksum over the header fields
//   - Writes copy 2 first (offset 48)
//   - Issues a memory barrier (walShmBarrier)
//   - Writes copy 1 (offset 0)
//
// The dual-copy + barrier design allows readers to detect torn writes
// by comparing both copies.
//
// The header's iChange is left as it is: callers that make a header of their
// own go through wal.publishHeader, which sets it.
func (wi *walIndex) writeHeader(maxFrame, maxPage, nBackfill uint32, frameCksum, salt [2]uint32) error {
	region, err := wi.prepareHeader(wi.hdr.iChange, maxFrame, maxPage, frameCksum, salt)
	if err != nil {
		return err
	}
	wi.storeHeader(region)
	return nil
}

// prepareHeader is the first half of writeHeader: it maps region 0 and fills
// wi.hdr, checksum included. Nothing is written to shared memory.
func (wi *walIndex) prepareHeader(iChange, maxFrame, maxPage uint32, frameCksum, salt [2]uint32) ([]byte, error) {
	region, err := wi.shm.region(0, true)
	if err != nil {
		return nil, err
	}

	// Populate the header struct.
	// DRIFT: pass explicit values vs SQLite copying pWal->hdr (separate structs). See docs/btree/NOTES.md#old-drift-multiprocess-wal-structural-drift
	wi.hdr.isInit = 1
	wi.hdr.iVersion = walVersion
	wi.hdr.szPage = wi.szPage
	wi.hdr.mxFrame = maxFrame
	wi.hdr.nPage = maxPage
	wi.hdr.iChange = iChange
	wi.hdr.aFrameCksum = frameCksum
	wi.hdr.aSalt = salt

	// Compute the header checksum over bytes 0..39 (all fields except aCksum)
	wi.hdr.computeCksum()
	return region, nil
}

// storeHeader is the second half of writeHeader: it writes wi.hdr, as
// prepareHeader left it, to both header copies in region.
func (wi *walIndex) storeHeader(region []byte) {
	// Serialize header to a buffer
	var buf [walIndexHdrSize]byte
	wi.hdr.serialize(buf[:])

	// Barrier before publishing the header: ensures all prior SHM hash-slot
	// writes (shmHashWrite / flushPendingShmFrames) are visible to peer
	// processes before they observe the new mxFrame in the header. Without
	// this fence, on weakly-ordered arches a reader can see the new header
	// but stale hash slots → shmHashGet returns 0 for an indexed page.
	// Matches SQLite's per-slot AtomicStore semantics in walIndexAppend
	// (wal.c:1341) + the walIndexWriteHdr ordering contract.
	if !wi.inProcess {
		walShmBarrier()
	}

	// Write copy 2 first (offset walIndexHdrSize = 48), then barrier, then
	// copy 1. Matches SQLite's walIndexWriteHdr (wal.c:942-954) which uses
	// a plain memcpy per copy under WAL_WRITE_LOCK: the dual-copy + memcmp
	// in readers + the aCksum covered by writers both guard against torn
	// reads. Per-word atomic stores are unnecessary here (the writer holds
	// an exclusive lock) and subtly wrong — a reader's atomic load could
	// observe mixed-version u32s whose checksum happens to match both
	// generations at the interleave.
	copy(region[walIndexHdrSize:walIndexHdrSize*2], buf[:])

	// Memory barrier between the two copies (7.2 + 7.5).
	// For mmap'd shared memory, this ensures that the second copy is fully
	// visible to other processes before we start writing the first copy.
	if !wi.inProcess {
		walShmBarrier()
	}
	if testPublishHeaderHook != nil {
		testPublishHeaderHook("between")
	}

	copy(region[0:walIndexHdrSize], buf[:])
}

// walIndexSzPage encodes a page size for the wal-index header's szPage:
// 65536 is stored as 1 (`(u16)((szPage&0xff00) | (szPage>>16))`,
// wal.c:1513, 4240).
func walIndexSzPage(pageSize uint32) uint16 {
	return uint16(pageSize&0xff00 | pageSize>>16)
}

// walIndexPageSize decodes a wal-index header's szPage
// (`(pWal->hdr.szPage&0xfe00) + ((pWal->hdr.szPage&0x0001)<<16)`,
// wal.c:2627). Zero: the header names no page size.
func walIndexPageSize(szPage uint16) uint32 {
	return uint32(szPage&0xfe00) + uint32(szPage&0x0001)<<16
}

// readHeader reads and validates the WAL index header from SHM region 0.
// It compares both copies of the header to detect torn writes (7.3).
// Returns the header and true if valid, or a zero header and false if
// the header is corrupt or the two copies don't match.
// DRIFT: the wal-index szPage is published and checked against the pager's page size, never used as the log's page size See docs/btree/NOTES.md#drift-90-wal-index-szpage-field-not-encoded-or-decoded
func (wi *walIndex) readHeader() (WalIndexHdr, bool) {
	hdr, state := wi.readHeaderState()
	return hdr, state == walHdrValid
}

// walHdrState is what a read of the wal-index header found.
type walHdrState int

const (
	// walHdrValid: both copies agree, checksum, and carry this build's
	// wal-index version.
	walHdrValid walHdrState = iota
	// walHdrTorn: the copies disagree, are uninitialized, or fail the
	// checksum (walIndexTryHdr returning non-zero, wal.c:2613-2622). A
	// writer is between its two copies, or the header needs recovery.
	walHdrTorn
	// walHdrBadVersion: a consistent, checksummed header of another
	// wal-index version. Not damage and never rebuilt: SQLite returns
	// SQLITE_CANTOPEN for it without running recovery (wal.c:2740-2741).
	walHdrBadVersion
)

// readHeaderState is readHeader that tells a torn header from one written
// with an incompatible wal-index version.
func (wi *walIndex) readHeaderState() (WalIndexHdr, walHdrState) {
	region, err := wi.shm.region(0, false)
	if err != nil {
		return WalIndexHdr{}, walHdrTorn
	}
	return wi.readHeaderStateIn(region)
}

// readHeaderStateIn is readHeaderState on the region 0 the caller mapped
// (walIndexTryHdr on walIndexReadHdr's page0). A nil region is no header.
func (wi *walIndex) readHeaderStateIn(region []byte) (WalIndexHdr, walHdrState) {
	if len(region) < walIndexHdrSize*2 {
		return WalIndexHdr{}, walHdrTorn
	}
	// Read copy 1 (offset 0). Plain copy under readHeader's dual-copy +
	// memcmp protocol, matching walIndexTryHdr (wal.c:2570-2620). The
	// subsequent memcmp against copy 2 is the torn-read detector; per-word
	// atomic loads add no safety and defeat the design.
	var hdr1 WalIndexHdr
	var buf1 [walIndexHdrSize]byte
	copy(buf1[:], region[0:walIndexHdrSize])
	hdr1.deserialize(buf1[:])

	// Memory barrier before reading copy 2
	if !wi.inProcess {
		walShmBarrier()
	}

	// Read copy 2 (offset walIndexHdrSize = 48)
	var hdr2 WalIndexHdr
	var buf2 [walIndexHdrSize]byte
	copy(buf2[:], region[walIndexHdrSize:walIndexHdrSize*2])
	hdr2.deserialize(buf2[:])

	// Both copies must match
	hdr1.serialize(buf1[:])
	hdr2.serialize(buf2[:])
	if buf1 != buf2 {
		return WalIndexHdr{}, walHdrTorn
	}

	// Verify isInit flag
	if hdr1.isInit != 1 {
		return WalIndexHdr{}, walHdrTorn
	}

	// Verify checksum: recompute aCksum over bytes 0..39 and compare
	saved := hdr1.aCksum
	hdr1.computeCksum()
	if hdr1.aCksum != saved {
		return WalIndexHdr{}, walHdrTorn
	}

	// Reject a SHM wal-index header written with an incompatible/future
	// format version. Matches SQLite's walIndexReadHdr gate
	// (wal.c:2740-2741: iVersion != WALINDEX_MAX_VERSION -> SQLITE_CANTOPEN).
	// any-store uses its own walVersion (1000000) instead of 3007000.
	if hdr1.iVersion != walVersion {
		return WalIndexHdr{}, walHdrBadVersion
	}

	return hdr1, walHdrValid
}

// walShmBarrier issues a full memory barrier for cross-process mmap'd memory.
// On x86/amd64, stores are already ordered (TSO), but we need a compiler barrier
// to prevent the Go compiler from reordering. On ARM64, we need a full fence.
// This matches SQLite's walShmBarrier() / sqlite3OsShmBarrier().
func walShmBarrier() {
	// atomic.SwapUint32 on a dummy variable acts as both a compiler barrier
	// and a full bidirectional memory fence. Unlike atomic.StoreUint32 (which
	// lowers to a one-way store-release STLRW on ARM64), the atomic
	// read-modify-write lowers to SWPALW (or LDAXRW+STLXRW on pre-LSE) on ARM64
	// and XCHGL (implicit LOCK prefix) on amd64, both providing the full
	// LoadLoad+LoadStore+StoreLoad+StoreStore ordering SQLite requires. This is
	// the sole mechanism providing cross-process publish ordering, matching
	// SQLite's sqlite3MemoryBarrier (mutex_unix.c:98-104) = pure
	// __sync_synchronize() (= DMB ISH on ARM64), which performs no scheduler
	// yield. SQLite's redundant unixEnterMutex/unixLeaveMutex fallback is only
	// needed when sqlite3MemoryBarrier() compiles to a no-op; Go's atomic RMW
	// never degrades to a no-op, so the fallback is intentionally dropped.
	var dummy uint32
	atomic.SwapUint32(&dummy, 0)
}

// lock acquires a shm lock.
func (wi *walIndex) lock(slot int, lockType int) error {
	return wi.shm.lock(slot, lockType)
}

// unlock releases a shm lock.
func (wi *walIndex) unlock(slot int, lockType int) error {
	return wi.shm.unlock(slot, lockType)
}

// close closes the shm. If isLastClient is true the backing shm file is unlinked.
func (wi *walIndex) close(isLastClient bool) error {
	if wi.shm != nil {
		return wi.shm.close(isLastClient)
	}
	return nil
}

// --- SHM hash table operations ---
//
// The WAL index hash tables reside in shm regions, enabling multi-process
// readers to find page->frame mappings without scanning the WAL file.
//
// Layout per region:
//
//	Region 0: [header 136B][aPgno 4062x4B][aHash 8192x2B] = 32768 bytes
//	Region i: [aPgno 4096x4B][aHash 8192x2B] = 32768 bytes
//
// aPgno[idx] stores the page number for frame (iZero + idx + 1) as a native uint32.
// aHash is a linear-probing table of native uint16 slots: hash(pgno) -> (idx+1), where 0 = empty.

// htFrameSegIdx returns the segment (region) index and entry index for a frame number.
func htFrameSegIdx(frame uint32) (seg int, idx int) {
	if frame <= htNPageOne {
		return 0, int(frame) - 1
	}
	f := int(frame) - htNPageOne - 1
	return 1 + f/htNPage, f % htNPage
}

// htPgnoOffset returns the byte offset of aPgno[idx] within the segment's region.
func htPgnoOffset(seg, idx int) int {
	if seg == 0 {
		return htPgnoOff0 + idx*4
	}
	return idx * 4
}

// htSegmentInfo returns the aPgno base offset, entry count, and iZero for a segment.
// iZero is the frame number that maps to aPgno[0] minus 1 (so frame = iZero + idx + 1).
// DRIFT: htSegmentInfo adds nEntry bound replacing C's index mask in hash lookup See docs/btree/NOTES.md#drift-94-htsegmentinfo-adds-nentry-bound-replacing-c-mask
func htSegmentInfo(seg int) (pgnoBase int, nEntry int, iZero uint32) {
	if seg == 0 {
		return htPgnoOff0, int(htNPageOne), 0
	}
	return 0, htNPage, uint32(htNPageOne + (seg-1)*htNPage)
}

// shmHashWrite records a page->frame mapping in the shm hash table.
// Matches SQLite's walIndexAppend (wal.c:1295-1338): writes aPgno[idx],
// barriers, then publishes the aHash[h] slot. Protected by WAL_WRITE_LOCK
// (any-store's lockWrite) so linear probing does not race another writer.
// The write ordering + barrier guarantees cross-process readers either see
// a fully-populated entry or none at all.
//
// Returns ErrCorrupt when the linear-probe insert cannot find a free hash
// slot within the bounded number of collisions C permits (wal.c:1333-1336
// `nCollide = idx; ... if((nCollide--)==0) return SQLITE_CORRUPT_BKPT;`). A
// full/cyclic chain is provably corrupt because a valid segment holds at
// most `idx` live entries, so any chain longer than that cannot terminate on
// a genuine empty slot. Surfacing ErrCorrupt lets the caller abort the
// commit (writeFrames/writeFramesMem return the error, skipping the
// mxFrame/mxCommitFrame advance) exactly as C stops walFrames' loop and
// skips walIndexWriteHdr (wal.c:4229-4257) — instead of silently writing
// aPgno[idx] with no reachable aHash slot (a committed-but-unindexed frame
// that later reads as missing/stale).
//
// DRIFT (intentional, write-ordering): C writes aPgno[idx] only AFTER the
// probe finds a free slot (wal.c:1337 is past the loop at 1334-1336); Go
// writes aPgno[idx] BEFORE probing (so the release barrier can order it
// ahead of the aHash publish). On the corrupt path Go has therefore already
// stored aPgno[idx]. That is harmless: the transaction aborts and the frame
// is never published via mxFrame/mxCommitFrame, so no reader can reach it,
// and shmCleanupFromFrame scrubs the slot on rollback.
//
// mxFrame is the last frame whose entry is this log's: the entries of the
// frames above it are not, whatever the hash table says about them. For the
// first frame of a batch it is the last frame of the log before the batch,
// pWal->hdr.mxFrame in walIndexAppend; for the following ones the frame
// indexed just before (setBatch), where C keeps pWal->hdr.mxFrame for the
// whole batch.
func (wi *walIndex) shmHashWrite(pgno, frame, mxFrame uint32) error {
	seg, idx := htFrameSegIdx(frame)

	region, err := wi.shm.region(seg, true)
	if err != nil {
		return err
	}

	// Lazily zero the segment's aPgno+aHash area when writing its FIRST
	// entry, matching SQLite walIndexAppend (wal.c:1315-1319
	// `if( idx==1 ){ ... memset((void*)sLoc.aPgno, 0, nByte); }`). A WAL reset
	// clears no segment (walIndex.reset), so every segment still holds the
	// entries of the prior generation when this one reaches it, and those
	// occupied slots would overflow the bounded probe below (observed as ErrCorrupt on commit at
	// frame 131039, the first frame of segment 32, after a reset of a
	// ~140k-frame WAL). aHash is the tail of the region, so clearing from
	// aPgno[0] to the region end covers both arrays in every segment.
	if idx == 0 {
		pgnoBase, _, _ := htSegmentInfo(seg)
		clear(region[pgnoBase:])
	}

	// A frame slot that is already set is left over from a writer that died
	// inside a transaction, after it had written dirty pages to the WAL to
	// free memory: nothing rolled its frames back, so their entries are still
	// in the hash table, above the log's last frame. They are removed before
	// the new entry goes in (wal.c:1327-1330 `if( sLoc.aPgno[idx-1] ){
	// walCleanupHash(pWal); }`). Left in place they sit in their pages' probe
	// chains ahead of the entries appended now: enough of them overflow the
	// bounded probe below (a false ErrCorrupt), and a later rollback that
	// zeroes one of them (shmCleanupFromFrame) cuts the chain in front of a
	// committed entry, which shmHashGet then no longer finds.
	pgnoOff := htPgnoOffset(seg, idx)
	if atomic.LoadUint32((*uint32)(unsafe.Pointer(&region[pgnoOff]))) != 0 {
		if err := wi.shmCleanupHash(mxFrame, seg, region); err != nil {
			return err
		}
	}

	// Write pgno to aPgno[idx] first (SQLite wal.c:1337). u32-aligned.
	atomic.StoreUint32((*uint32)(unsafe.Pointer(&region[pgnoOff])), pgno)

	// Release barrier between aPgno and the hash slot publish, matching
	// the implicit release on SQLite's AtomicStore(aHash, idx) at wal.c:1338.
	if !wi.inProcess {
		walShmBarrier()
	}

	// Insert into hash table (linear probing). aHash entries are u16,
	// published with htSlotStore (C: AtomicStore, wal.c:1338): writes are
	// serialized under lockWrite, readers probe meanwhile, and the preceding
	// barrier ordered aPgno before the slot.
	//
	// Bound the probe like C's walIndexAppend (wal.c:1333-1336). C uses
	// `nCollide = idx` where its idx is 1-based (`iFrame - sLoc.iZero`); Go's
	// idx (from htFrameSegIdx) is 0-based, so C's `nCollide = idx` equals
	// Go's `idx + 1`. Decrement BEFORE advancing h on each occupied slot so a
	// full/cyclic chain returns ErrCorrupt instead of falling out of the
	// `for range htNSlot` loop with aPgno written but no reachable aHash slot.
	nCollide := idx + 1
	h := int(pgno*htHash1) & (htNSlot - 1)
	for range htNSlot {
		if htSlotLoad(region, h) == 0 {
			htSlotStore(region, h, uint16(idx+1))
			return nil
		}
		if nCollide--; nCollide < 0 {
			if debugTrace {
				trace("shmHashWrite: CORRUPT full chain pgno=%d frame=%d seg=%d idx=%d", pgno, frame, seg, idx)
			}
			return ErrCorrupt
		}
		h = (h + 1) & (htNSlot - 1)
	}
	return nil
}

// shmCleanupHash is walCleanupHash (wal.c:1233-1288) as walIndexAppend calls
// it: it removes from the hash table that holds frame mxFrame every entry of
// a frame above mxFrame. With no frame in the log there is nothing to keep
// and nothing is done (`if( pWal->hdr.mxFrame==0 ) return;`, wal.c:1244): the
// first frame of a segment has zeroed the segment already. seg and region are
// the segment being appended to, which is mxFrame's segment whenever a slot
// in it is found set (an append into a later segment starts at its first
// entry, which zeroes it); any other segment is mapped here, as walHashGet
// does (wal.c:1252).
func (wi *walIndex) shmCleanupHash(mxFrame uint32, seg int, region []byte) error {
	if mxFrame == 0 {
		return nil
	}
	mxSeg, _ := htFrameSegIdx(mxFrame)
	if mxSeg != seg {
		var err error
		if region, err = wi.shm.region(mxSeg, true); err != nil {
			return err
		}
	}
	shmCleanupHashSegment(region, mxSeg, mxFrame)
	return nil
}

// shmHashGet looks up the latest frame for pgno from shm hash tables.
// Returns 0 if not found. Only frames <= maxFrame are considered.
// This is the cross-process read path; same-process readers use the Go map.
// shmHashGet searches SHM hash tables for the latest frame of pgno within
// [minFrame, maxFrame]. This is the cross-process fallback when pageMap
// doesn't contain the page — another process may have written WAL frames.
//
// Matches SQLite's walFindFrame (wal.c:3519-3618): only scan hash segments
// that could contain frames in [minFrame, maxFrame], searching backwards
// from the newest segment. This avoids scanning already-checkpointed
// segments, which is critical for performance on large WALs.
// Returns ErrCorrupt when a probe chain walks past nCollide occupied slots
// without hitting an empty slot, mirroring walFindFrame's bounded probe
// (wal.c:3580 `nCollide = HASHTABLE_NSLOT`, wal.c:3589-3592
// `if((nCollide--)==0){ *piRead = 0; return SQLITE_CORRUPT_BKPT; }`). nCollide
// is reset per segment (C resets inside the iHash loop, wal.c:3580) so a
// multi-segment scan bounds each hash table independently, not cumulatively.
// An empty slot mid-chain is a genuine miss (returns 0, nil) and lets the
// caller legitimately read the page from the DB file; only an over-probed
// non-empty chain is corruption — the read FAILS instead of silently
// returning 0 and reading a pre-commit page from the DB file (a stale read
// that would mask the corruption). A segment that cannot be mapped fails the
// lookup with the mapping error, for the same reason.
func (wi *walIndex) shmHashGet(pgno, maxFrame, minFrame uint32) (uint32, error) {
	// No frame, or an empty window: a snapshot that is entirely in the
	// database file (a reader on slot 0 has minFrame == maxFrame+1). No
	// segment is mapped or read for it, as walFindFrame returns before its
	// loop (wal.c:3538-3541 `if( iLast==0 || (pWal->readLock==0 &&
	// pWal->bShmUnreliable==0) ){ *piRead = 0; return SQLITE_OK; }`): a
	// segment it cannot map is none of its business, and the hash tables of
	// a log that is being started over are read by nobody.
	if maxFrame == 0 || minFrame > maxFrame {
		return 0, nil
	}

	lastSeg, _ := htFrameSegIdx(maxFrame)
	// Skip the segments before minFrame's (wal.c:3568 `iMinHash =
	// walFramePage(pWal->minFrame);`).
	minSeg, _ := htFrameSegIdx(minFrame)

	for seg := lastSeg; seg >= minSeg; seg-- {
		// A segment this process has not mapped yet is mapped on demand: a
		// peer writer may have extended the wal-index with a segment that
		// holds frames <= maxFrame. walFindFrame always goes through
		// walHashGet → walIndexPage → sqlite3OsShmMap; it never skips a
		// segment.
		//
		// A segment that cannot be mapped fails the lookup, as walFindFrame
		// returns walHashGet's error (wal.c:3576-3579 `rc = walHashGet(pWal,
		// iHash, &sLoc); if( rc!=SQLITE_OK ){ return rc; }`). Going on to
		// the older segments, or reporting the page as not in the WAL, would
		// hand the caller the page from before a commit.
		region, err := wi.lookupSegment(seg)
		if err != nil {
			return 0, err
		}

		pgnoBase, nEntry, iZero := htSegmentInfo(seg)
		h := int(pgno*htHash1) & (htNSlot - 1)

		// Per-segment probe bound, matching C's `nCollide = HASHTABLE_NSLOT`
		// reset inside the iHash loop (wal.c:3580). htNSlot == HASHTABLE_NSLOT.
		nCollide := htNSlot
		var bestFrame uint32
		for range htNSlot {
			entry := htSlotLoad(region, h)
			if entry == 0 {
				break // end of probe chain (genuine miss)
			}
			// The frame is tested against the snapshot's bounds before
			// its page number is read, in C's order (wal.c:3585 `if(
			// iFrame<=iLast && iFrame>=pWal->minFrame &&
			// sLoc.aPgno[iH-1]==pgno )`): the entries above maxFrame are
			// the writer's to change (an append in progress, a rollback,
			// the removal of a dead writer's entries), and their page
			// numbers are not read at all. Those of the window were
			// written before the snapshot was published and do not
			// change while it is in use, so they are read plainly, as C
			// reads them.
			frame := iZero + uint32(entry)
			if frame <= maxFrame && frame >= minFrame && int(entry) <= nEntry &&
				binary.NativeEndian.Uint32(region[pgnoBase+(int(entry)-1)*4:]) == pgno &&
				frame > bestFrame {
				bestFrame = frame
			}
			// Bound the probe AFTER the match check, like C (wal.c:3589-3592):
			// walking past nCollide occupied slots = full/corrupt chain.
			if nCollide--; nCollide == 0 {
				if debugTrace {
					trace("shmHashGet: CORRUPT over-probed chain pgno=%d seg=%d maxFrame=%d minFrame=%d", pgno, seg, maxFrame, minFrame)
				}
				return 0, ErrCorrupt
			}
			h = (h + 1) & (htNSlot - 1)
		}

		if bestFrame > 0 {
			return bestFrame, nil
		}
	}

	return 0, nil
}

// lookupSegment returns the wal-index segment for a lookup, mapping it on
// first use (walHashGet -> walIndexPage). A lookup never extends the
// wal-index file: the segment of a frame in the caller's window was created
// by the writer of that frame before it published it, so one that is not in
// the file is damage, and a freshly allocated segment of zeros would answer
// "not in the WAL" for every page. A reader's walIndexPage passes
// pWal->writeLock as the extend flag (wal.c:784-786), unixShmMap leaves a
// region past the end of the file unmapped for it (os_unix.c:5163-5164
// `if( !bExtend ){ goto shmpage_out; }`), and walHashGet makes the missing
// page an error (wal.c:1185-1187): region(seg, false) is that call, and its
// error for a segment the file does not hold is errShmSegmentMissing.
//
// The heap shms have no file and no other process: their segments are this
// process's own, allocated on first use whoever asks (walIndexPageRealloc in
// heap-memory mode, wal.c:780-782).
// DRIFT: a writer's lookup does not extend the wal-index file either, where walIndexPageRealloc passes pWal->writeLock as the extend flag (wal.c:784-786); a segment missing from the file fails a writer's lookup too. See docs/btree/NOTES.md#drift-92-shmhashget-skips-segment-on-map-io-error
func (wi *walIndex) lookupSegment(seg int) ([]byte, error) {
	region, err := wi.shm.region(seg, false)
	if err != nil {
		if _, hasFile := wi.shm.(shmFile); !hasFile {
			region, err = wi.shm.region(seg, true)
		}
		if err != nil {
			return nil, fmt.Errorf("btree: wal-index segment %d: %w", seg, err)
		}
	}
	return region, nil
}

// shmLookupFileSize is the size a wal-index file must have for segment seg to
// be mapped without extending the file (a lookup's mapping, mmapShm.region
// without create): the end of the group of regionsPerMap segments that holds
// it, `nReqRegion = ((iRegion+nShmPerMap) / nShmPerMap) * nShmPerMap`
// (os_unix.c:5140).
func shmLookupFileSize(seg, regionsPerMap int) int64 {
	return int64((seg+regionsPerMap)/regionsPerMap*regionsPerMap) * shmRegionSize
}

// errShmSegmentMissing is region(seg, false)'s error for a segment that is
// not in the wal-index file, and so the failure of a lookup that needs it.
var errShmSegmentMissing = errors.New("btree: wal-index segment missing")

// htSlotWord returns the 32-bit word that holds hash slot h and the slot's
// bit offset in it. Go has no 16-bit atomics, so the slots, which are
// 16-bit, are loaded and stored through the aligned word that holds two of
// them (aHash starts at a multiple of 4 in a region whose start is aligned).
// The even slot is first in memory, so it occupies the high half of a
// big-endian word and the low half of a little-endian word.
func htSlotWord(region []byte, h int) (*uint32, uint) {
	half := h & 1
	if cpu.IsBigEndian {
		half = 1 - half
	}
	return (*uint32)(unsafe.Pointer(&region[htHashArrayOff+(h&^1)*2])), uint(half) * 16
}

// htSlotLoad reads hash slot h, as walFindFrame does with AtomicLoad
// (wal.c:3583): a reader probes the table while the writer appends to it.
func htSlotLoad(region []byte, h int) uint16 {
	p, shift := htSlotWord(region, h)
	return uint16(atomic.LoadUint32(p) >> shift)
}

// htSlotStore writes hash slot h, as walIndexAppend does with AtomicStore
// (wal.c:1338). The caller holds the write lock: no one else stores into the
// table, so rewriting the neighbouring slot with the value just loaded
// changes nothing a reader can see.
func htSlotStore(region []byte, h int, v uint16) {
	p, shift := htSlotWord(region, h)
	w := atomic.LoadUint32(p)
	atomic.StoreUint32(p, w&^(0xffff<<shift)|uint32(v)<<shift)
}

// There is deliberately NO bulk WalCkptInfo writer: a bulk store of
// aReadMark[0..4] from process-local mirrors violates wal.c:367-370
// ("aReadMark[K] may only be changed by a thread holding an exclusive lock on
// WAL_READ_LOCK(K)") — it would overwrite a live cross-process reader's mark
// and let a later checkpoint backfill past its pinned snapshot. Counters are
// published individually (shmWriteNBackfill / shmWriteNBackfillAttempted) and
// the marks via shmPublishReadMarks.

// shmWriteNBackfill publishes n as nBackfill, alone, to shm region 0. Matches
// SQLite's AtomicStore(&pInfo->nBackfill, mxSafeFrame) (wal.c:2331): the
// counter is published as a single word, never as part of a bulk WalCkptInfo
// copy that would also rewrite aReadMark[] slots this process holds no locks
// on. n is the caller's own value, as SQLite's is a local of walCheckpoint,
// never the process-local copy: a write begin beside a PASSIVE checkpoint
// puts the count from before this store back there (shmReadCkptInfo).
func (wi *walIndex) shmWriteNBackfill(n uint32) {
	region, err := wi.shm.region(0, true)
	if err != nil {
		return
	}
	atomic.StoreUint32((*uint32)(unsafe.Pointer(&region[htCkptOff])), n)
}

// shmWriteNBackfillAttempted publishes n as nBackfillAttempted, alone, to shm
// region 0 (wal.c:2268 analog; see shmWriteNBackfill).
func (wi *walIndex) shmWriteNBackfillAttempted(n uint32) {
	region, err := wi.shm.region(0, true)
	if err != nil {
		return
	}
	atomic.StoreUint32((*uint32)(unsafe.Pointer(&region[htNBackfillAttemptedOff])), n)
}

// shmPublishReadMarks publishes this process's aReadMark[0..4] into SHM,
// honoring wal.c:367-370's invariant that aReadMark[K] is written only while
// holding WAL_READ_LOCK(K) exclusive:
//
//   - readMarksLocked=true: the caller already holds slots 1-4 exclusive —
//     a TRUNCATE checkpoint (waitReadersAndTruncate) or a writer's restart
//     (restartLogLocked), matching walRestartHdr's callers (wal.c:2361,
//     wal.c:3876) — so the marks are written directly.
//   - readMarksLocked=false (recovery/open paths): each slot is try-locked
//     exclusively first, and a BUSY slot — a live peer reader — is left
//     untouched, matching walIndexRecover (wal.c:1573-1588). Overwriting a
//     live reader's mark would make a later checkpoint treat its slot as
//     unused and backfill past the reader's pinned snapshot.
//
// Slot 0 is the fixed zero-frame sentinel and never pins a WAL frame; C
// writes aReadMark[0] without a slot lock in both contexts (wal.c:1575,
// wal.c:2157), mirrored here.
//
// A non-BUSY lock failure is returned immediately (marks written so far stay),
// matching walIndexRecover's `goto recovery_error` (wal.c:1586-1587): only a
// live reader's BUSY is a reason to leave a slot alone; an I/O-class lock
// error must fail the surrounding recovery, not silently leave stale marks.
func (wi *walIndex) shmPublishReadMarks(readMarksLocked bool) error {
	wi.shmWriteReadMark(0, wi.aReadMark[0].Load())
	for i := 1; i < len(wi.aReadMark); i++ {
		if !readMarksLocked {
			if err := wi.lock(lockRead0+i, lockExclusive); err != nil {
				if err == ErrBusy {
					continue // live reader holds the slot: leave its mark in place
				}
				return err
			}
		}
		wi.shmWriteReadMark(i, wi.aReadMark[i].Load())
		if !readMarksLocked {
			_ = wi.unlock(lockRead0+i, lockExclusive)
		}
	}
	return nil
}

// shmReadCkptInfo reads checkpoint info (nBackfill, aReadMark, nBackfillAttempted)
// from shm region 0 into process-local atomics.
//
// WARNING: This function bulk-copies SHM values into shared process-local atomics.
// It must NOT be called from concurrent reader goroutines — multiple goroutines
// calling this concurrently will clobber each other's values, causing stale
// snapshot reads. Use shmNBackfill/shmReadMark for per-call SHM reads instead.
// Outside the tests only a write begin calls it, under the write lock. A PASSIVE
// checkpoint of this process may run beside it, so the counters it stores can be
// older than that checkpoint's, which publishes its own values (shmWriteNBackfill).
func (wi *walIndex) shmReadCkptInfo() {
	region, err := wi.shm.region(0, false)
	if err != nil {
		return
	}
	wi.nBackfill.Store(atomic.LoadUint32((*uint32)(unsafe.Pointer(&region[htCkptOff]))))
	for i := range 5 {
		wi.aReadMark[i].Store(atomic.LoadUint32((*uint32)(unsafe.Pointer(&region[htReadMarkOff+i*4]))))
	}
	// Read nBackfillAttempted at offset 128 (issue 7.7)
	wi.nBackfillAttempted.Store(atomic.LoadUint32((*uint32)(unsafe.Pointer(&region[htNBackfillAttemptedOff]))))
}

// shmNBackfill reads nBackfill directly from SHM region 0 without updating
// process-local atomics. Matches SQLite's AtomicLoad(&pInfo->nBackfill) pattern
// where nBackfill is always read from shared memory, not from a per-connection copy.
func (wi *walIndex) shmNBackfill() uint32 {
	region, err := wi.shm.region(0, false)
	if err != nil {
		return 0
	}
	return atomic.LoadUint32((*uint32)(unsafe.Pointer(&region[htCkptOff])))
}

// shmReadMark reads a single aReadMark[i] directly from SHM region 0 without
// updating process-local atomics. Matches SQLite's AtomicLoad(pInfo->aReadMark+i).
func (wi *walIndex) shmReadMark(i int) uint32 {
	region, err := wi.shm.region(0, false)
	if err != nil {
		return readMarkNotUsed
	}
	return atomic.LoadUint32((*uint32)(unsafe.Pointer(&region[htReadMarkOff+i*4])))
}

// shmWriteReadMark writes a single aReadMark[i] directly to SHM region 0.
// Matches SQLite's AtomicStore(pInfo->aReadMark+i, mxFrame).
func (wi *walIndex) shmWriteReadMark(i int, val uint32) {
	region, err := wi.shm.region(0, false)
	if err != nil {
		return
	}
	atomic.StoreUint32((*uint32)(unsafe.Pointer(&region[htReadMarkOff+i*4])), val)
}

// wal manages the Write-Ahead Log.
type wal struct {
	// onPublish, when set, runs as a commit becomes visible to readers, with
	// the header they pin from then on (as DB.beginRead normalizes it). The
	// write lock is held.
	onPublish func(hdr WalIndexHdr)
	// onTruncate, when set, runs directly after a checkpoint has truncated the
	// database file to size bytes.
	onTruncate func(size int64)

	mu       sync.RWMutex // protects memFrames slice; readers use RLock, writer uses Lock
	file     fileHandle
	header   walHeader
	index    *walIndex
	path     string
	pageSize uint32
	nFrame   atomic.Uint32 // total frames written (atomic: read by readFrame, written by writeFrames)

	// Cumulative checksum state for appending frames
	cksum1 uint32
	cksum2 uint32

	// ckptBuf is a reusable page-sized buffer for reading WAL frames during
	// checkpoint backfill. Allocated lazily on first checkpoint. Matches
	// SQLite's use of pTmpSpace in walCheckpoint (wal.c:2285-2304), though
	// SQLite passes pTmpSpace from the pager rather than storing it on the WAL.
	ckptBuf []byte

	// dirSync is set when open opens the WAL file, with the create flag, as
	// unixOpen sets UNIXFILE_DIRSYNC on every WAL it opens so
	// (os_unix.c:6569-6573, 6777; sqlite3WalOpen, wal.c:1719-1720): the
	// first sync of the file also syncs its directory (syncFile).
	dirSync dirSync

	// headerOnDisk is false when the WAL file is empty (0 bytes) and the
	// header has not yet been written to disk. The header is written lazily
	// on the first writeFrames call. This matches SQLite's behavior where
	// after a clean close the WAL file is empty/deleted and only recreated
	// when the first write transaction commits.
	headerOnDisk bool

	// inProcess uses heap-backed shm instead of mmap+fcntl (faster, single-process only)
	inProcess bool

	// noCommitSync skips fdatasync on WAL commit (like SQLite synchronous=normal)
	noCommitSync bool

	// inMemory keeps the entire WAL in memory with no WAL file
	inMemory bool

	// busyHandler is an optional callback invoked when lock acquisition fails.
	// If nil, lock failures return ErrBusy immediately (issue 1.7).
	busyHandler BusyHandler

	// forceBusySnapshotForTest makes beginWriteWithSnapshot fail with
	// ErrBusySnapshot on every attempt. Checked only under
	// -tags btreetesthooks (walTestHooks); compiles away otherwise.
	forceBusySnapshotForTest atomic.Bool

	// writerHdr is the writer's private copy of the SHM header, updated after
	// each successful commit (writeFrames) and after re-sync in beginWrite().
	// Used to detect external state changes: if the live SHM header differs from
	// writerHdr, another process committed or checkpointed since our last write.
	// SQLite stores this in pWal->hdr (shared with readers). We keep it separate
	// because our readers use per-connection pcache isolation and never share
	// pWal->hdr with the writer.
	writerHdr WalIndexHdr

	// chg is the change state: the newest wal-index header this process
	// produced or consumed, and the count of changes made elsewhere
	// (walchange.go). Nil in the heap-shm modes and until open is done.
	chg atomic.Pointer[walChange]

	// logGen counts the times this process started the log over
	// (restartHeaderStateLocked); genSeed1/2 are the checksums a frame chain
	// starts from in the current generation. Together they are what
	// SQLite's nCkpt is to a savepoint (wal.c:3814, 3829-3835): a position
	// saved in an earlier generation names frames that no longer exist, and
	// base maps it to the start of the current one. Atomic because
	// rollbackForClose reads them from the closing goroutine.
	logGen   atomic.Uint64
	genSeed1 atomic.Uint32
	genSeed2 atomic.Uint32

	// iReCksum is the earliest WAL frame overwritten by the current
	// write transaction via frame-reuse. Zero when no overwrites are
	// pending. On commit, if non-zero, rewriteChecksums re-reads
	// frames [iReCksum..iLast] and rewrites their headers to restore
	// the cumulative checksum chain. Reset after successful commit,
	// on recovery, on endWrite, and on savepoint rollback past the
	// overwrite. Mirrors SQLite's Wal.iReCksum (wal.c:533).
	iReCksum uint32

	// writeEndedByClose is set, under mu, by DB.Close's rescue of a write
	// transaction in flight (pager.rollbackForClose), in the same critical
	// section as the rewind of the log and the release of the write lock.
	// writeFrames tests it under mu before it writes anything, so a spill
	// that passed pagerStress's guard before the rescue writes either all
	// of its frame before the rewind, which drops it, or nothing. Never
	// cleared: the database is closing.
	writeEndedByClose bool

	// frameBatch stages writeFrames' appended frames (header + payload,
	// contiguous as they lie in the file) so they go out in one WriteAt per
	// walFrameBatchMax bytes rather than two per frame. Sized by the largest
	// commit seen, capped at one chunk; writes are single-writer-serialized,
	// so one buffer is safe.
	frameBatch []byte

	// memFrames stores page data in memory for InMemory mode,
	// eliminating per-commit file I/O. Frames are flushed to pcache on checkpoint.
	memFrames []memFrame

	// memArena is a pre-allocated byte pool for memFrame data to avoid
	// per-frame allocations and reduce GC pressure.
	memArena    []byte
	memArenaOff int

	// BEGIN ENCRYPTION
	// codec, when non-nil, encrypts frame payloads on write and decrypts
	// them on read. Propagated from the pager after wal creation via
	// p.wal.codec = p.codec; see pager.open / pager.initNewDB.
	codec Codec
	// onIntegrityError is the database's integrity hook, propagated from
	// the pager with codec; readFramePage passes it to every Decrypt.
	onIntegrityError integrityHook
	// keySalt is the pager's keySalt, propagated with codec: the KDF salt
	// every frame of page 1 this WAL writes carries (encryptPageWithCodec),
	// and page 1 as the checkpoint copies it into the main file.
	keySalt [SaltLen]byte
	// codecScratch is a page-sized scratch used by writeFrame to hold
	// ciphertext. Allocated lazily on first use. Writes are
	// single-writer-serialized, so one buffer is safe.
	codecScratch []byte
	// codecAEAD is the nonce/AAD scratch for writeFrame's codec call, and
	// the nonce pool its encrypts draw from: this WAL's own, never shared
	// with another database that has the same codec. Embedded by value so
	// nonce/aad slices live on the wal's heap allocation rather than
	// escaping per-call.
	codecAEAD aeadScratch
	// END ENCRYPTION
}

// memFrame stores a single WAL frame's page data in memory.
type memFrame struct {
	pgno   uint32
	dbSize uint32
	data   []byte // page data (slice into memArena)
}

func newWal(path string, pageSize uint32) *wal {
	return &wal{
		path:     path,
		pageSize: pageSize,
	}
}

// open opens or creates the WAL file and attaches its index: in
// multi-process mode the shared one, whose header it reads as a first read
// transaction does; in the heap modes one it builds from the WAL file.
// DRIFT: padToSectorBoundary commit-frame sector padding not ported See docs/btree/NOTES.md#drift-104-padtosectorboundary-sector-padding-of-commit-frames-not-port
// DRIFT: no read-only WAL fallback (readOnly=WAL_RDONLY) when open downgraded See docs/btree/NOTES.md#drift-106-wal-read-only-fallback-not-ported
// DRIFT: syncHeader device-characteristic tuning not ported (always-on) See docs/btree/NOTES.md#drift-107-syncheader-device-characteristic-tuning-not-ported
// DRIFT: the wal-index header is first read here, not at the first read transaction (sqlite3WalOpen reads none) See docs/btree/NOTES.md#drift-2026-12-06-1-wal-open-reads-the-wal-index-header
func (w *wal) open() (err error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.inMemory {
		// InMemory mode: no WAL file, heap-backed everything
		idx, err := newWalIndex(w.path+"-shm", true)
		if err != nil {
			return err
		}
		idx.szPage = walIndexSzPage(w.pageSize)
		w.index = idx
		if err := w.initHeaderStateLocked(false); err != nil {
			return err
		}
		w.memFrames = make([]memFrame, 0, 1024)
		return nil
	}

	f, err := osOpenFile(w.path, os.O_RDWR|os.O_CREATE, 0666)
	if err != nil {
		return err
	}
	w.file = f
	w.dirSync.set(w.path)

	// Release the WAL file/shm on any error after this point so a failed open
	// doesn't leak fds (see the equivalent guard in pager.open for why a leaked
	// fd is harmful: the GC finalizer closes it later onto a possibly-recycled
	// fd number). Cleanup runs after the unlock defers below (LIFO order).
	defer func() {
		if err != nil {
			if w.index != nil {
				_ = w.index.close(false)
				w.index = nil
			}
			if w.file != nil {
				_ = w.file.Close()
				w.file = nil
			}
		}
	}()

	// Initialize shared memory for WAL index.
	idx, err := newWalIndex(w.path+"-shm", w.inProcess)
	if err != nil {
		return err
	}
	idx.szPage = walIndexSzPage(w.pageSize)
	w.index = idx

	if !w.inProcess {
		// Multi-process mode: attach to the wal-index as SQLite's first read
		// transaction does (walTryBeginRead → walIndexReadHdr,
		// wal.c:3073-3108, 2654-2759). A valid header is a live process's and
		// is adopted as it is, with no lock taken and nothing in shared
		// memory changed: a peer inside a write transaction or a checkpoint
		// is not waited for, and the state it maintains (nBackfill, the
		// change counter, a restarted log's salts) is not rebuilt under it.
		// Only a header that is still invalid under the write lock is
		// rebuilt from the WAL file (indexReadHdr).
		//
		// Crash-stale shm safety: this can never adopt an image left by
		// power loss. The DMS first-attacher election in newPlatformShm
		// truncates the shm to a 3-byte stump whenever no other process
		// holds the DMS, so the first attach after a crash finds no region
		// 0, reads the header as invalid and funnels into recoverLocked; a
		// non-first attacher joins a shm that a LIVE process is
		// maintaining, which is exactly when trusting it is correct.
		//
		// The reads use the shm hash exclusively (get/getLatest, as
		// walFindFrame, wal.c:3554-3582): there is no per-process index to
		// build on attach.
		hdr, err := w.openReadHdrLocked()
		if err != nil {
			return err
		}
		info, err := f.Stat()
		if err != nil {
			return err
		}
		w.adoptSHMState(hdr, info.Size() >= walHeaderSize)
		// The change state starts at the header the open adopted. Whatever
		// the open itself published (a recovery, a fresh header) is nobody's
		// news: nothing of this process has seen an earlier state.
		w.chg.Store(&walChange{hdr: hdr})
		return nil
	}

	// In-process mode: the index is heap memory of this process with no
	// other process attached, and holds nothing yet. It is built from the
	// WAL file. w.mu serializes the writers of the process and there is no
	// write lock to take against a peer; the checkpoint and recover locks
	// are recoverLocked's.
	if err := w.index.lock(lockCheckpoint, lockExclusive); err != nil {
		return err
	}
	defer func() { _ = w.index.unlock(lockCheckpoint, lockExclusive) }()

	if err := w.index.lock(lockRecover, lockExclusive); err != nil {
		return err
	}
	defer func() { _ = w.index.unlock(lockRecover, lockExclusive) }()

	info, err := f.Stat()
	if err != nil {
		return err
	}
	if info.Size() >= walHeaderSize {
		return w.recoverLocked()
	}

	// No on-disk WAL. Initialize fresh state. The on-disk header is written
	// lazily on the first writeFrames call (flushHeader).
	return w.initHeaderStateLocked(false)
}

// openReadHdrLocked reads the wal-index header for wal.open in multi-process
// mode, under the rules of a read begin: tryReadHdr inside walTryBeginRead's
// WAL_RETRY loop (beginReadHdrRetry), and a recovery in progress in another
// process waited out through the busy handler (beginReadHdrBusy). The
// caller holds w.mu.
func (w *wal) openReadHdrLocked() (WalIndexHdr, error) {
	busy := beginBusy{xBusy: w.busyHandler}
	for {
		hdr, err := w.openReadHdrRetryLocked()
		if !errors.Is(err, ErrBusyRecovery) || !busy.retry() {
			return hdr, err
		}
	}
}

func (w *wal) openReadHdrRetryLocked() (WalIndexHdr, error) {
	for cnt := 1; ; cnt++ {
		if !walRetryPause(cnt) {
			return WalIndexHdr{}, ErrProtocol
		}
		hdr, err := w.tryReadHdr(true)
		if !errors.Is(err, errWALRetry) {
			return hdr, err
		}
	}
}

// indexReadHdr returns the validated wal-index header. When the header is
// invalid it rebuilds the wal-index from the WAL file first, under the write
// lock. Port of SQLite's walIndexReadHdr (wal.c:2654-2759):
//
//   - Read the header without a lock (walIndexTryHdr). This usually works.
//   - If it is invalid, a writer may be between its two header copies: take
//     WAL_WRITE_LOCK (unless the caller holds it) and read again.
//   - Still invalid under the write lock: no live writer is publishing, so
//     the header is damaged (a writer died mid-publish). Run recovery.
//
// A busy lock returns ErrBusy and repairs nothing; the caller retries or
// reports busy, as SQLite's callers do with SQLITE_BUSY (walTryBeginRead
// turns it into WAL_RETRY or SQLITE_BUSY_RECOVERY, wal.c:3084-3108;
// sqlite3WalCheckpoint returns it). A consistent header of another wal-index
// version is refused with an ErrWALVersion error and never rebuilt
// (wal.c:2740-2741).
// Every lock here is a non-blocking try-lock, so the write → checkpoint →
// recover order cannot deadlock against checkpointWithMode's checkpoint →
// write order: the loser sees ErrBusy.
//
// haveWriteLock / haveCkptLock say which of the two locks the caller already
// holds (SQLite: pWal->writeLock and pWal->ckptLock). The caller must not
// hold w.mu. Multi-process mode only: heap shm has no peers and no torn
// headers.
//
// Recovery here runs with peers attached, and with readers of this process
// in flight. That is safe for the same reasons as in SQLite: the write lock
// excludes every writer (so the writer-owned fields recoverLocked resets
// have no user), the checkpoint lock excludes every checkpointer, the hash
// tables are rebuilt off to the side and copied over identical content for
// every frame a live snapshot can reach, and a read-mark whose slot a reader
// holds is left alone (recoverLocked).
// DRIFT: recovery takes w.mu and resets process-shared writer state (one *wal serves all of a process's transactions) See docs/btree/NOTES.md#drift-2026-11-11-1-attached-wal-index-recovery
func (w *wal) indexReadHdr(haveWriteLock, haveCkptLock bool) (WalIndexHdr, error) {
	return w.indexReadHdrMu(haveWriteLock, haveCkptLock, false)
}

// indexReadHdrMu is indexReadHdr for a caller that may hold w.mu already
// (muHeld): wal.open, which holds it for the whole open.
func (w *wal) indexReadHdrMu(haveWriteLock, haveCkptLock, muHeld bool) (WalIndexHdr, error) {
	// Region 0 is mapped first, when the wal-index file holds it
	// (walIndexPage, wal.c:2663). An error of the mapping is the read's
	// error: `return rc; /* Any other non-OK return is just an error */`
	// (wal.c:2680). Only a region the file does not hold is no error (a
	// first attacher's file is the election's 3-byte stump): the header
	// then reads as torn, as page0==0 makes badHdr 1 (wal.c:2683-2693).
	// The header is read from that mapping and no other: `badHdr = (page0 ?
	// walIndexTryHdr(pWal, pChanged) : 1);` (wal.c:2694).
	page0, err := w.index.shm.region(0, false)
	if err != nil {
		if !errors.Is(err, errShmSegmentMissing) {
			return WalIndexHdr{}, err
		}
		page0 = nil
	}
	hdr, state := w.index.readHeaderStateIn(page0)
	switch state {
	case walHdrValid:
		return hdr, w.checkIndexPageSize(&hdr)
	case walHdrBadVersion:
		return WalIndexHdr{}, errWalIndexVersion
	}

	if !haveWriteLock {
		if err := w.index.lock(lockWrite, lockExclusive); err != nil {
			return WalIndexHdr{}, err
		}
		defer func() { _ = w.index.unlock(lockWrite, lockExclusive) }()
	}
	// Under the write lock region 0 is created if the file does not hold it
	// (walIndexPage with pWal->writeLock set, wal.c:2710-2716): zeros, which
	// read as torn and go to recovery.
	if page0, err = w.index.shm.region(0, true); err != nil {
		return WalIndexHdr{}, err
	}
	hdr, state = w.index.readHeaderStateIn(page0)
	switch state {
	case walHdrValid:
		return hdr, w.checkIndexPageSize(&hdr)
	case walHdrBadVersion:
		return WalIndexHdr{}, errWalIndexVersion
	}

	// walIndexRecover's locks (wal.c:1395-1401): everything between the
	// write lock and the read locks that the caller does not hold yet.
	if !haveCkptLock {
		if err := w.index.lock(lockCheckpoint, lockExclusive); err != nil {
			return WalIndexHdr{}, err
		}
		defer func() { _ = w.index.unlock(lockCheckpoint, lockExclusive) }()
	}
	if err := w.index.lock(lockRecover, lockExclusive); err != nil {
		return WalIndexHdr{}, err
	}
	defer func() { _ = w.index.unlock(lockRecover, lockExclusive) }()

	if !muHeld {
		w.mu.Lock()
		defer w.mu.Unlock()
	}
	if w.file == nil {
		return WalIndexHdr{}, errors.New("btree: WAL file closed")
	}
	info, err := w.file.Stat()
	if err != nil {
		return WalIndexHdr{}, err
	}
	if info.Size() >= walHeaderSize {
		if err := w.recoverLocked(); err != nil {
			return WalIndexHdr{}, err
		}
	} else if err := w.initHeaderStateLocked(false); err != nil {
		// No WAL content: nothing is committed beyond the database file.
		// The error is the publication's, as walIndexReadHdr returns
		// walIndexRecover's result (wal.c:2724).
		return WalIndexHdr{}, err
	}
	hdr, valid := w.index.readHeader()
	if !valid {
		// Not ErrCorrupt: the wal-index is shared memory that recovery
		// rebuilds, and a header still invalid after a recovery that
		// returned no error is no evidence about the database or the log.
		// walIndexReadHdr has no check of its own after walIndexRecover
		// (wal.c:2724): it returns the recovery's result, whose only
		// SQLITE_CORRUPT is walIndexAppend's hash-chain guard
		// (wal.c:1506-1507, 1335), and with unreliable shared memory it
		// turns a recovery's short read into WAL_RETRY (wal.c:2751).
		return WalIndexHdr{}, errWalIndexUnpublished
	}
	return hdr, nil
}

// checkIndexPageSize refuses a valid wal-index header that names another
// page size than this pager's: the log beside it was written with that page
// size, and this process would read its frames, and a checkpoint copy them
// into the database file and truncate it, at the wrong offsets. SQLite
// checks it where a checkpoint starts, `if( pWal->hdr.mxFrame &&
// walPagesize(pWal)!=nBuf ){ rc = SQLITE_CORRUPT_BKPT; }` (wal.c:4383-4385),
// and reads frames with the log's own page size (wal.c:3657-3663); here the
// pager's page size is the only one a process works with, so every read of
// the header checks it, an open's included, as recovery checks the WAL
// header's (recoverLocked). A header that names none (szPage 0: written by
// a release that did not publish it) is accepted.
// DRIFT: a wal-index header of another page size is refused at every header read, not only at a checkpoint (wal.c:4383) See docs/btree/NOTES.md#drift-90-wal-index-szpage-field-not-encoded-or-decoded
func (w *wal) checkIndexPageSize(hdr *WalIndexHdr) error {
	if hdr.szPage == 0 || walIndexPageSize(hdr.szPage) == w.pageSize {
		return nil
	}
	return fmt.Errorf("%w: the wal-index is of a log with %d-byte pages, the database was opened with %d",
		ErrCorrupt, walIndexPageSize(hdr.szPage), w.pageSize)
}

// errWalIndexUnpublished is indexReadHdr's error when the wal-index header
// is still not valid after recovery ran. It matches no exported error.
var errWalIndexUnpublished = errors.New("btree: wal-index header invalid after recovery")

// errWalIndexVersion is indexReadHdr's refusal of a wal-index written with
// another wal-index version: the shared memory belongs to a build this one
// cannot share it with. Matches ErrWALVersion, the same refusal for the WAL
// file itself.
var errWalIndexVersion = fmt.Errorf("%w: wal-index", ErrWALVersion)

// adoptSHMState synchronizes the process-local WAL state (salts, nFrame,
// checksums, header-on-disk flag) from the valid SHM header wal.open read in
// multi-process mode: a live peer's, or the one this open's own recovery
// just published. The copies may fall behind the live header at once, as
// after any commit of a peer; beginWriteWithSnapshot re-reads them under the
// write lock.
//
// `walHasHeader` is true when the on-disk WAL file already has a header,
// meaning flushHeader should not rewrite it — our salts come from SHM and
// must match what the sibling wrote to disk.
func (w *wal) adoptSHMState(hdr WalIndexHdr, walHasHeader bool) {
	w.header.salt1 = hdr.aSalt[0]
	w.header.salt2 = hdr.aSalt[1]
	w.header.magic = walMagic
	w.header.version = walVersion
	w.header.pageSize = w.pageSize
	w.cksum1 = hdr.aFrameCksum[0]
	w.cksum2 = hdr.aFrameCksum[1]
	w.nFrame.Store(hdr.mxFrame)
	w.headerOnDisk = walHasHeader
	w.index.maxFrame.Store(hdr.mxFrame)
	w.index.mxCommitFrame.StorePos(hdr.mxFrame, hdr.nPage)
	w.index.nBackfill.Store(w.index.shmNBackfill())
	// Adopt the snapshot so the first beginWrite's stateChanged logic
	// compares apples to apples.
	w.writerHdr = hdr
}

// initHeaderStateLocked initializes the in-memory WAL header state without
// writing to disk. Used when the WAL file is empty (after a clean close). The
// header will be flushed to disk lazily on the first writeFrames call.
//
// Caller must hold w.mu.
// readMarksLocked: see walIndex.reset — true only on the RESTART/TRUNCATE
// checkpoint path (doResetWAL), whose caller holds reader slots 1-4 exclusive.
//
// The published wal-index header carries no database size: the WAL holds no
// commit, and readers take the database file's size (pagerPagecount,
// pager.c:3292-3306). The restart path uses restartHeaderStateLocked.
func (w *wal) initHeaderStateLocked(readMarksLocked bool) error {
	// No log to continue: both salts are drawn, as SQLite draws them for the
	// first frame of a WAL it has no checkpoint sequence for (wal.c:4087).
	return w.restartHeaderStateLocked(readMarksLocked, 0, rand.Uint32(), nil)
}

// restartHeaderStateLocked is initHeaderStateLocked with the database size
// the published wal-index header carries. A WAL restart passes the size of
// the last commit, which the reset must not drop: SQLite's walRestartHdr
// zeroes mxFrame and leaves hdr.nPage as it is (wal.c:2146-2160), so
// sqlite3WalDbsize keeps answering with the committed size after a restart.
//
// The index is cleared (hash tables, nBackfill, read marks) before the reset
// header is published; walRestartHdr writes the header first. A process that
// dies between the two leaves the old header over the intact, fully
// backfilled WAL, which peers read and append to correctly; the other order
// would leave a header without frames over the old checkpoint frontier.
// DRIFT: the index is cleared before the reset header is published; C publishes first See docs/btree/NOTES.md#drift-2026-11-12-1-wal-restart-clears-the-index-before-it-publishes-the-reset-header
// DRIFT: reset() clobbers aReadMark[0]/[1] to NOT_USED See docs/btree/NOTES.md#drift-99-wal-restart-read-mark-reset-diverges-from-walrestarthdr
//
// salt1 is the new header's first salt: a restart passes the previous one
// plus one, as walRestartHdr does (wal.c:2152); the second salt is always
// drawn (wal.c:2153).
//
// The checkpoint sequence stays 0 and the published aFrameCksum is the
// checksum of the new WAL header, where walRestartHdr keeps the old one until
// the first frame replaces it (wal.c:4086, 4095-4096): a writer here, a
// v2.4.x one included, writes the WAL header from its own fields with
// checkpoint 0 and seeds its frame chain from the published aFrameCksum
// (beginWriteWithSnapshot).
// DRIFT: WAL header checkpoint-seq nCkpt hardcoded 0, never incremented on restart See docs/btree/NOTES.md#drift-98-wal-checkpoint-sequence-number-nckpt-never-incremented
//
// replaced is the live wal-index header the new one supersedes, read under
// the write lock: a restart keeps its iChange, as walRestartHdr does
// (wal.c:2150-2154), and it is what the change state is compared with
// (wal.announce). Nil when there is none to continue (initHeaderStateLocked):
// the header was invalid, and its rebuild is a recovery to this process's
// readers (wal.c:2724-2725).
//
// The error is the publication's (the header's segment of the wal-index
// could not be had). The in-memory state is reset either way; the caller
// returns the error, and a recovery (indexReadHdr) reports it in place of
// the header it could not publish.
func (w *wal) restartHeaderStateLocked(readMarksLocked bool, nPage uint32, salt1 uint32, replaced *WalIndexHdr) error {
	w.header = walHeader{
		magic:      walMagic,
		version:    walVersion,
		pageSize:   w.pageSize,
		checkpoint: 0,
		salt1:      salt1,
		salt2:      rand.Uint32(),
	}

	// Compute checksum state from the header fields
	var buf [walHeaderSize]byte
	w.header.serialize(buf[:])
	w.cksum1, w.cksum2 = walChecksum(buf[0:24], 0, 0)
	// A new generation of the log: positions saved in the previous one map
	// to its start (base). The seed before the count, for rollbackForClose's
	// unlocked read.
	w.genSeed1.Store(w.cksum1)
	w.genSeed2.Store(w.cksum2)
	w.logGen.Add(1)
	w.nFrame.Store(0)
	w.headerOnDisk = false
	w.index.reset(readMarksLocked)
	if testResetWALHook != nil {
		testResetWALHook("publish")
	}

	// Update shm header with initial checksums and salts
	// By value: replaced may be the index's own copy, which the publication
	// overwrites.
	var prev WalIndexHdr
	recovery := replaced == nil
	if !recovery {
		prev = *replaced
	}
	return w.publishHeader(&prev, recovery, prev.iChange, 0, nPage,
		[2]uint32{w.cksum1, w.cksum2},
		[2]uint32{w.header.salt1, w.header.salt2})
}

// walPos is a position in the log that a transaction can go back to: the
// number of frames before it and the checksums the next frame chains from,
// in the log generation gen.
type walPos struct {
	gen            uint64
	frame          uint32
	cksum1, cksum2 uint32
}

// pos returns the current end of the log. Writer-owned: the caller holds the
// write lock.
func (w *wal) pos() walPos {
	return walPos{gen: w.logGen.Load(), frame: w.nFrame.Load(), cksum1: w.cksum1, cksum2: w.cksum2}
}

// base returns the position a transaction that saved pos goes back to. If
// the log was started over since (restartLogLocked, inside the same write
// transaction), the saved frame number and checksums belong to the previous
// generation, and the transaction's own frames start at frame 1 of this one:
// the base is frame 0 with the generation's seed. SQLite reaches the same
// result from the restarted pWal->hdr in sqlite3WalUndo (wal.c:3775) and from
// the nCkpt test in sqlite3WalSavepointUndo (wal.c:3829-3835). Every
// comparison against a saved position follows this rule, not only undo: a
// transaction's frames are "the frames above its base". (pager.walBaseFrame
// applies it to the frame number alone, over atomics.)
func (w *wal) base(saved walPos) walPos {
	gen := w.logGen.Load()
	if saved.gen == gen {
		return saved
	}
	return walPos{gen: gen, cksum1: w.genSeed1.Load(), cksum2: w.genSeed2.Load()}
}

// testCheckpointRead0Hook, when non-nil, runs in a checkpoint once it holds
// reader slot 0, before it compares the salts. Test-only.
var testCheckpointRead0Hook func()

// testWalRetryHook, when non-nil, runs in the WAL protocol's retry loop of a
// read begin each time an attempt has to be made again, with the number of
// attempts so far. Test-only.
var testWalRetryHook func(cnt int)

// testRestartLogHook, when non-nil, runs as a writer starts the log over,
// with the step about to be taken: "restart" before the reset, "restarted"
// after it and before the WAL header is written, "header-synced" once the
// WAL header is written and synced and before any frame, "publish" once a
// commit's frames are synced and before its wal-index header is written.
// Test-only.
var testRestartLogHook func(step string)

// restartLogLocked starts the log over if the next frames can go to the
// start of the WAL file instead of its end. ~ walRestartLog (wal.c:3866-3906),
// called by walFrames before it writes (wal.c:4070). The caller holds the
// write lock and w.mu, and is about to write the first frames of its
// transaction.
//
// The conditions, all checked here:
//   - No frame of this transaction is in the log yet.
//   - The whole log is in the database file: the authoritative nBackfill
//     equals the committed mxFrame and is not zero. SQLite only asserts this
//     (wal.c:3872), because its read lock 0 is granted only after a full
//     backfill (wal.c:3128-3136); here the in-process read begin also falls
//     back to slot 0 with part of the log still to read
//     (tryBeginReadInProcessHdr), so it is tested.
//   - No reader uses the log: reader slots 1-4 can be locked exclusive
//     without waiting (wal.c:3876). A writer whose own snapshot is on one of
//     those slots holds it shared, so this also is SQLite's "pWal->readLock
//     == 0" (wal.c:3870).
//   - No checkpoint is running, in any process (see the DRIFT below).
//
// A busy lock means append (wal.c:3889-3890); any other lock error fails the
// write.
// DRIFT: the writer's restart also try-locks lockCheckpoint; C's walRestartLog does not See docs/btree/NOTES.md#drift-2026-11-12-2-writer-restart-takes-the-checkpoint-lock
// DRIFT: the writer keeps reader slot 0 after a restart; C moves to a WAL slot (wal.c:3893-3899) See docs/btree/NOTES.md#drift-2026-11-12-3-writer-keeps-slot-0-after-a-restart
func (w *wal) restartLogLocked() error {
	if !w.restartCandidate() {
		return nil
	}
	mx := w.index.mxCommitFrame.LoadLocal()
	multiProcess := !w.inProcess && !w.inMemory
	if multiProcess {
		// mx is the committed mxFrame only if it is the live header's.
		hdr, valid := w.index.readHeader()
		if !valid || hdr.mxFrame != mx {
			return nil
		}
	}
	if err := w.index.lock(lockCheckpoint, lockExclusive); err != nil {
		if errors.Is(err, ErrBusy) {
			return nil
		}
		return err
	}
	defer func() { _ = w.index.unlock(lockCheckpoint, lockExclusive) }()
	for i := 1; i <= 4; i++ {
		if err := w.index.lock(lockRead0+i, lockExclusive); err != nil {
			for j := 1; j < i; j++ {
				_ = w.index.unlock(lockRead0+j, lockExclusive)
			}
			if errors.Is(err, ErrBusy) {
				return nil
			}
			return err
		}
	}
	defer func() {
		for i := 1; i <= 4; i++ {
			_ = w.index.unlock(lockRead0+i, lockExclusive)
		}
	}()
	if testRestartLogHook != nil {
		testRestartLogHook("restart")
	}
	if err := w.doResetWAL(false); err != nil {
		return err
	}
	if multiProcess {
		// The restart header is this writer's: as walRestartHdr updates
		// pWal->hdr before it publishes it (wal.c:2151-2154).
		w.writerHdr = w.index.hdr
	}
	if testRestartLogHook != nil {
		testRestartLogHook("restarted")
	}
	return nil
}

// restartCandidate is the first two conditions of restartLogLocked: no frame
// of this transaction is in the log, and the whole log is backfilled. It
// takes no lock of its own and is all that most writes pay: part of the log
// is usually not backfilled.
func (w *wal) restartCandidate() bool {
	mx := w.index.mxCommitFrame.LoadLocal()
	if w.nFrame.Load() != mx {
		return false // this transaction has frames in the log already
	}
	nb := w.index.liveNBackfill()
	return nb != 0 && nb == mx
}

// flushHeader writes the already-initialized in-memory header to disk.
// Called lazily on the first writeFrames when headerOnDisk is false.
// Must be called with w.mu held.
func (w *wal) flushHeader() error {
	if w.file == nil {
		return errors.New("btree: WAL file closed")
	}
	buf := make([]byte, walHeaderSize)
	w.header.serialize(buf)

	if _, err := w.file.WriteAt(buf, 0); err != nil {
		return err
	}
	if err := w.syncFile(); err != nil {
		return err
	}
	w.headerOnDisk = true
	return nil
}

// syncFile syncs the WAL file, and, at the first sync since open, its
// directory after it (dirSync): unixSync on a descriptor marked
// UNIXFILE_DIRSYNC (os_unix.c:3936-3954). So the WAL's name, and every name
// created or removed in the directory before it (a creation journal's
// delete in particular, creationJournal.commit), is durable before anything
// synced to the WAL through this handle is relied on.
func (w *wal) syncFile() error {
	return w.dirSync.sync(w.file)
}

// writeHeader writes a fresh WAL header to disk. There is no log to
// continue, so both salts are drawn (wal.c:4087).
// DRIFT: WAL header checkpoint-seq nCkpt hardcoded 0, never incremented on restart See docs/btree/NOTES.md#drift-98-wal-checkpoint-sequence-number-nckpt-never-incremented
func (w *wal) writeHeader() error {
	w.header = walHeader{
		magic:      walMagic,
		version:    walVersion,
		pageSize:   w.pageSize,
		checkpoint: 0,
		salt1:      rand.Uint32(),
		salt2:      rand.Uint32(),
	}

	buf := make([]byte, walHeaderSize)
	w.header.serialize(buf)

	if _, err := w.file.WriteAt(buf, 0); err != nil {
		return err
	}
	if err := w.syncFile(); err != nil {
		return err
	}

	// Initialize checksum state from header
	w.cksum1, w.cksum2 = walChecksum(buf[0:24], 0, 0)
	w.nFrame.Store(0)
	w.headerOnDisk = true
	// Recovery/open context: reader slots 1-4 are not held, so the SHM marks
	// are published under per-slot try-locks (live peers' slots untouched).
	w.index.reset(false)

	// Update shm header
	return w.publishHeader(&WalIndexHdr{}, true, 0, 0, 0,
		[2]uint32{w.cksum1, w.cksum2},
		[2]uint32{w.header.salt1, w.header.salt2})
}

// recoverLocked reads the WAL file and rebuilds the in-memory index from
// committed frames.
//
// Matches SQLite's walIndexRecover() (wal.c:1384-1611). Invariants preserved:
//   - The WAL file itself is never modified. Uncommitted trailing frames are
//     ignored by stopping at lastCommitFrame.
//   - SHM hash regions are published as a single per-region memcpy from a
//     heap-private []byte, never zeroed in place. A peer process observing
//     the pre-publish window sees the OLD valid header + the OLD hash slots;
//     only when the final writeHeader publishes does mxFrame advance.
//   - Region 0's memcpy skips the 136-byte header area (htHdrSize), matching
//     SQLite wal.c:1533: `memcpy(&aShare[nHdr32], &aPrivate[nHdr32], WALINDEX_PGSZ-nHdr)`.
//
// Caller must hold w.mu AND, in multi-process mode, lockWrite +
// lockCheckpoint + lockRecover exclusive (wal.open and indexReadHdr) — the
// range SQLite's walIndexRecover holds (the caller's WAL_WRITE_LOCK plus
// WAL_ALL_BUT_WRITE up to READ_LOCK(0), wal.c:1395-1401). Peers, and readers
// of this process, may be attached while it runs.
// DRIFT: recoverLocked sets all read-marks NOT_USED; C pre-seeds slot 1 to mxFrame See docs/btree/NOTES.md#drift-88-wal-recovery-does-not-pre-seed-read-mark-slot-1
func (w *wal) recoverLocked() error {
	w.headerOnDisk = true

	// The caller has found the file to hold the header (its Stat, under the
	// locks it holds), so a read of it that comes up short came up short on
	// its own (recoveryReadErr), and is not a header of zeros, which would
	// start the log over. walIndexRecover returns the header read's code
	// (wal.c:1429-1431).
	buf := make([]byte, walHeaderSize)
	if n, err := w.file.ReadAt(buf, 0); err != nil || n < len(buf) {
		if err = recoveryReadErr(len(buf), n, err); err != nil {
			return fmt.Errorf("btree: WAL recovery: read the WAL header: %w", err)
		}
	}
	if err := w.header.deserialize(buf); err != nil {
		if errors.Is(err, ErrWALVersion) {
			// Checksum-valid header from an incompatible (newer) version:
			// the WAL holds committed transactions this binary cannot read.
			// Refuse to open — truncating here would destroy them. Matches
			// SQLite walIndexRecover (wal.c:1441-1446, SQLITE_CANTOPEN).
			return err
		}
		// Invalid WAL header — start fresh. DEVIATION from SQLite: on a
		// header checksum/magic failure SQLite leaves the WAL bytes intact
		// and treats the log as empty (wal.c:1466); we truncate and rewrite
		// the header immediately because our write path assumes headerOnDisk
		// after recovery. Safe for durability only because a header that
		// fails its own checksum cannot describe replayable frames; the cost
		// is forensic evidence, not committed data. Tracked as a drift in
		// docs/btree/NOTES.md ("recoverLocked truncates the WAL...").
		if err := w.file.Truncate(0); err != nil {
			return err
		}
		return w.writeHeader()
	}

	// Validate (don't adopt) the WAL page size against the DB page size — SQLite
	// rejects a mismatch as corrupt (walPagesize!=nBuf, wal.c:4386-4387).
	if w.header.pageSize != w.pageSize {
		return fmt.Errorf("%w: WAL header page size %d != db page size %d",
			ErrCorrupt, w.header.pageSize, w.pageSize)
	}
	headerCksum1, headerCksum2 := walChecksum(buf[0:24], 0, 0)

	info, err := w.file.Stat()
	if err != nil {
		return err
	}
	frameSize := int64(walFrameSize) + int64(w.pageSize)

	// Phase 1: parse WAL into a private []uint32 of pgnos. One ReadAt per
	// frame (header+page coalesced). No SHM writes.
	est := int((info.Size() - walHeaderSize) / frameSize)
	if est < 0 {
		est = 0
	}
	parsed := make([]uint32, 0, est)
	scratch := make([]byte, frameSize)

	var (
		fr                                 walFrame
		lastCommitFrame, lastCommitDbSize  uint32
		lastCommitCksum1, lastCommitCksum2 uint32
		s1, s2                             = headerCksum1, headerCksum2
		offset                             = int64(walHeaderSize)
	)
	// The loop is bounded by the file size taken above (SQLite: iLastFrame
	// from sqlite3OsFileSize, wal.c:1467), so every frame it asks for lies
	// inside the file and a failed read is an I/O error, not the end of the
	// log; one that comes up short came up short on its own, as the
	// header's (recoveryReadErr). It aborts recovery with nothing
	// published, as walIndexRecover keeps the read's rc (wal.c:1502-1503)
	// and writes the header only under rc==SQLITE_OK (wal.c:1561-1566).
	// Publishing the prefix read so far would present an earlier commit as
	// the end of the log, and the next checkpoint would truncate the
	// acknowledged commits behind it. Only a frame that fails validation
	// (salts, pgno, checksum) ends the scan.
	for offset+frameSize <= info.Size() {
		if n, err := w.file.ReadAt(scratch, offset); err != nil || n < len(scratch) {
			if err = recoveryReadErr(len(scratch), n, err); err != nil {
				return fmt.Errorf("btree: WAL recovery: read frame %d: %w", len(parsed)+1, err)
			}
		}
		fr.deserialize(scratch[:walFrameSize])
		if fr.salt1 != w.header.salt1 || fr.salt2 != w.header.salt2 {
			break
		}
		// A frame is only valid if its page number is greater than zero.
		// Matches SQLite walDecodeFrame (wal.c:1019-1024), placed after the
		// salt match and before the running-checksum fold so a pgno==0 frame
		// terminates recovery without polluting the checksum state.
		if fr.pgno == 0 {
			break
		}
		s1, s2 = walChecksum(scratch[0:8], s1, s2)
		s1, s2 = walChecksum(scratch[walFrameSize:], s1, s2)
		if s1 != fr.checksum1 || s2 != fr.checksum2 {
			break
		}
		parsed = append(parsed, fr.pgno)
		if fr.dbSize > 0 {
			lastCommitFrame = uint32(len(parsed))
			lastCommitDbSize = fr.dbSize
			lastCommitCksum1 = s1
			lastCommitCksum2 = s2
		}
		offset += frameSize
	}

	// Phase 2: build SQLite-style aPrivate buffers. One []byte per touched
	// SHM region, mutated entirely in process heap — shared SHM is untouched.
	// Also rebuild pageMap locally.
	priv := make(map[int][]byte)
	getPriv := func(seg int) []byte {
		if b, ok := priv[seg]; ok {
			return b
		}
		b := make([]byte, shmRegionSize)
		priv[seg] = b
		return b
	}
	// walIndexAppend-equivalent on a private region buffer (wal.c:1295-1345).
	appendPriv := func(seg int, pgno, frame uint32) {
		region := getPriv(seg)
		_, _, iZero := htSegmentInfo(seg)
		idx := int(frame-iZero) - 1
		pgnoOff := htPgnoOffset(seg, idx)
		binary.NativeEndian.PutUint32(region[pgnoOff:], pgno)
		h := int(pgno*htHash1) & (htNSlot - 1)
		for range htNSlot {
			slotOff := htHashArrayOff + h*2
			if binary.NativeEndian.Uint16(region[slotOff:]) == 0 {
				binary.NativeEndian.PutUint16(region[slotOff:], uint16(idx+1))
				return
			}
			h = (h + 1) & (htNSlot - 1)
		}
	}
	newMap := make(map[uint32][]uint32, len(parsed))
	for i := uint32(1); i <= lastCommitFrame; i++ {
		pgno := parsed[i-1]
		seg, _ := htFrameSegIdx(i)
		appendPriv(seg, pgno, i)
		newMap[pgno] = append(newMap[pgno], i)
	}

	// Phase 3: single-shot publish of all private buffers to SHM. For region 0
	// we skip the first htHdrSize (=136) bytes so the OLD header + ckpt info
	// stay in place; they are overwritten only by writeHeader and the
	// counter/mark publishes at the end, matching SQLite wal.c:1524-1533
	// commentary. The copy is plain, as walIndexRecover's memcpy is in C's
	// default build (wal.c:1524-1533), and a reader of this process may be
	// probing the segment: the copy rewrites the entries of every frame in a
	// reader's window with the bytes they already have. This is the one plain
	// store into the slots of a table a reader may be probing: an append
	// stores through htSlotStore, and shmCleanupHashSegment stores whole
	// words with atomic.StoreUint32.
	for seg, b := range priv {
		region, err := w.index.shm.region(seg, true)
		if err != nil {
			return err
		}
		skip := 0
		if seg == 0 {
			skip = htHdrSize
		}
		copy(region[skip:], b[skip:])
	}

	// Swap pageMap under walIndex.mu — serializes with same-process readers.
	w.index.mu.Lock()
	w.index.pageMap = newMap
	w.index.mu.Unlock()

	// Phase 4: scalar state. Use locals directly (no atomic-load-after-store).
	if lastCommitFrame > 0 {
		w.nFrame.Store(lastCommitFrame)
		w.cksum1 = lastCommitCksum1
		w.cksum2 = lastCommitCksum2
		w.index.maxFrame.Store(lastCommitFrame)
		w.index.mxCommitFrame.StorePos(lastCommitFrame, lastCommitDbSize)
		// SQLite wal.c:1574: nBackfillAttempted = mxFrame after recovery.
		w.index.nBackfillAttempted.Store(lastCommitFrame)
	} else {
		w.nFrame.Store(0)
		w.cksum1 = headerCksum1
		w.cksum2 = headerCksum2
		w.index.maxFrame.Store(0)
		w.index.mxCommitFrame.StorePos(0, 0)
		w.index.nBackfillAttempted.Store(0)
	}
	w.index.nBackfill.Store(0)
	for i := range w.index.aReadMark {
		w.index.aReadMark[i].Store(readMarkNotUsed)
	}
	w.index.aReadMark[0].Store(0)

	// Phase 5: publish header FIRST, then ckpt info. writeHeader issues the
	// release barrier between the hash copy above and the new mxFrame. The
	// SQLite order (wal.c:1566 → 1572-1574) is writeHdr, then aReadMark and
	// nBackfillAttempted — matched here.
	// iChange is 0 after a recovery (walIndexRecover's memset, wal.c:1408),
	// and the rebuilt header is a change to every reader of this process
	// whatever its bytes (*pChanged = 1, wal.c:2724-2725).
	if err := w.publishHeader(&WalIndexHdr{}, true, 0, lastCommitFrame, lastCommitDbSize,
		[2]uint32{w.cksum1, w.cksum2},
		[2]uint32{w.header.salt1, w.header.salt2}); err != nil {
		return err
	}
	w.index.shmWriteNBackfill(0)
	w.index.shmWriteNBackfillAttempted(lastCommitFrame)
	// Recovery holds lockWrite/lockCheckpoint/lockRecover but NOT the reader
	// slots, so the mark reset is published per-slot, skipping any slot a live
	// peer reader holds — matching walIndexRecover (wal.c:1573-1588), which
	// takes WAL_READ_LOCK(i) exclusive per slot, leaves BUSY slots alone, and
	// fails recovery on any other lock error (wal.c:1586-1587).
	if err := w.index.shmPublishReadMarks(false); err != nil {
		return err
	}

	// Recovery reestablishes the canonical WAL state; no overwrites
	// are pending. Matches SQLite wal.c:3733 walIndexTryHdr, which
	// implicitly resets via the memcmp-fresh hdr copy.
	w.iReCksum = 0
	return nil
}

// walFrameBatchMax bounds the bytes writeFrames stages per WriteAt. A chunk
// always holds at least one frame, so pages above this size go out one frame
// per write.
const walFrameBatchMax = 256 << 10

// errWriteEndedByClose is writeFrames' refusal to write for a write
// transaction that DB.Close has ended (wal.writeEndedByClose).
var errWriteEndedByClose = fmt.Errorf("%w: write transaction ended by Close", ErrClosed)

// writeFrames appends frames to the WAL. If commit is true, the last frame
// is marked as a commit frame with the given dbSize.
// Appended frames are staged in w.frameBatch and written in chunks of up to
// walFrameBatchMax bytes; frames reused in place are written directly.
// DRIFT: appended frames written in chunked WriteAt calls, not two writes per frame (walWriteOneFrame) See docs/btree/NOTES.md#drift-2026-11-11-10-writeframes-writes-appended-frames-in-chunks-not-two-writes-per-frame
// DRIFT: refuses to write once Close has ended the write transaction (writeEndedByClose); C asserts the write lock (wal.c:4049) See docs/btree/NOTES.md#drift-2026-11-16-2-pagerstress-spills-only-for-the-live-writer
// DRIFT: padToSectorBoundary commit-frame sector padding not ported See docs/btree/NOTES.md#drift-104-padtosectorboundary-sector-padding-of-commit-frames-not-port
// DRIFT: journal_size_limit/mxWalSize WAL truncation unimplemented (truncateOnCommit/walLimitSize) See docs/btree/NOTES.md#drift-105-journal-size-limit-wal-truncation-feature-unimplemented
// DRIFT: in-process mode skips SHM hdr write on commit; BeginRead/Write synthesize a minimal walHdr See docs/btree/NOTES.md#old-drift-inprocess-skips-shm-hdr-on-commit
func (w *wal) writeFrames(pages []*page, commit bool, dbSize uint32) error {
	if len(pages) == 0 {
		return nil
	}

	// Fast path: in-memory WAL for InMemory mode.
	// Stores page data in memory, skipping file I/O and checksums entirely.
	if w.inMemory {
		return w.writeFramesMem(pages, commit, dbSize)
	}

	w.mu.Lock()
	defer w.mu.Unlock()

	// walFrames asserts that its caller holds the write lock (wal.c:4049).
	// A spill's caller may have lost it since it checked: rollbackForClose
	// ends the transaction, and when it runs under a writer still inside an
	// operation (DB.Close runs it only once the writer gate is empty; the
	// tests of this guard run it from inside a spill), pagerStress's test
	// of the writer state can come just before it. The rescue sets
	// writeEndedByClose, rewinds the log and
	// releases the write lock under w.mu, so testing the flag here, before
	// anything is written, leaves no frame of this call past the rewound
	// base. A commit cannot get here so: it holds writerOpMu, which the
	// rescue takes, and tests the writer state under it. writeFramesMem
	// needs no test: an InMemory writer cache is not purgeable and never
	// spills, so only a commit reaches it.
	if w.writeEndedByClose {
		return errWriteEndedByClose
	}
	if w.file == nil {
		return errors.New("btree: WAL file closed")
	}

	// See if these frames can go to the start of the log (wal.c:4067-4072).
	if err := w.restartLogLocked(); err != nil {
		return err
	}

	// Lazily write the WAL header to disk on first frame write.
	// The header was initialized in memory during open() but not flushed
	// to keep the WAL file empty until actual writes occur.
	if !w.headerOnDisk {
		if err := w.flushHeader(); err != nil {
			return err
		}
		if testRestartLogHook != nil {
			testRestartLogHook("header-synced")
		}
	}

	frameSize := int(walFrameSize) + int(w.pageSize)
	nf := w.nFrame.Load()
	offset := int64(walHeaderSize) + int64(nf)*int64(frameSize)

	s1, s2 := w.cksum1, w.cksum2
	startFrame := nf + 1

	// Compute iFirst — the first frame written by the current tx.
	// Frames at iFirst or later are candidates for in-place reuse;
	// earlier frames (<= last-committed mxFrame) are visible to other
	// readers/processes and must not be touched. Matches SQLite
	// wal.c:4048-4051 (iFirst = pLive->mxFrame+1).
	//
	// We use mxCommitFrame rather than writerHdr.mxFrame because
	// writerHdr is only maintained in multi-process mode (gated by
	// !w.inProcess in the commit path); mxCommitFrame is updated in
	// both modes on every commit and therefore always reflects the
	// last-committed state at tx begin. Within a tx, spills don't
	// update mxCommitFrame (commit=false skips the Store), so iFirst
	// stays stable across spills.
	//
	// The lookup's ceiling is nf, the last frame in the wal-index when this
	// call began, for every page of the call: walFindFrame searches up to
	// pWal->hdr.mxFrame (`u32 iLast = pWal->hdr.mxFrame;`, wal.c:3525), and
	// walFrames advances that only after it has indexed the whole batch
	// (wal.c:4243). The frames this call appends are not in the index yet
	// (setBatch runs after the loop), so an entry the index has for one of
	// their numbers is not this transaction's: it is left over from a writer
	// that died. Writing the page into that frame and leaving it out of the
	// appended set would lose it: the staged batch writes another page over
	// the same frame. In C iFirst stays 0 until the transaction has written
	// frames (pWal->hdr differs from the live header, wal.c:4062-4064); here
	// the first call of a transaction has iFirst == nf+1, an empty window.
	// iFirst == 0 is the wrapped sum of a committed frame 0xffffffff: C's
	// `if( iFirst && ...` (wal.c:4138) reuses nothing then, and so does this.
	// The frame counter itself has no bound, here or in C (`iFrame++`,
	// wal.c:4225-4229; 0xffffffff is also READMARK_NOT_USED, wal.c:401): a
	// log of 2^32 frames is not supported.
	iFirst := w.index.mxCommitFrame.LoadLocal() + 1
	canReuse := iFirst != 0 && iFirst <= nf && !DiagDisableReuse.Load()

	// Track appended frames separately from the input slice index.
	// Reused pages don't advance the append cursor nor the checksum
	// chain. `appended` records exactly the pages that were appended (in
	// frame order) so setBatch registers the correct frame numbers and
	// maxFrame — recording inline avoids re-deriving the reuse predicate
	// (which previously dropped the force-appended commit frame).
	var nAppended uint32
	appended := make([]*page, 0, len(pages))

	// Appended frames are contiguous in the file (frame n+1 starts where
	// frame n ends), so they are staged header + payload in frameBatch and
	// flushed whenever the next frame would not fit. walWriteOneFrame
	// (wal.c:3954-3970) instead writes each frame's header and page with
	// two writes; the bytes and their offsets are the same either way. A
	// chunk holds whole frames, at least one.
	var frameHdr [walFrameSize]byte
	perChunk := walFrameBatchMax / frameSize
	if perChunk < 1 {
		perChunk = 1
	}
	if need := min(len(pages), perChunk) * frameSize; cap(w.frameBatch) < need {
		w.frameBatch = make([]byte, 0, need)
	}
	batch := w.frameBatch[:0]
	var batchOff int64

	for i, p := range pages {
		isLast := i == len(pages)-1

		// Reuse check — mirrors SQLite wal.c:4124-4140. Only allowed
		// for non-last-of-commit pages; the last commit frame must
		// be a fresh append carrying the dbSize commit marker.
		if !(commit && isLast) && canReuse {
			iWrite, err := w.index.getInTxRange(p.pgno, nf, iFirst)
			if err != nil {
				return err
			}
			if iWrite > 0 {
				// Overwrite the page data at frame iWrite. The frame
				// header (pgno, dbSize, salts, checksums) is NOT
				// rewritten here — rewriteChecksums on commit
				// recomputes the chain. The pgno/salts are still
				// valid; only cksum1/cksum2 become stale and must
				// be fixed before the tx is visible.
				dataOff := int64(walHeaderSize) + int64(iWrite-1)*int64(frameSize) + int64(walFrameSize)

				// BEGIN ENCRYPTION
				// Run the codec on the reused payload exactly like the
				// fresh-append branch below — otherwise plaintext lands
				// in a frame the reader will try to decrypt, and the
				// cksum codec's trailer (or AEAD tag) will not match.
				// Mirrors SQLCipher wal.c:4152-4156, which gates the
				// reuse-path WriteAt on sqlcipherPagerCodec(p).
				payload := p.data
				if w.codec != nil {
					if w.codecScratch == nil {
						w.codecScratch = make([]byte, w.pageSize)
					}
					ct, eerr := encryptPageWithCodec(w.codec, w.codecScratch, p.data, p.pgno, &w.codecAEAD, &w.keySalt)
					if eerr != nil {
						return eerr
					}
					payload = ct
				}
				// END ENCRYPTION

				if _, err := w.file.WriteAt(payload, dataOff); err != nil {
					return err
				}
				if w.iReCksum == 0 || iWrite < w.iReCksum {
					w.iReCksum = iWrite
				}
				DiagReuseFrames.Add(1)
				// SHM hash entry already points at iWrite — unchanged.
				continue
			}
		}

		// Fresh append — original path.
		DiagAppendFrames.Add(1)
		off := offset + int64(nAppended)*int64(frameSize)

		binary.BigEndian.PutUint32(frameHdr[0:4], p.pgno)
		var dbSizeField uint32
		if commit && isLast {
			dbSizeField = dbSize
		}
		binary.BigEndian.PutUint32(frameHdr[4:8], dbSizeField)
		binary.BigEndian.PutUint32(frameHdr[8:12], w.header.salt1)
		binary.BigEndian.PutUint32(frameHdr[12:16], w.header.salt2)

		// BEGIN ENCRYPTION
		// Encrypt page payload before checksum (per encryption.md §4.3: the
		// WAL checksum covers ciphertext). When no codec is installed this
		// is a zero-cost pass-through — payload := p.data.
		payload := p.data
		if w.codec != nil {
			if w.codecScratch == nil {
				w.codecScratch = make([]byte, w.pageSize)
			}
			ct, eerr := encryptPageWithCodec(w.codec, w.codecScratch, p.data, p.pgno, &w.codecAEAD, &w.keySalt)
			if eerr != nil {
				return eerr
			}
			payload = ct
		}
		// END ENCRYPTION

		// Compute checksum over frame header (first 8 bytes) + page data
		s1, s2 = walChecksum(frameHdr[0:8], s1, s2)
		s1, s2 = walChecksum(payload, s1, s2)

		binary.BigEndian.PutUint32(frameHdr[16:20], s1)
		binary.BigEndian.PutUint32(frameHdr[20:24], s2)

		// Stage the frame header and its page data (plaintext or
		// ciphertext depending on codec; payload may be codecScratch, so it
		// is copied now). A chunk's frames are placed by position, so a
		// payload must be exactly one page.
		if len(payload) != int(w.pageSize) {
			return fmt.Errorf("btree: WAL frame for page %d has %d payload bytes, page size %d", p.pgno, len(payload), w.pageSize)
		}
		if len(batch) == 0 {
			batchOff = off
		}
		batch = append(batch, frameHdr[:]...)
		batch = append(batch, payload...)
		if len(batch)+frameSize > cap(batch) {
			if _, err := w.file.WriteAt(batch, batchOff); err != nil {
				return err
			}
			batch = batch[:0]
		}
		appended = append(appended, p)
		nAppended++
	}
	if len(batch) > 0 {
		if _, err := w.file.WriteAt(batch, batchOff); err != nil {
			return err
		}
	}

	// Only advance nFrame and checksums after successful write. If
	// WriteAt fails (disk full, I/O error), the WAL state remains at
	// the pre-write position so subsequent writes use the correct
	// offset and checksum chain.
	//
	// Use nAppended, not len(pages): reused frames don't advance the
	// append cursor. The running checksums (s1, s2) already reflect
	// only appended frames because the reuse branch skipped the
	// accumulation via `continue`.
	w.nFrame.Store(nf + nAppended)
	w.cksum1 = s1
	w.cksum2 = s2

	// Batch update walIndex for APPENDED frames only — reused frames
	// already have their hash entries at the reused index (setBatch
	// would overwrite with the wrong frame number otherwise). A full /
	// over-probed SHM hash segment surfaces as ErrCorrupt here, aborting
	// the commit before mxFrame/mxCommitFrame advance (mirrors C's
	// walFrames loop stopping on SQLITE_CORRUPT, wal.c:4229-4257).
	if nAppended > 0 {
		if err := w.index.setBatch(appended, startFrame, commit); err != nil {
			return err
		}
	}

	// Invariant (defense-in-depth): every physically-appended frame must be
	// registered in the wal-index. A shortfall means a frame — typically the
	// force-appended commit frame — was dropped from the index batch, which
	// desyncs mxCommitFrame and silently corrupts crash recovery (committed
	// data lost). Fail the write loudly instead. registered maxFrame and the
	// physical append cursor w.nFrame must agree after every writeFrames.
	if mf := w.index.maxFrame.Load(); mf < w.nFrame.Load() {
		return fmt.Errorf("btree: wal-index frame desync: registered maxFrame=%d < %d frames written (dropped frame)", mf, w.nFrame.Load())
	}

	if commit {
		// Rewrite checksum chain if any frame was overwritten by in-tx
		// reuse. Must happen BEFORE fdatasync so the durable state has
		// a consistent chain — matches SQLite wal.c:4152-4156 where
		// walRewriteChecksums is called before the commit-time sync.
		if w.iReCksum > 0 {
			if err := w.rewriteChecksums(nf + nAppended); err != nil {
				return err
			}
		}

		if !w.noCommitSync {
			if err := w.syncFile(); err != nil {
				return err
			}
		}
		if f := testCommitPublishErrHook; f != nil {
			if err := f(); err != nil {
				return err
			}
		}
		// Advance the committed position AFTER fdatasync, frame and size in
		// one store, so in-process readers only see committed frames once
		// they are durable on disk, and a commit that fails before this
		// point leaves both as they were. This matches SQLite, where the
		// private header's mxFrame and nPage move together after the sync
		// (wal.c:4203, 4238-4250).
		mxCommit := w.index.maxFrame.Load()
		w.index.mxCommitFrame.StorePos(mxCommit, w.committedSize(dbSize))
		if w.inProcess && w.onPublish != nil {
			w.onPublish(w.index.synthHdr(w.index.mxCommitFrame.LoadPos()))
		}
		if !w.inProcess {
			_, nPage := w.index.mxCommitFrame.LoadPos()
			if testRestartLogHook != nil {
				testRestartLogHook("publish")
			}
			// The commit's header replaces the one this writer began from,
			// or the restart header it published since (writerHdr), and
			// counts one more transaction (pWal->hdr.iChange++, wal.c:4245).
			replaced := w.writerHdr
			if err := w.publishHeader(&replaced, false, replaced.iChange+1, mxCommit, nPage,
				[2]uint32{w.cksum1, w.cksum2},
				[2]uint32{w.header.salt1, w.header.salt2}); err != nil {
				return err
			}
			// Snapshot the header we just wrote so beginWrite can detect
			// external state changes without false positives from our own
			// commits (53f68eb fix).
			w.writerHdr = w.index.hdr
			if w.onPublish != nil {
				w.onPublish(w.index.hdr)
			}
		}
	}

	return nil
}

// leastArena is the size of an arena that no commit needed larger: 256 pages,
// and 1 MB at least.
func (w *wal) leastArena() int {
	return max(1<<20, int(w.pageSize)*256)
}

// writeFramesMem is the fast in-memory path for writeFrames.
// No file I/O, no checksums -- just copy page data into a pre-allocated arena.
// Acquires w.mu to synchronize with readFrame which reads w.memFrames.
// nFrame is updated atomically after the slice is populated, ensuring readers
// only see the new nFrame after the memFrames data is visible.
//
// BEGIN ENCRYPTION
// InMemory mode skips encryption per encryption.md §7: encryption protects
// data at rest, and an InMemory DB has no on-disk file to protect. The WAL
// memory arena stays plaintext, readFrame's in-memory branch returns
// plaintext, and checkpoint to masterStore is also plaintext. If a codec
// is installed with an InMemory DB, ReservedSpace still accounts for
// per-page overhead (so page format stays consistent with a future
// serialization) but the codec itself is not invoked on this fast path.
// END ENCRYPTION
// DRIFT: InMemory+NoSync WAL stores page data in arena, skipping checksums entirely; no disk persistence See docs/btree/NOTES.md#old-drift-inmemory-wal-skips-checksums
func (w *wal) writeFramesMem(pages []*page, commit bool, dbSize uint32) error {
	// See if these frames can go to the start of the log (wal.c:4067-4072).
	// In a call of its own, so that w.mu is released if it unwinds; the
	// writer is the only one to change what restartCandidate reads.
	if w.restartCandidate() {
		if err := func() error {
			w.mu.Lock()
			defer w.mu.Unlock()
			return w.restartLogLocked()
		}(); err != nil {
			return err
		}
	}

	w.mu.Lock()

	nf := w.nFrame.Load()
	nMem := len(w.memFrames)
	startFrame := nf + 1
	pageSz := int(w.pageSize)

	// iFirst — first frame written by the current tx. Same logic as
	// disk-mode writeFrames; reuse only allowed for frames in this tx,
	// looked up among the frames indexed before this call (ceiling nf).
	iFirst := w.index.mxCommitFrame.LoadLocal() + 1
	canReuse := iFirst != 0 && iFirst <= nf

	// Ensure arena has enough space for all pages in this batch (worst
	// case: no reuse). We may over-reserve when reuse fires; that's fine
	// — the arena recycles across txs.
	needed := len(pages) * pageSz
	if w.memArenaOff+needed > len(w.memArena) {
		w.memArena = make([]byte, max(w.leastArena(), needed))
		w.memArenaOff = 0
	}

	var nAppended uint32
	appended := make([]*page, 0, len(pages))
	for i, p := range pages {
		isLast := i == len(pages)-1

		// Reuse check — same semantics as disk-mode writeFrames.
		if !(commit && isLast) && canReuse {
			iWrite, err := w.index.getInTxRange(p.pgno, nf, iFirst)
			if err != nil {
				// Return as the file path does: nFrame not advanced and
				// w.mu released. The frames this call appended go too; the
				// file path's are overwritten by the next append, but here
				// the next append would come after them.
				w.memFrames = w.memFrames[:nMem]
				w.mu.Unlock()
				return err
			}
			if iWrite > 0 {
				// Overwrite the existing memFrame slot in place.
				// memFrames is 0-indexed; frames are 1-indexed.
				copy(w.memFrames[iWrite-1].data, p.data)
				continue
			}
		}

		// Fresh append — slice page data from the arena.
		dataCopy := w.memArena[w.memArenaOff : w.memArenaOff+pageSz]
		w.memArenaOff += pageSz
		copy(dataCopy, p.data)

		var dbSizeField uint32
		if commit && isLast {
			dbSizeField = dbSize
		}

		w.memFrames = append(w.memFrames, memFrame{
			pgno:   p.pgno,
			dbSize: dbSizeField,
			data:   dataCopy,
		})
		appended = append(appended, p)
		nAppended++
	}

	// Store nFrame while still holding the lock so readers see consistent
	// memFrames slice + nFrame via their RLock.
	w.nFrame.Store(nf + nAppended)
	w.mu.Unlock()

	// Batch update walIndex for APPENDED frames only — `appended` was
	// recorded inline in the write loop above (never re-derived), so the
	// force-appended commit frame is always present. A full / over-probed
	// SHM hash segment surfaces as ErrCorrupt here, aborting the commit
	// before mxFrame/mxCommitFrame advance (mirrors C's walFrames loop
	// stopping on SQLITE_CORRUPT, wal.c:4229-4257).
	if nAppended > 0 {
		if err := w.index.setBatch(appended, startFrame, commit); err != nil {
			return err
		}
	}

	// Invariant (defense-in-depth): registered maxFrame must cover every
	// physically-appended frame; a shortfall = a dropped (commit) frame =
	// silent recovery corruption. See disk-path writeFrames for rationale.
	if mf := w.index.maxFrame.Load(); mf < w.nFrame.Load() {
		return fmt.Errorf("btree: wal-index frame desync (mem): registered maxFrame=%d < %d frames written (dropped frame)", mf, w.nFrame.Load())
	}

	if commit {
		if f := testCommitPublishErrHook; f != nil {
			if err := f(); err != nil {
				return err
			}
		}
		// Advance the committed position, frame and size in one store, so
		// readers see the committed frames and their size together.
		mxCommit := w.index.maxFrame.Load()
		w.index.mxCommitFrame.StorePos(mxCommit, w.committedSize(dbSize))
		if w.onPublish != nil {
			w.onPublish(w.index.synthHdr(w.index.mxCommitFrame.LoadPos()))
		}
	}

	return nil
}

// BEGIN ENCRYPTION

// readFrameRaw reads frame `frame` into buf without invoking the codec.
// For file-backed WALs that means the on-disk ciphertext-with-trailer
// bytes; for in-memory WALs the bytes are already plaintext (no codec
// is invoked on the in-memory write path either — see writeFramesMem).
//
// Used by the VerifyIntegrity sweep, which needs the post-Encrypt bytes
// to verify the trailer (cksum) or attempt decrypt (AEAD). Concurrency
// contract matches readFrame.
func (w *wal) readFrameRaw(frame uint32, buf []byte) error {
	if frame == 0 {
		return errWalFrameRange
	}
	// Test-only fault-injection hook, shared with readFrame; see
	// walReadFrameFaultHook.
	if hook := walReadFrameFaultHook.Load(); hook != nil {
		if err := (*hook)(frame); err != nil {
			return err
		}
	}
	nf := w.nFrame.Load()
	if w.inMemory {
		if frame > nf {
			return errWalFrameRange
		}
		w.mu.RLock()
		idx := frame - 1
		if idx < uint32(len(w.memFrames)) {
			copy(buf[:w.pageSize], w.memFrames[idx].data)
			w.mu.RUnlock()
			return nil
		}
		w.mu.RUnlock()
		return errWalFrameRange
	}
	// A closed log first: it holds no frame, whatever the count says.
	if w.file == nil {
		return ErrClosed
	}
	if w.inProcess && frame > nf {
		return errWalFrameRange
	}
	frameSize := int64(walFrameSize) + int64(w.pageSize)
	offset := int64(walHeaderSize) + int64(frame-1)*frameSize + walFrameSize
	if n, err := w.file.ReadAt(buf[:w.pageSize], offset); err != nil || n < int(w.pageSize) {
		if err = frameReadResult(int(w.pageSize), n, err); err != nil {
			return err
		}
	}
	return nil
}

// frameReadErr is the error of a failed read of a frame from the WAL file,
// err. A short read (the file ends before the frame) is ErrWALShortRead:
// the wal-index points at a frame the file does not hold, as SQLite's read
// gives SQLITE_IOERR_SHORT_READ (sqlite3WalReadFrame returns
// sqlite3OsRead's result, wal.c:3649-3664; unixRead), and the read's own
// error stays in the chain (io.EOF, or io.ErrUnexpectedEOF), as
// SQLITE_IOERR_SHORT_READ is a kind of SQLITE_IOERR. Any other failure of
// the read is returned as it is: an I/O error says nothing about the log's
// content. Every read of a frame outside recovery goes through it
// (frameReadResult): the page readers, the checkpoint's (walCheckpoint
// returns sqlite3OsRead's code, wal.c:2311-2312) and a commit's reread of
// the frames whose checksums it rewrites (walRewriteChecksums keeps it,
// wal.c:4002, 4010). Recovery's reads, which rebuild the wal-index from
// the log within the file's size, do not (recoveryReadErr).
func frameReadErr(err error) error {
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return fmt.Errorf("%w: %w", ErrWALShortRead, err)
	}
	return err
}

// frameReadResult judges a read of size bytes of a WAL frame that did not
// return them all with no error: ReadAt returned n bytes and err. The
// readers call it only then. All size bytes with io.EOF, which ReadAt may
// return for a read that ends at the end of the file, are a read that
// succeeded: nil. Fewer are a short read, whatever ReadAt said with them
// (frameReadErr): of its io.EOF, or of io.ErrUnexpectedEOF when it gave no
// error, as a file system that returns a short count with no error does
// (io.ReaderAt does not allow it). Any other error is returned as it is.
func frameReadResult(size, n int, err error) error {
	if n >= size && (err == nil || errors.Is(err, io.EOF)) {
		return nil
	}
	if err == nil {
		err = io.ErrUnexpectedEOF
	}
	return frameReadErr(err)
}

// recoveryReadErr judges a read by recovery, of size bytes of the log's
// header or of a frame, that did not return them all with no error:
// ReadAt returned n bytes and err. All size bytes with io.EOF are a read
// that succeeded: nil. Recovery reads only within the file's size it took
// under its locks, so a read that returns fewer came up short on its own:
// the read's error, io.ErrUnexpectedEOF when it gave none. It is not
// ErrWALShortRead, a wal-index that points past the end of the log, whose
// remedy, closing every handle so that recovery rebuilds the index, is
// what failed here. walIndexRecover returns the read's code
// (wal.c:1429-1431, 1502-1503).
func recoveryReadErr(size, n int, err error) error {
	if n >= size && (err == nil || errors.Is(err, io.EOF)) {
		return nil
	}
	if err == nil {
		err = io.ErrUnexpectedEOF
	}
	return err
}

// errWalFrameRange is the error of a frame read the wal-index cannot have
// asked for: frame 0, a frame above the count of a log only this process
// writes (in memory, or in the in-process mode), an in-memory frame that is
// not there. A bug, not a state of the files: it matches no exported error.
var errWalFrameRange = errors.New("btree: WAL frame outside the log (internal error)")

// END ENCRYPTION

// walReadFrameFaultHook is a test-only fault-injection point for
// wal.readFrame, wal.readFrameRaw, and pager.readWalFrameData. It is nil in
// production so the only cost on the read path is a single atomic pointer
// load. Tests install a hook via
// setWalReadFrameFaultHook to force a frame-read failure for a chosen frame
// and exercise the error-propagation contract of the pager getters: once the
// wal-index resolves a frame, a read failure must surface as the page-get
// error, never fall through to the older DB-file copy (drift-6 in
// docs/btree/NOTES.md, RESOLVED). The hook receives the
// frame number and returns a non-nil error to fail that read.
var walReadFrameFaultHook atomic.Pointer[func(frame uint32) error]

// setWalReadFrameFaultHook installs (fn != nil) or clears (fn == nil) the
// test-only readFrame fault-injection hook. Test-only.
func setWalReadFrameFaultHook(fn func(frame uint32) error) {
	if fn == nil {
		walReadFrameFaultHook.Store(nil)
		return
	}
	walReadFrameFaultHook.Store(&fn)
}

// readFrame reads the page data for a given frame number.
// For the file-based path, only an atomic load of nFrame is needed (WAL frames
// on disk are immutable once written). For the memFrames path, RLock protects
// the slice from concurrent append by writeFramesMem.
//
// When the codec is installed, scratchBuf (if non-nil) is used as the
// decryption scratch to avoid a per-call allocPageBuffer/freePageBuffer
// round-trip. scratchBuf must be at least w.pageSize bytes and must not
// alias buf. aeadScratchBuf (if non-nil) holds the nonce/AAD buffers to
// keep them off-heap. Callers that pass nil for either get a per-call
// alloc (rare paths).
//
// readFrame takes the page number from the frame header, for tests that read
// a frame directly; the pager reads go through readFramePage.
func (w *wal) readFrame(frame uint32, buf, scratchBuf []byte, aeadScratchBuf *aeadScratch) error {
	return w.readFramePage(frame, 0, buf, scratchBuf, aeadScratchBuf)
}

// readFramePage is readFrame for the page the caller resolved frame for:
// pgno binds the codec's AAD, so the content read is the only I/O
// (sqlite3WalReadFrame, wal.c:3649). pgno 0 reads it from the frame header.
func (w *wal) readFramePage(frame, pgno uint32, buf, scratchBuf []byte, aeadScratchBuf *aeadScratch) error {
	return w.readFramePageHook(frame, pgno, buf, scratchBuf, aeadScratchBuf, w.onIntegrityError)
}

// readFramePageHook is readFramePage with the integrity hook a failed
// decrypt is reported to. Every read passes the database's hook, except
// the reads by which an open proves its key (pager.readPage1AtOpen), whose
// failures are not yet known to be damage.
func (w *wal) readFramePageHook(frame, pgno uint32, buf, scratchBuf []byte, aeadScratchBuf *aeadScratch, onError integrityHook) error {
	if frame == 0 {
		return errWalFrameRange
	}
	// Test-only fault-injection hook. nil in production (zero overhead beyond
	// a pointer load). When set, a non-nil return forces readFrame to fail for
	// the given frame, exercising the pager getters' error-propagation
	// contract (drift-6, RESOLVED — see walReadFrameFaultHook).
	if hook := walReadFrameFaultHook.Load(); hook != nil {
		if err := (*hook)(frame); err != nil {
			return err
		}
	}
	nf := w.nFrame.Load()
	// Fast path: read from in-memory frames (needs RLock for slice access).
	// Use the immutable inMemory flag instead of checking the mutable memFrames
	// slice header to avoid a data race with writeFramesMem's append.
	if w.inMemory {
		if frame > nf {
			return errWalFrameRange
		}
		w.mu.RLock()
		idx := frame - 1
		if idx < uint32(len(w.memFrames)) {
			copy(buf[:w.pageSize], w.memFrames[idx].data)
			w.mu.RUnlock()
			return nil
		}
		w.mu.RUnlock()
		return errWalFrameRange
	}
	// A closed log first: it holds no frame, whatever the count says.
	if w.file == nil {
		return ErrClosed
	}
	// File path: in multi-process mode, a peer may have committed frames beyond
	// our process-local nFrame. In that case, do not reject the frame number up
	// front — attempt the immutable file read directly and let ReadAt validate
	// whether the frame exists on disk.
	if w.inProcess && frame > nf {
		return errWalFrameRange
	}
	frameSize := int64(walFrameSize) + int64(w.pageSize)
	offset := int64(walHeaderSize) + int64(frame-1)*frameSize + walFrameSize
	if n, err := w.file.ReadAt(buf[:w.pageSize], offset); err != nil || n < int(w.pageSize) {
		// Multi-process: a stale nFrame view may have let us try to read
		// past the peer's actual WAL tail (frameReadErr).
		if err = frameReadResult(int(w.pageSize), n, err); err != nil {
			return err
		}
	}
	// BEGIN ENCRYPTION
	// Decrypt frame payload if a codec is installed. The page number binds
	// into AAD; without one from the caller it comes from the frame header,
	// which lives at offset - walFrameSize.
	if w.codec != nil {
		if pgno == 0 {
			var perr error
			if pgno, perr = w.readFramePgno(frame); perr != nil {
				return perr
			}
		}
		scratch := scratchBuf
		ownScratch := false
		if scratch == nil {
			scratch = allocPageBuffer(int(w.pageSize), false)
			ownScratch = true
		}
		aeadS := aeadScratchBuf
		if aeadS == nil {
			aeadS = new(aeadScratch)
		}
		plain, derr := decryptPageWithCodec(w.codec, scratch, buf[:w.pageSize], pgno, aeadS, onError)
		if derr != nil {
			if ownScratch {
				freePageBuffer(scratch, false)
			}
			return fmt.Errorf("btree: WAL decrypt frame %d (pgno %d): %w", frame, pgno, derr)
		}
		copy(buf[:w.pageSize], plain)
		if ownScratch {
			freePageBuffer(scratch, false)
		}
	}
	// END ENCRYPTION
	return nil
}

// BEGIN ENCRYPTION

// readFramePgno returns the page number encoded in the frame header at
// position (frame-1). Only called on the file-backed path; the caller
// must have validated frame >= 1 and frame <= nFrame.
func (w *wal) readFramePgno(frame uint32) (uint32, error) {
	frameSize := int64(walFrameSize) + int64(w.pageSize)
	headerOffset := int64(walHeaderSize) + int64(frame-1)*frameSize
	var hdr [4]byte
	if n, err := w.file.ReadAt(hdr[:], headerOffset); err != nil || n < len(hdr) {
		if err = frameReadResult(len(hdr), n, err); err != nil {
			return 0, err
		}
	}
	return binary.BigEndian.Uint32(hdr[:4]), nil
}

// END ENCRYPTION

// beginRead acquires a shared read lock on a reader slot and returns the
// current max frame number for snapshot isolation plus the slot number.
// Reader slot rotation (like SQLite):
//   - Slot 0: used when nBackfill == maxFrame (read everything from DB, skip WAL)
//   - Slots 1-4: used for readers that need WAL frames. Best slot is the one
//     with the largest readmark <= current maxFrame.
func (w *wal) beginRead() (maxFrame uint32, slot int, err error) {
	_, maxFrame, _, slot, err = w.beginReadHdr()
	return maxFrame, slot, err
}

// beginReadHdr is beginRead plus the exact WAL header snapshot used to claim
// the reader slot. The caller can thread this hdr into BUSY_SNAPSHOT checks so
// beginWrite compares against the same snapshot that beginRead actually used.
//
// minFrame is the snapshot's checkpoint-frontier floor for WAL lookups,
// captured at slot-claim time exactly like SQLite's pWal->minFrame
// (wal.c:3253). For slot-0 readers it is maxFrame+1 (an empty WAL range:
// the WAL is fully backfilled, so the reader serves everything from the DB
// file — C expresses this as the readLock==0 short-circuit in walFindFrame,
// wal.c:3538). This must stay fixed for the life of the read transaction: a
// peer's checkpoint-RESTART may recycle frame numbers, and a live
// nBackfill-derived floor would let NEW-generation frames pass the OLD
// snapshot's maxFrame bound (observed as torn overflow chains in the
// cross-process reader test).
//
// A read begin waits out a peer's recovery (ErrBusyRecovery) through the
// busy handler, with a count of its own. See beginReadHdrBusy.
func (w *wal) beginReadHdr() (hdr WalIndexHdr, maxFrame, minFrame uint32, slot int, err error) {
	busy := beginBusy{xBusy: w.busyHandler}
	return w.beginReadHdrBusy(&busy)
}

// beginReadHdrBusy is beginReadHdr under the busy state of the begin it is
// part of. ErrBusyRecovery (SQLITE_BUSY_RECOVERY: another connection is
// rebuilding the wal-index, wal.c:3084-3108) goes to the busy handler, which
// backs off until the recovery is done or the begin's budget is spent;
// recovery of a large WAL takes longer than the WAL retry loop waits. SQLite
// invokes the handler from sqlite3BtreeBeginTrans (btree.c:3730-3737); here
// the loop sits at the WAL read begin, which every begin goes through,
// including the open-time read of page 1. A nil busy makes one attempt and
// returns ErrBusyRecovery: DB.BeginWriteContext retries it from its own
// loop, the one loop of a write begin.
// DRIFT: the busy loop for a recovery in progress runs at the WAL read begin; C runs it in sqlite3BtreeBeginTrans See docs/btree/NOTES.md#drift-2026-11-11-1-attached-wal-index-recovery
func (w *wal) beginReadHdrBusy(busy *beginBusy) (hdr WalIndexHdr, maxFrame, minFrame uint32, slot int, err error) {
	for {
		hdr, maxFrame, minFrame, slot, err = w.beginReadHdrRetry()
		if busy == nil || !errors.Is(err, ErrBusyRecovery) || !busy.retry() {
			return hdr, maxFrame, minFrame, slot, err
		}
	}
}

// beginReadHdrRetry is one read begin attempt with walTryBeginRead's
// WAL_RETRY loop around it.
func (w *wal) beginReadHdrRetry() (hdr WalIndexHdr, maxFrame, minFrame uint32, slot int, err error) {
	// SQLite uses no *pChanged output signal — pWal->hdr already reflects the
	// current SHM state after walIndexReadHdr(). Our per-connection caches are
	// invalidated via dataVersion in DB.beginRead(), not via a signal from
	// tryBeginRead.
	for cnt := 1; ; cnt++ {
		if !walRetryPause(cnt) {
			return WalIndexHdr{}, 0, 0, 0, ErrProtocol
		}
		hdr, maxFrame, minFrame, slot, err = w.tryBeginReadHdr()
		if !errors.Is(err, errWALRetry) {
			return hdr, maxFrame, minFrame, slot, err
		}
	}
}

// walRetryProtocolLimit is WAL_RETRY_PROTOCOL_LIMIT (wal.c:2943).
const walRetryProtocolLimit = 100

// walRetrySleep is the sleep of a WAL_RETRY loop. Tests replace it.
var walRetrySleep = time.Sleep

// walRetryPause runs before attempt cnt (the first is 1) of a WAL_RETRY
// loop and reports whether the attempt is to be made: the head of
// walTryBeginRead (wal.c:3042-3070), which counts the attempt, gives up
// with SQLITE_PROTOCOL once the count is past WAL_RETRY_PROTOCOL_LIMIT, and
// otherwise sleeps and then reads the header. So every pause is followed by
// an attempt, there are at most 100 attempts, and no pause after the last.
//
//	attempts 2..5:    no sleep (here: a Gosched, see below)
//	attempts 6..9:    1 µs
//	attempts 10..100: (cnt-9)² × 39 µs (323 ms before the 100th)
//
// The total is under 10 s. Before attempts 2..5 SQLite retries at once; here
// the goroutine yields, because the holder of the lock may be a goroutine of
// this process waiting for the processor.
func walRetryPause(cnt int) bool {
	if cnt <= 1 {
		return true
	}
	if cnt > walRetryProtocolLimit {
		return false
	}
	if testWalRetryHook != nil {
		testWalRetryHook(cnt - 2) // the retries so far, counted from 0
	}
	if cnt <= 5 {
		runtime.Gosched()
		return true
	}
	nDelay := time.Microsecond
	if cnt >= 10 {
		d := cnt - 9
		nDelay = time.Duration(d*d*39) * time.Microsecond
	}
	walRetrySleep(nDelay)
	return true
}

// tryBeginReadHdr attempts to acquire a reader slot and returns the current
// max frame number plus the exact WAL header snapshot used to choose/validate
// the reader slot. Returns errWALRetry if the WAL state changed between
// reading metadata and acquiring the lock, signaling the caller to retry.
//
// The slot-0 read paths (both in-process and multi-process below) take the
// read-0 lock and return WITHOUT writing aReadMark[0]: that mark is a fixed 0
// sentinel meaning "read nothing from the WAL" and must stay 0, matching
// SQLite's walTryBeginRead slot-0 fast path (wal.c:3136-3157) and its
// aReadMark[0]==0 invariant (wal.c:2159,361).
func (w *wal) tryBeginReadHdr() (hdr WalIndexHdr, maxFrame, minFrame uint32, slot int, err error) {
	if w.inProcess || w.inMemory {
		return w.tryBeginReadInProcessHdr()
	}
	return w.tryBeginReadMultiProcessHdr()
}

// tryBeginReadInProcessHdr handles the in-process/in-memory path where all state
// is in process-local atomics. There are no cross-PROCESS SHM races, but an
// INTERNAL concurrent checkpoint (auto-checkpoint from Commit via
// pager.tryCheckpoint, or DB.Checkpoint) runs WITHOUT pager.mu and can advance
// mxCommitFrame / nBackfill and grab+clear free reader slots while a reader is
// mid-acquire. The fresh-slot claim publishes a mark equal to mxFrame under
// the exclusive lock; the slot-0 fast path publishes none (slot 0's mark is a
// fixed sentinel), and the slot-REUSE branch keeps the one it found. Every
// branch re-validates mxCommitFrame, nBackfill, the restart count and — where
// it holds a slot of its own — the slot's mark after taking the shared lock,
// and returns errWALRetry if any moved (mirrors SQLite walTryBeginRead's
// post-lock re-check of aReadMark[mxI], wal.c:3253-3259). On retry the
// nBackfill==mxFrame slot-0 fast path stays safe.
func (w *wal) tryBeginReadInProcessHdr() (hdr WalIndexHdr, maxFrame, minFrame uint32, slot int, err error) {
	// The restart count before the frame numbers (reset zeroes them with the
	// count odd), and checked again with them after the lock: a restart in
	// between would pair one generation's frame numbers with another's key.
	restarts := w.index.restarts.Load()
	if restarts&1 != 0 {
		return WalIndexHdr{}, 0, 0, 0, errWALRetry
	}
	if testInProcessReadSnapshotHook != nil {
		testInProcessReadSnapshotHook()
	}
	// The frame ceiling and the page count from one load: the snapshot's
	// size is that of the commit it ends at (sqlite3WalDbsize,
	// wal.c:3669-3674), never what an open write transaction has made of it.
	mxFrame, nPage := w.index.mxCommitFrame.LoadPos()
	nBackfill := w.index.nBackfill.Load()
	if testInProcessFramesReadHook != nil {
		testInProcessFramesReadHook()
	}
	hdr = WalIndexHdr{isInit: 1, mxFrame: mxFrame, nPage: nPage, iChange: restarts}
	revalidate := func() bool {
		f, n := w.index.mxCommitFrame.LoadPos()
		return f == mxFrame && n == nPage && w.index.nBackfill.Load() == nBackfill &&
			w.index.restarts.Load() == restarts
	}

	if mxFrame == 0 || nBackfill == mxFrame {
		err := w.index.lock(lockRead0, lockShared)
		if err == nil {
			if !revalidate() {
				// A restart in between: the content (the file alone) would
				// be right, the key — the old frame numbers with the new
				// count, or the other way round — would match the new
				// generation's commits.
				_ = w.index.unlock(lockRead0, lockShared)
				return WalIndexHdr{}, 0, 0, 0, errWALRetry
			}
			// Slot 0's read mark is a fixed sentinel that must stay 0 (set at
			// wal.go:1900): it pins frame 0, i.e. "read nothing from the WAL".
			// SQLite's walTryBeginRead slot-0 fast path (wal.c:3136-3157) takes
			// WAL_READ_LOCK(0) and returns WITHOUT writing aReadMark[0], relying on
			// the invariant aReadMark[0]==0 (wal.c:2159,361). The returned maxFrame
			// comes from the local mxFrame snapshot, and no reader/checkpointer scan
			// consults slot 0 (all loops start at i=1), so no write is needed here.
			// minFrame = mxFrame+1: a slot-0 reader reads nothing from the WAL
			// (C's readLock==0 short-circuit, wal.c:3538), which keeps it immune
			// to a concurrent WAL restart recycling frame numbers.
			return hdr, mxFrame, mxFrame + 1, 0, nil
		}
		if !errors.Is(err, ErrBusy) {
			return WalIndexHdr{}, 0, 0, 0, err
		}
		// Read-0 held exclusive: a checkpoint backfilling. On to the slots,
		// as SQLite does (wal.c:3158-3160); a mark there caps the backfill.
	}

	bestSlot := -1
	bestMark := uint32(0)
	for i := 1; i <= 4; i++ {
		mark := w.index.aReadMark[i].Load()
		if mark != readMarkNotUsed && mark <= mxFrame && mark > bestMark {
			bestSlot = i
			bestMark = mark
		}
	}

	// claim takes a free slot for this snapshot's mark; ok reports that it
	// returned a result (a begin, or a retry), false when every slot was
	// held. The mark is claimed under the exclusive lock, before the slot is
	// shared, as SQLite does (wal.c:3184-3199) and the multi-process path
	// below: a checkpoint skips a slot whose mark is unused, and a mark
	// stored once the slot is shared would let one backfill past this
	// snapshot in between — and two readers sharing the slot would
	// overwrite each other's.
	claimed := false
	claim := func() (WalIndexHdr, uint32, uint32, int, error, bool) {
		claimed = true
		for i := 1; i <= 4; i++ {
			lockSlot := lockRead0 + i
			if err := w.index.lock(lockSlot, lockExclusive); err != nil {
				continue
			}
			w.index.aReadMark[i].Store(mxFrame)
			_ = w.index.unlock(lockSlot, lockExclusive)
			if err := w.index.lock(lockSlot, lockShared); err != nil {
				return WalIndexHdr{}, 0, 0, 0, errWALRetry, true
			}
			if testInProcessFreshSlotHook != nil {
				testInProcessFreshSlotHook()
			}
			// Post-lock re-validation: a checkpoint, a restart and a commit
			// can all land between the lock-free snapshot and this lock, and
			// the window would then span the new generation's frames under
			// the old key; a checkpoint could also have cleared the mark
			// while the slot was free.
			if !revalidate() || w.index.aReadMark[i].Load() != mxFrame {
				_ = w.index.unlock(lockSlot, lockShared)
				return WalIndexHdr{}, 0, 0, 0, errWALRetry, true
			}
			return hdr, mxFrame, nBackfill + 1, i, nil, true
		}
		return WalIndexHdr{}, 0, 0, 0, nil, false
	}

	if bestSlot == -1 || bestMark < mxFrame {
		// No slot holds this snapshot's mark: a free one for it first.
		// Reusing a slot whose mark is lower would hold the checkpoint at
		// that mark for as long as readers overlap on the slot, and the
		// WAL would never restart.
		if hdr, maxFrame, minFrame, slot, err, ok := claim(); ok {
			return hdr, maxFrame, minFrame, slot, err
		}
	}

	if bestSlot != -1 {
		lockSlot := lockRead0 + bestSlot
		if testInProcessReuseSlotHook != nil {
			testInProcessReuseSlotHook()
		}
		err := w.index.lock(lockSlot, lockShared)
		if err != nil && !claimed {
			// The slot held exclusive for an instant (a checkpointer's
			// per-slot lock, a claim): a free one instead.
			if hdr, maxFrame, minFrame, slot, err, ok := claim(); ok {
				return hdr, maxFrame, minFrame, slot, err
			}
		}
		if err == nil {
			// Post-lock re-validation. An internal concurrent checkpoint
			// (auto-checkpoint from Commit / DB.Checkpoint) runs WITHOUT
			// pager.mu and may, between our lock-free scan above and the
			// shared-lock acquisition here, advance mxCommitFrame and/or
			// nBackfill (and exclusively grab+clear a now-free reader slot).
			// The reused slot's stored mark may then lag our snapshot
			// (endRead never resets a slot's mark), so a checkpointer that
			// read that under-reported mark could backfill frames past the
			// snapshot this slot still pins. Mirror SQLite walTryBeginRead's
			// post-lock re-check (wal.c:3253-3259): the counters, and the
			// mark — a checkpoint may have reset a free slot to unused, or a
			// reader of another generation's frame numbers stored its own,
			// and a checkpoint respects a slot by its mark, not by its
			// holder. A mark below mxFrame is fine: it only holds the
			// checkpoint below the snapshot.
			if !revalidate() || w.index.aReadMark[bestSlot].Load() != bestMark {
				_ = w.index.unlock(lockSlot, lockShared)
				return WalIndexHdr{}, 0, 0, 0, errWALRetry
			}
			return hdr, mxFrame, nBackfill + 1, bestSlot, nil
		}
	}

	if err := w.index.lock(lockRead0, lockShared); err != nil {
		// Slot 0 fallback also busy: every slot 1..4 was busy AND slot 0
		// is busy too. Convert to errWALRetry so beginReadHdr loops.
		// Mirrors the multi-process site's SQLite wal.c:3200-3203
		// conversion. In InProcess mode this is rare (process-local
		// locks rarely race) but kept symmetric.
		if errors.Is(err, ErrBusy) {
			return WalIndexHdr{}, 0, 0, 0, errWALRetry
		}
		return WalIndexHdr{}, 0, 0, 0, err
	}
	// Slot 0 fallback: like the fast path above, do not write aReadMark[0].
	// It is a fixed 0 sentinel (wal.go:1900); the returned maxFrame comes from
	// the local mxFrame snapshot. Matches SQLite walTryBeginRead (wal.c:3136-3157).
	// minFrame = nBackfill+1 (NOT mxFrame+1): unlike the fast path, mxFrame >
	// nBackfill here, so the WAL must still be consulted.
	//
	// Post-lock re-validation, mirroring the slot-reuse branch above and C's
	// own READ_LOCK(0) re-check (walTryBeginRead memcmps the live header after
	// taking the lock and returns WAL_RETRY on change, wal.c:3136-3139).
	// Between the lock-free snapshot and this read-0 acquisition, a checkpoint
	// may have completed backfill (releasing read-0), and a TRUNCATE
	// checkpoint or a writer — both lock only slots 1-4 — may then have
	// started the log over and recycled frame numbers; the stale [minFrame, maxFrame] window
	// would then match new-generation frames in walIndex.get. A change in
	// either counter means the snapshot may span such a reset → drop the lock
	// and retry with fresh values.
	if !revalidate() {
		_ = w.index.unlock(lockRead0, lockShared)
		return WalIndexHdr{}, 0, 0, 0, errWALRetry
	}
	// Once validated: with nBackfill < mxFrame, backfill has work left and
	// must take read-0 exclusive (blocked by our shared hold), so nBackfill
	// cannot advance — and no restart can recycle frames — while we hold
	// it; with nBackfill == mxFrame (the fast path found read-0 busy) the
	// window is empty and the file alone is read.
	return hdr, mxFrame, nBackfill + 1, 0, nil
}

// tryBeginReadMultiProcessHdr handles the multi-process path, matching SQLite's
// walTryBeginRead() (wal.c:3014-3266) step by step:
//
//  1. Read SHM header into a local copy (SQLite: walIndexReadHdr → walIndexTryHdr
//     copies SHM into pWal->hdr). We use a function-scoped local variable instead
//     of a persistent per-connection field.
//  2. Read nBackfill and aReadMark directly from SHM each time (SQLite: volatile
//     WalCkptInfo *pInfo = walCkptInfo(pWal), then AtomicLoad). We use shmNBackfill()
//     and shmReadMark() helper functions.
//  3. Claim a reader slot using exclusive lock → write readmark → unlock → shared lock.
//     Matches SQLite wal.c:3184-3199 exactly.
//  4. Re-validate after acquiring shared lock: compare live SHM header against local
//     copy AND live readmark against saved value. If either changed → WAL_RETRY.
//     Matches SQLite wal.c:3253-3259 (memcmp + AtomicLoad re-check).
//  5. Capture the snapshot minFrame (nBackfill+1) under the validated reader
//     lock and return it to the caller — the read tx threads this fixed value
//     into every WAL lookup, matching SQLite's pWal->minFrame (wal.c:3253).
//     The slot-0 path returns maxFrame+1 instead (C: readLock==0 short-circuit
//     in walFindFrame, wal.c:3538).
//
// DRIFT: reader-slot tie-break selects lowest slot; SQLite selects highest on equal marks See docs/btree/NOTES.md#drift-102-reader-slot-tie-break-selects-lowest-not-highest
func (w *wal) tryBeginReadMultiProcessHdr() (hdr WalIndexHdr, maxFrame, minFrame uint32, slot int, err error) {
	// Step 1: Read SHM header into local copy (SQLite: walIndexReadHdr → walIndexTryHdr)
	// An invalid header is repaired here, under the write lock, when no one
	// else can be writing it (indexReadHdr).
	hdr, err = w.tryReadHdr(false)
	if err != nil {
		return WalIndexHdr{}, 0, 0, 0, err
	}
	mxFrame := hdr.mxFrame

	// Step 2: Read nBackfill directly from SHM (SQLite: AtomicLoad(&pInfo->nBackfill))
	nBackfill := w.index.shmNBackfill()

	// Step 3: Slot 0 path — WAL fully checkpointed (SQLite wal.c:3128-3161).
	// On BUSY, fall through to the slot-1..4 selection path matching
	// SQLite wal.c:3158-3160:
	//   }else if( rc!=SQLITE_BUSY ){
	//     return rc;
	//   }
	// SQLite intentionally lets BUSY here flow into the read-mark loop, so
	// a reader doesn't bail out just because a checkpointer briefly holds
	// slot 0 exclusive.
	if mxFrame == 0 || nBackfill == mxFrame {
		err := w.index.lock(lockRead0, lockShared)
		if err == nil {
			walShmBarrier()
			// Re-validate: compare live SHM header against our local copy
			// (SQLite wal.c:3139: memcmp(walIndexHdr(pWal), &pWal->hdr, sizeof(WalIndexHdr)))
			// C does an unconditional raw memcmp against the validated cached
			// hdr, so an invalid/zeroed live header (!ok, e.g. a recoverer
			// mid-zeroing SHM) always differs and forces WAL_RETRY.
			if liveHdr, ok := w.index.readHeader(); !ok || liveHdr != hdr {
				_ = w.index.unlock(lockRead0, lockShared)
				return WalIndexHdr{}, 0, 0, 0, errWALRetry
			}
			// Do not write aReadMark[0]: slot 0's mark is a fixed 0 sentinel
			// (wal.go:1900) meaning "read nothing from the WAL". SQLite's
			// slot-0 fast path (wal.c:3136-3157) takes WAL_READ_LOCK(0) and
			// returns without touching aReadMark[0], relying on the invariant
			// aReadMark[0]==0 (wal.c:2159,361). The returned maxFrame comes from
			// the local hdr snapshot, and no reader/checkpointer scan reads slot
			// 0 (all loops start at i=1), so neither the SHM mark nor the
			// process-local mirror needs updating.
			// minFrame = mxFrame+1: a slot-0 reader reads nothing from the
			// WAL (C's readLock==0 short-circuit in walFindFrame, wal.c:3538).
			// This keeps the snapshot immune to a peer's WAL restart recycling
			// frame numbers mid-transaction: restart only locks slots 1-4, so
			// it can run while we hold slot 0, and new-generation frames must
			// never pass this snapshot's [minFrame, maxFrame] filter.
			return hdr, mxFrame, mxFrame + 1, 0, nil
		}
		if !errors.Is(err, ErrBusy) {
			return WalIndexHdr{}, 0, 0, 0, err
		}
		// BUSY: fall through to slot 1..4 selection below.
	}

	// Step 4: Find best reader slot 1-4 (SQLite wal.c:3168-3183)
	// Read aReadMark directly from SHM (SQLite: AtomicLoad(pInfo->aReadMark+i))
	bestSlot := -1
	bestMark := uint32(0)
	for i := 1; i <= 4; i++ {
		mark := w.index.shmReadMark(i)
		if mark != readMarkNotUsed && mark <= mxFrame && mark > bestMark {
			bestSlot = i
			bestMark = mark
		}
	}

	// Step 5: If no good slot or bestMark < mxFrame, try to claim an unused slot
	// and set its readmark to mxFrame (SQLite wal.c:3184-3199)
	if bestSlot == -1 || bestMark < mxFrame {
		for i := 1; i <= 4; i++ {
			lockSlot := lockRead0 + i
			if err := w.index.lock(lockSlot, lockExclusive); err == nil {
				w.index.shmWriteReadMark(i, mxFrame)
				w.index.aReadMark[i].Store(mxFrame) // keep process-local in sync
				bestMark = mxFrame
				bestSlot = i
				_ = w.index.unlock(lockSlot, lockExclusive)
				break
			}
		}
	}

	if bestSlot == -1 {
		// No reader slot could be claimed — every slot 1..4 is held shared
		// by a peer reader, so step 5's exclusive lock attempts all
		// returned ErrBusy. Convert to errWALRetry so the outer
		// beginReadHdr loop can spin until a slot frees up.
		// Matches SQLite wal.c:3200-3203:
		//   if( mxI==0 ){
		//     assert( rc==SQLITE_BUSY || (pWal->readOnly & WAL_SHM_RDONLY)!=0 );
		//     return rc==SQLITE_BUSY ? WAL_RETRY : SQLITE_READONLY_CANTINIT;
		//   }
		// any-store has no read-only-shm mode, so the conversion is
		// unconditional.
		return WalIndexHdr{}, 0, 0, 0, errWALRetry
	}

	// Step 6: Acquire shared lock on the chosen slot (SQLite wal.c:3206)
	lockSlot := lockRead0 + bestSlot
	if err := w.index.lock(lockSlot, lockShared); err != nil {
		return WalIndexHdr{}, 0, 0, 0, errWALRetry
	}

	// Step 7: Re-validate after lock (SQLite wal.c:3253-3259)
	// Read minFrame (nBackfill+1) from SHM, then barrier, then check header + readmark
	nBackfill = w.index.shmNBackfill()
	walShmBarrier()

	liveMark := w.index.shmReadMark(bestSlot)
	liveHdr, liveValid := w.index.readHeader()
	// C does an unconditional raw memcmp against the validated cached hdr
	// (wal.c:3255-3256), so an invalid/zeroed live header (!liveValid) always
	// differs and forces WAL_RETRY.
	if liveMark != bestMark || !liveValid || liveHdr != hdr {
		_ = w.index.unlock(lockSlot, lockShared)
		return WalIndexHdr{}, 0, 0, 0, errWALRetry
	}

	// Snapshot minFrame, captured under the validated reader lock exactly
	// like SQLite's pWal->minFrame = nBackfill+1 (wal.c:3253). The read tx
	// carries this fixed value for all its WAL lookups.
	return hdr, mxFrame, nBackfill + 1, bestSlot, nil
}

// tryReadHdr is the header step of walTryBeginRead (wal.c:3073-3108):
// indexReadHdr, with a busy lock turned into the caller's next move.
// A lock the repair of an invalid header needs is taken: a writer is
// publishing, or another connection is in recovery. SQLite probes
// WAL_RECOVER_LOCK shared to tell the two apart (wal.c:3084-3108): if the
// probe succeeds no recovery is running, so it is released and the caller
// retries from the top of its loop (errWALRetry, WAL_RETRY); if it is busy a
// recovery is in progress and the caller gets ErrBusyRecovery
// (SQLITE_BUSY_RECOVERY), which goes to the busy handler instead of the
// short retry loop; any other probe error is returned.
// muHeld: see indexReadHdrMu.
func (w *wal) tryReadHdr(muHeld bool) (WalIndexHdr, error) {
	hdr, err := w.indexReadHdrMu(false, false, muHeld)
	if err == nil || !errors.Is(err, ErrBusy) {
		return hdr, err
	}
	probeErr := w.index.lock(lockRecover, lockShared)
	if probeErr == nil {
		_ = w.index.unlock(lockRecover, lockShared)
		return WalIndexHdr{}, errWALRetry
	}
	if errors.Is(probeErr, ErrBusy) {
		return WalIndexHdr{}, ErrBusyRecovery
	}
	return WalIndexHdr{}, probeErr
}

// endRead releases the reader lock for the given slot.
func (w *wal) endRead(slot int) {
	_ = w.index.unlock(lockRead0+slot, lockShared)
}

// beginWrite acquires the exclusive write lock, with one try: BUSY is
// returned to the caller, as walBeginWriteTransaction returns it
// (wal.c:3714-3717). A transaction begin retries it from its one busy loop
// (DB.BeginWriteContext), which releases the read snapshot, backs off on the
// begin's busy count and starts the begin over.
//
// For multi-process mode, performs a BUSY_SNAPSHOT check after acquiring the
// lock: compares the caller's read snapshot (tx.walHdr, captured at BeginRead
// time) against the current SHM header. If they differ, another process
// committed since our last read, so we reject the write to prevent stale-state
// corruption. Matches sqlite3WalBeginWriteTransaction (wal.c:3700-3714).
//
// `readSnap` is the reader's snapshot. Pass zero-value hdr (isInit=0) to skip
// the BUSY_SNAPSHOT check — used by raw tests that don't hold a tx.
//
// Returns stateChanged=true if the WAL state was re-synced from SHM (indicating
// another process committed or checkpointed since the last local write).
// Callers should invalidate any stale page caches when stateChanged is true.
func (w *wal) beginWrite() (stateChanged bool, err error) {
	// Legacy entry for raw-wal tests. Passes zero snapshot → BUSY_SNAPSHOT
	// check is skipped (acceptable; these tests don't exercise the race).
	return w.beginWriteWithSnapshot(WalIndexHdr{})
}

// beginWriteWithSnapshot is the generalized form: caller supplies the
// read snapshot for the BUSY_SNAPSHOT check. See beginWrite for semantics.
func (w *wal) beginWriteWithSnapshot(readSnap WalIndexHdr) (stateChanged bool, err error) {
	if walTestHooks && w.forceBusySnapshotForTest.Load() {
		return false, ErrBusySnapshot
	}
	if err := w.index.lock(lockWrite, lockExclusive); err != nil {
		return false, err
	}
	if w.inProcess || w.inMemory {
		return false, nil
	}

	// BUSY_SNAPSHOT: compare caller's snapshot against current SHM header.
	// Only check if readSnap is populated (isInit==1); zero hdr skips.
	hdr, valid := w.index.readHeader()
	if debugTrace {
		trace("beginWriteWithSnapshot: valid=%v readSnap.init=%d readSnap.mx=%d live.mx=%d writerHdr.init=%d writerHdr.mx=%d",
			valid, readSnap.isInit, readSnap.mxFrame, hdr.mxFrame, w.writerHdr.isInit, w.writerHdr.mxFrame)
	}
	// C does an unconditional raw memcmp of the validated reader snapshot
	// (pWal->hdr == readSnap) against the live header (wal.c:3729), so an
	// invalid/zeroed live header (!valid) with a populated reader snapshot
	// also differs and yields SQLITE_BUSY_SNAPSHOT. We return before the
	// valid-gated re-sync block below, which must only read from a valid
	// live header. A zero snapshot (isInit==0, raw-wal tests) still skips.
	if readSnap.isInit != 0 && (!valid || hdr != readSnap) {
		if debugTrace {
			trace("beginWriteWithSnapshot: busy_snapshot live.mx=%d readSnap.mx=%d", hdr.mxFrame, readSnap.mxFrame)
		}
		_ = w.index.unlock(lockWrite, lockExclusive)
		return false, ErrBusySnapshot
	}

	// Re-sync WAL state from SHM header for writeFrames correctness.
	// DRIFT: explicit re-sync since nFrame/cksum1-2/salts are separate from SHM hdr. See docs/btree/NOTES.md#old-drift-multiprocess-wal-structural-drift
	if valid {
		// Detect external state change: compare current SHM header against
		// the snapshot saved after our last writeFrames commit. writerHdr
		// reflects what WE wrote, so any difference means another process
		// committed or checkpointed since then (53f68eb fix).
		// When writerHdr.isInit==0 (first write or after restart), treat as
		// state-changed to force a full re-sync.
		if w.writerHdr.isInit != 0 && hdr != w.writerHdr {
			stateChanged = true
		} else if w.writerHdr.isInit == 0 {
			stateChanged = true
		}
		if debugTrace {
			trace("beginWriteWithSnapshot: stateChanged=%v live.mx=%d writerHdr.mx=%d", stateChanged, hdr.mxFrame, w.writerHdr.mxFrame)
		}
		// If WAL was reset (mxFrame==0) or state changed externally, force
		// WAL header rewrite
		if hdr.mxFrame == 0 || stateChanged {
			w.headerOnDisk = false
		}
		w.nFrame.Store(hdr.mxFrame)
		w.cksum1 = hdr.aFrameCksum[0]
		w.cksum2 = hdr.aFrameCksum[1]
		w.header.salt1 = hdr.aSalt[0]
		w.header.salt2 = hdr.aSalt[1]
		// The committed position is the live header's, frame and size.
		w.index.mxCommitFrame.StorePos(hdr.mxFrame, hdr.nPage)
		// Re-sync maxFrame from the authoritative SHM hdr. Without this, a
		// peer's WAL reset (doResetWAL: a TRUNCATE checkpoint, or a writer's
		// restart as in SQLite's walRestartLog) that drops mxFrame back
		// to 0 leaves our local maxFrame stale at the pre-reset high-water
		// mark. setBatch's monotonic guard `if f > maxFrame.Load()` then
		// never lowers it, and writeFrames (line 1849) publishes the stale
		// value to SHM as the new commit's mxFrame — larger than the frames
		// actually written, producing ghost frame references for peer
		// readers and the "row count mismatch: got 606/602/320" signatures.
		w.index.maxFrame.Store(hdr.mxFrame)
		// Refresh the process-local copies of nBackfill, nBackfillAttempted
		// and aReadMark[], which a peer's checkpoint or restart leaves
		// behind. No decision of the multi-process mode is taken on them:
		// the lookups' minFrame, the checkpoints and the restart of the log
		// read shared memory (liveNBackfill, shmReadMark).
		w.index.shmReadCkptInfo()
		// Snapshot the re-synced header so future beginWrite calls can
		// detect external changes relative to this baseline. With pageMap
		// removed from the multi-process read path, stateChanged no longer
		// triggers a pageMap rebuild — pager-layer invalidation of the
		// writerCache / cached page 1 is handled by the caller via the
		// returned stateChanged flag.
		w.writerHdr = hdr
	}

	return stateChanged, nil
}

// endWrite releases the exclusive write lock. It takes no lock of its own:
// the writer calls it from its own goroutine, and rollbackForClose, which
// ends the transaction from Close's, calls it holding w.mu, so its store to
// iReCksum is ordered with an abandoned writer's writeFrames.
// DRIFT: journal_size_limit/mxWalSize WAL truncation unimplemented (truncateOnCommit/walLimitSize) See docs/btree/NOTES.md#drift-105-journal-size-limit-wal-truncation-feature-unimplemented
func (w *wal) endWrite() {
	// Tx boundary: any pending in-tx frame rewrite is moot. Either
	// the tx committed (rewrite happened in writeFrames and iReCksum
	// is already 0) or it rolled back (no commit will ever consume
	// the pending rewrite). Reset unconditionally so a future write
	// tx starts with a clean slate.
	w.iReCksum = 0
	_ = w.index.unlock(lockWrite, lockExclusive)
}

// authoritativeMxFrame returns the highest committed WAL frame from the most
// authoritative source available. In multi-process mode it reads the SHM header
// (written under lockWrite by any process on commit); in single-process or
// in-memory mode it uses the in-process atomic. A torn/invalid SHM header
// yields mxFrameUnknown, never the process-local count.
//
// Callers should prefer this over w.index.mxCommitFrame.LoadLocal() whenever the
// result influences truncate or WAL-reset decisions: a stale process-local
// value that undercounts a peer's committed frames can make us reset or
// truncate the WAL while those frames are still only in the WAL file,
// destroying the peer's data. Mirrors SQLite's use of pWal->hdr.mxFrame after
// walIndexReadHdr throughout wal.c (see walCheckpoint, wal.c:2166).
func (w *wal) authoritativeMxFrame() uint32 {
	if !w.inProcess && !w.inMemory {
		if hdr, valid := w.index.readHeader(); valid {
			return hdr.mxFrame
		}
		return mxFrameUnknown
	}
	return w.index.mxCommitFrame.LoadLocal()
}

// mxFrameUnknown is what authoritativeMxFrame reports in multi-process mode
// when the wal-index header cannot be read (a peer is between its two header
// copies, or the header is torn). It is larger than any frame number, so
// every "has the whole log been backfilled" test fails closed: no reset, no
// truncate, checkpoint incomplete. The process-local count must never stand
// in here: it misses frames a peer committed, and a reset or truncate decided
// on it destroys them.
const mxFrameUnknown = ^uint32(0)

// checkpoint writes WAL frames back to the database file.
// For InMemory databases, master is used to store checkpointed pages instead of dbFile.
// RESOLVED (was DRIFT-50): checkpointWithMode now physically truncates the DB
// file down to the committed page count after a full backfill, matching SQLite
// walCheckpoint (wal.c:2320-2329). See the truncate block in checkpointWithMode.
// RESOLVED (was DRIFT-52): checkpoint over-grow guard (checkpointWithMode) +
// WAL/DB page-size guard (recoverLocked) now match SQLite.
func (w *wal) checkpoint(dbFile fileHandle, master *masterStore) error {
	return w.checkpointWithMode(dbFile, master, CheckpointFull, nil)
}

// checkpointPassive performs a passive checkpoint that never blocks.
// Used by auto-checkpoint (issue 6.2) to avoid blocking writers or readers.
// Returns ErrBusy if not all frames were copied (partial checkpoint),
// matching SQLite's SQLITE_BUSY return from sqlite3WalCheckpoint in
// PASSIVE mode when readers block progress. Callers must not truncate
// the WAL when ErrBusy is returned.
// RESOLVED (was DRIFT-50): the post-backfill physical DB-file truncate added to
// checkpointWithMode runs for PASSIVE too (it is gated on the live-mxFrame
// guard, not the mode), matching SQLite walCheckpoint (wal.c:2320-2329).
func (w *wal) checkpointPassive(dbFile fileHandle, master *masterStore) error {
	err := w.checkpointWithMode(dbFile, master, CheckpointPassive, nil)
	if err != nil {
		return err
	}
	// Check if all frames were backfilled. A partial checkpoint means
	// some frames remain only in the WAL and must not be discarded.
	// Use mxCommitFrame (not maxFrame) so spilled uncommitted frames don't
	// prevent WAL reset. During active spill maxFrame > mxCommitFrame.
	//
	// Source mxCommitFrame from SHM in multi-process mode: a stale
	// process-local value would falsely report "complete" when a peer has
	// committed frames we haven't backfilled. Callers (notably pager.close)
	// then truncate the WAL and destroy the peer's data. See
	// authoritativeMxFrame for rationale.
	nb, mx := w.index.liveNBackfill(), w.authoritativeMxFrame()
	if debugTrace {
		trace("ckptPassive: completeness nBackfill=%d authoritativeMxFrame=%d localMxCommit=%d maxFrame=%d",
			nb, mx, w.index.mxCommitFrame.LoadLocal(), w.index.maxFrame.Load())
	}
	if nb < mx {
		return ErrBusy
	}
	return nil
}

// rewriteChecksums re-reads frames [w.iReCksum..iLast] and rewrites
// each frame header with a freshly computed checksum chain. Called
// from writeFrames on commit when w.iReCksum > 0.
//
// Mirrors SQLite's walRewriteChecksums (wal.c:3966-4009):
//   - iReCksum == 1: seed chain from the WAL-header checksums at
//     file offset 24 (bytes 24..31 of walHeader).
//   - iReCksum >  1: seed from frame (iReCksum-1)'s header at offset
//     walFrameOffset(iReCksum-1)+16 (the cksum1/cksum2 fields).
//
// Then for each frame i in [iReCksum..iLast]: read existing frame
// header (preserves pgno/dbSize/salts; its cksum fields are stale),
// read the page data (current — possibly overwritten), recompute
// (cksum1, cksum2) over (frameHdr[0:8] + pageData), write the 24-byte
// frame header back with updated cksum1/cksum2 at bytes 16..23.
//
// On success, sets w.iReCksum = 0. On I/O error, w.iReCksum is left
// unchanged; the caller should surface the error as commit failure.
//
// Caller must hold w.mu.
func (w *wal) rewriteChecksums(iLast uint32) error {
	if w.iReCksum == 0 {
		return nil
	}
	if w.file == nil {
		return errors.New("btree: WAL file closed")
	}
	frameSize := int64(walFrameSize) + int64(w.pageSize)

	// Seed the checksum chain. SQLite wal.c:3982-3990.
	var s1, s2 uint32
	if w.iReCksum == 1 {
		// Read cksum1/cksum2 from the WAL header (bytes 24..31 of the
		// 32-byte walHeader).
		var hdrCksumBuf [8]byte
		if n, err := w.file.ReadAt(hdrCksumBuf[:], 24); err != nil || n < len(hdrCksumBuf) {
			if err = frameReadResult(len(hdrCksumBuf), n, err); err != nil {
				return err
			}
		}
		s1 = binary.BigEndian.Uint32(hdrCksumBuf[0:4])
		s2 = binary.BigEndian.Uint32(hdrCksumBuf[4:8])
	} else {
		// Read cksum1/cksum2 from the previous frame's header at bytes
		// 16..23 of the 24-byte walFrame struct.
		prevOff := int64(walHeaderSize) + int64(w.iReCksum-2)*frameSize
		var prevCksumBuf [8]byte
		if n, err := w.file.ReadAt(prevCksumBuf[:], prevOff+16); err != nil || n < len(prevCksumBuf) {
			if err = frameReadResult(len(prevCksumBuf), n, err); err != nil {
				return err
			}
		}
		s1 = binary.BigEndian.Uint32(prevCksumBuf[0:4])
		s2 = binary.BigEndian.Uint32(prevCksumBuf[4:8])
	}

	// Scratch buffers: frame header + page data.
	var frameHdr [walFrameSize]byte
	pageData := make([]byte, w.pageSize)

	// Walk frames iReCksum..iLast (inclusive). SQLite wal.c:3992-4005.
	for i := w.iReCksum; i <= iLast; i++ {
		off := int64(walHeaderSize) + int64(i-1)*frameSize

		// Read the existing frame header + page data. A read that comes
		// up short is ErrWALShortRead, as for every reader of a frame.
		if n, err := w.file.ReadAt(frameHdr[:], off); err != nil || n < len(frameHdr) {
			if err = frameReadResult(len(frameHdr), n, err); err != nil {
				return err
			}
		}
		if n, err := w.file.ReadAt(pageData, off+walFrameSize); err != nil || n < len(pageData) {
			if err = frameReadResult(len(pageData), n, err); err != nil {
				return err
			}
		}

		// Recompute checksums over (header-first-8 + page data).
		s1, s2 = walChecksum(frameHdr[0:8], s1, s2)
		s1, s2 = walChecksum(pageData, s1, s2)

		// Rewrite the cksum fields in the header at bytes [16..24].
		binary.BigEndian.PutUint32(frameHdr[16:20], s1)
		binary.BigEndian.PutUint32(frameHdr[20:24], s2)

		// Write back the 24-byte header only (page data unchanged).
		if _, err := w.file.WriteAt(frameHdr[:], off); err != nil {
			return err
		}
	}

	// Success — propagate the final chain cksum to w.cksum1/cksum2 so
	// the NEXT tx's first appended frame chains from the correct seed.
	// Without this update, w.cksum1/cksum2 would still hold the stale
	// in-memory accumulator that skipped reused frames, breaking the
	// chain on the next tx (recovery would reject the next-tx frames).
	w.cksum1 = s1
	w.cksum2 = s2

	// Reset for next transaction. SQLite wal.c:3993.
	w.iReCksum = 0
	return nil
}

// checkpointWithMode writes WAL frames back to the database file using
// the specified checkpoint mode and optional busy handler.
//
// Checkpoint modes (issue 6.2):
//   - CheckpointPassive: never blocks, skips frames locked by readers.
//     Does NOT acquire the write lock. The busy handler is never invoked.
//   - CheckpointFull: acquires write lock to block new writers, uses busy
//     handler to wait for readers blocking progress.
//   - CheckpointRestart: like Full, but also waits until no reader uses the
//     WAL, so that the next writer starts it over.
//   - CheckpointTruncate: like Restart, but also resets the WAL and
//     truncates its file.
//
// The busy handler (issue 1.7 + 6.3) is invoked when waiting for reader locks
// in FULL/RESTART/TRUNCATE modes. In PASSIVE mode it is never called.
//
// mxFrame source (multi-process): `nf` comes from the header indexReadHdr
// returns under lockCheckpoint (repaired first if torn). This mirrors SQLite's
// walCheckpoint using pWal->hdr.mxFrame. Reading the process-local
// mxCommitFrame would undercount committed frames written by peer
// processes, causing a close-time checkpoint to only backfill our own
// frames before truncate — losing the peer's data (commit 9023f5b).
// RESOLVED (was DRIFT-50): after a full backfill this function now physically
// truncates the DB file down to the committed page count (mxPage*pageSize) and
// fdatasyncs, gated on a live-mxFrame guard so a concurrent older-snapshot
// reader or a mid-checkpoint peer commit is honored. Mirrors SQLite
// walCheckpoint full-backfill truncate (wal.c:2320-2329).
func (w *wal) checkpointWithMode(dbFile fileHandle, master *masterStore, mode CheckpointMode, xBusy BusyHandler) error {
	// Remember the originally requested mode. If the write-lock acquisition
	// below fails, `mode` is silently downgraded to CheckpointPassive (matching
	// SQLite's eMode2 = SQLITE_CHECKPOINT_PASSIVE, wal.c:4356). SQLite still
	// reports SQLITE_BUSY to the caller in that case at the very end of
	// sqlite3WalCheckpoint: `return (rc==SQLITE_OK && eMode!=eMode2 ? SQLITE_BUSY : rc)`
	// (wal.c:4425). We re-surface that BUSY via downgradeResult below so the
	// caller learns the requested stronger mode did not actually run.
	requestedMode := mode

	// downgradeResult mirrors wal.c:4425. Given the result rc of the checkpoint
	// body, it converts a nil (success) result into ErrBusy when the requested
	// non-PASSIVE mode was downgraded to PASSIVE because the write lock was
	// busy (requestedMode != mode, i.e. mode == CheckpointPassive). Errors and
	// genuine PASSIVE requests pass through unchanged. (The downgraded-and-
	// incomplete case already returns ErrBusy from checkpointPost, so this only
	// adds BUSY for the downgraded-but-fully-backfilled case — precisely C.)
	downgradeResult := func(rc error) error {
		if rc == nil && requestedMode != CheckpointPassive && mode == CheckpointPassive {
			return ErrBusy
		}
		return rc
	}

	// Acquire checkpoint lock -- serialize concurrent checkpoints.
	// The busy handler is NOT used for the checkpoint lock itself, matching
	// SQLite: "Even if there is a busy-handler configured, it will not be
	// invoked in this case."
	if err := w.index.lock(lockCheckpoint, lockExclusive); err != nil {
		return err
	}
	defer func() { _ = w.index.unlock(lockCheckpoint, lockExclusive) }()

	// In PASSIVE mode, do NOT acquire the write lock (don't block writers).
	// In FULL/RESTART/TRUNCATE modes, acquire the write lock using the busy handler.
	hasWriteLock := false
	if mode != CheckpointPassive {
		err := walBusyLock(w.index, xBusy, lockWrite, lockExclusive)
		if err == nil {
			hasWriteLock = true
		} else if err == ErrBusy {
			// If we can't get the write lock, downgrade to PASSIVE mode,
			// matching SQLite's behavior: "eMode2 = SQLITE_CHECKPOINT_PASSIVE"
			mode = CheckpointPassive
			xBusy = nil
		} else {
			return err
		}
	}
	if hasWriteLock {
		defer func() { _ = w.index.unlock(lockWrite, lockExclusive) }()
	}

	// PASSIVE mode never uses the busy handler (issue 6.3).
	if mode == CheckpointPassive {
		xBusy = nil
	}

	// Read the wal-index header, repairing it first if it is invalid. SQLite
	// does this before anything else in a checkpoint (walIndexReadHdr at
	// wal.c:4373, then walCheckpoint works from that pWal->hdr): the header
	// read here is the checkpoint's frontier. If the header is torn and the
	// write lock cannot be had (PASSIVE, or a downgraded mode), this is
	// ErrBusy and the checkpoint does nothing.
	multiProcess := !w.inProcess && !w.inMemory
	var ckptHdr WalIndexHdr
	if multiProcess {
		hdr, err := w.indexReadHdr(hasWriteLock, true)
		if err != nil {
			return err
		}
		ckptHdr = hdr
	}

	w.mu.Lock()
	defer w.mu.Unlock()

	// Use mxCommitFrame (not nFrame) so spilled uncommitted frames are
	// excluded. nFrame may be ahead of mxCommitFrame during an active spill.
	// SQLite's walCheckpoint uses pWal->hdr.mxFrame which is only updated
	// at commit time via walIndexWriteHdr.
	//
	// In multi-process mode, mxFrame comes from the SHM header read above
	// (ckptHdr), not the process-local mxCommitFrame. A
	// sibling process may have committed frames we haven't synced — without
	// this, our close-time checkpoint would only backfill our own frames, then
	// truncate the WAL and lose the sibling's data (measured as the
	// residual ~4% failure in TestMultiProcessIndex_ConcurrentSketchUpdates).
	//
	// nf (committed frame frontier) and mxPage (committed page-count bound) are
	// read together as a CONSISTENT pair from a single authoritative snapshot.
	// Reading them separately would risk a torn pair: a peer's PASSIVE-mode
	// commit could grow/shrink the DB between two header reads, yielding nf from
	// before and mxPage from after (or vice versa), which the full-backfill
	// truncate below would turn into an over- or under-truncation. Mirrors
	// SQLite's single pWal->hdr snapshot in walCheckpoint (wal.c:2227-2228).
	//
	// mxPage is the committed page-count bound for the backfill. SQLite's
	// walCheckpoint skips any frame whose target pgno exceeds the last commit's
	// page count (mxPage = pWal->hdr.nPage at wal.c:2228; iDbpage>mxPage skip at
	// wal.c:2306). This discards orphan frames for pages that a later shrinking
	// commit logically dropped but that still physically reside in the
	// append-only WAL; without it the write loops below would copy them past the
	// committed DB size and materialize stale pages SQLite never exposes.
	//
	// We only proceed past nf==0 below, i.e. a commit frame exists, so nPage is
	// always >=1. Defensively, mxPage==0 disables the filter and leaves the
	// backfill unbounded — strictly conservative: that can only fail to prune,
	// never skip a legitimate page.
	nf, mxPage := ckptHdr.mxFrame, ckptHdr.nPage
	if !multiProcess {
		nf, mxPage = w.index.mxCommitFrame.LoadPos()
	}
	if nf == 0 {
		// Nothing to copy. The modes above PASSIVE still do what follows a
		// backfill, as walCheckpoint does with mxFrame and nBackfill both 0
		// (wal.c:2216, 2352-2380): a TRUNCATE checkpoint truncates a WAL
		// file that holds the frames of a rolled-back transaction, or of a
		// log the writer started over and then abandoned.
		if mode == CheckpointPassive {
			return downgradeResult(nil)
		}
		return downgradeResult(w.checkpointPost(mode, xBusy))
	}

	// Compute mxSafeFrame: the highest frame we can safely copy to DB.
	// Start with all committed frames, then lower based on active readers.
	//
	// For each reader slot (1-4), check its readmark. If the readmark
	// is below mxSafeFrame, try to acquire an exclusive lock on that slot.
	// If we get the lock, the slot is unused and we can clear its readmark.
	// If the lock fails (reader active), use the busy handler to wait
	// (in FULL/RESTART/TRUNCATE modes) or just lower mxSafeFrame (PASSIVE).
	// This matches SQLite's walCheckpoint() reader-lock loop (issue 6.3).
	mxSafeFrame := nf

	for i := 1; i < 5; i++ {
		var mark uint32
		if multiProcess {
			mark = w.index.shmReadMark(i)
		} else {
			mark = w.index.aReadMark[i].Load()
		}

		if mark == readMarkNotUsed || mark >= mxSafeFrame {
			continue
		}

		// This reader's mark is less than mxSafeFrame, which would block us.
		// Try to acquire exclusive lock on this reader slot.
		lockSlot := lockRead0 + i
		rc := walBusyLock(w.index, xBusy, lockSlot, lockExclusive)
		if rc == nil {
			// Got the lock -- no reader on this slot anymore.
			// Reset the readmark: slot 1 gets mxSafeFrame, others get NOT_USED.
			// This matches SQLite: "iMark = (i==1 ? mxSafeFrame : READMARK_NOT_USED)"
			if i == 1 {
				w.index.aReadMark[i].Store(mxSafeFrame)
				if multiProcess {
					w.index.shmWriteReadMark(i, mxSafeFrame)
				}
			} else {
				w.index.aReadMark[i].Store(readMarkNotUsed)
				if multiProcess {
					w.index.shmWriteReadMark(i, readMarkNotUsed)
				}
			}
			_ = w.index.unlock(lockSlot, lockExclusive)
		} else if rc == ErrBusy {
			// Reader still active -- lower mxSafeFrame to this reader's mark.
			mxSafeFrame = mark
			// After hitting a busy reader, disable the busy handler for
			// subsequent slots to avoid indefinite waiting, matching SQLite:
			// "xBusy = 0" after SQLITE_BUSY in the reader loop.
			xBusy = nil
		} else {
			return rc
		}
	}

	// nBackfill is the number of frames already copied to DB
	var nBackfill uint32
	if multiProcess {
		nBackfill = w.index.shmNBackfill()
	} else {
		nBackfill = w.index.nBackfill.Load()
	}
	if debugTrace {
		trace("ckpt: mode=%d nf=%d mxPage=%d mxSafeFrame=%d nBackfill=%d localMxCommit=%d localMaxFrame=%d",
			mode, nf, mxPage, mxSafeFrame, nBackfill, w.index.mxCommitFrame.LoadLocal(), w.index.maxFrame.Load())
	}

	if mxSafeFrame <= nBackfill {
		// Nothing new to checkpoint.
		// For non-PASSIVE modes, check if we need to wait for readers
		// to finish before attempting RESTART/TRUNCATE.
		return downgradeResult(w.checkpointPost(mode, xBusy))
	}

	// A closed disk WAL has nothing to copy from. Tested before reader slot 0
	// is taken and before anything is published: the in-process index of a
	// closed WAL still grants its locks and hands out zeroed segments.
	if !w.inMemory && w.file == nil {
		return errors.New("btree: WAL file closed")
	}

	// Take reader slot 0 exclusive for the backfill, as walCheckpoint does
	// with walBusyLock(pWal, xBusy, pBusyArg, WAL_READ_LOCK(0), 1)
	// (wal.c:2253-2255), but before the iterator is built, not after
	// (wal.c:2247-2251). A reader on slot 0 blocks the whole backfill, and
	// building the iterator sorts every frame above nBackfill: with a
	// long-lived slot-0 reader and a log past the auto-checkpoint threshold,
	// each commit's checkpoint would pay for that sort and copy nothing.
	// Taking the lock first is safe: while this checkpoint holds
	// lockCheckpoint, nBackfill stays below mxFrame in the log it read its
	// header from (only a checkpoint raises it, and every restart of the
	// log holds lockCheckpoint too; the salt check below is for a writer
	// that would not), so a read begin with a current view does not take
	// its slot-0 path; one with a stale view gets busy and goes to slots
	// 1-4, as it does during the copy. The in-process read begin does ask
	// for slot 0 with a current
	// view when none of slots 1-4 is usable (tryBeginReadInProcessHdr's
	// fallback): it gets busy and retries, for the longer hold too.
	// DRIFT: reader slot 0 is locked and the salts are checked before the checkpoint iterator is built; C builds the iterator first (wal.c:2247-2255), so an iterator error no longer comes before a busy slot 0, a slot-0 lock error or changed salts, and a closed WAL is reported with slot 0 busy. See docs/btree/NOTES.md#drift-2026-12-03-2-checkpoint-locks-reader-slot-0-before-building-its-iterator
	lockErr := walBusyLock(w.index, xBusy, lockRead0, lockExclusive)
	if lockErr == ErrBusy {
		// Reader on slot 0 active; can't backfill but not a fatal error.
		// No iterator was built for it, and this checkpoint's backfill
		// moved neither counter.
		// With no busy handler, or one that declines at once, a reader
		// that would have left during the sort is met here.
		return downgradeResult(w.checkpointPost(mode, xBusy))
	}
	if lockErr != nil {
		return lockErr
	}
	// Slot 0 is released on every way out from here, a panic included: left
	// held, it would make every later checkpoint, in every process, busy
	// until this handle closed. The two ways out that go on to checkpointPost
	// release it first, as walCheckpoint does before its RESTART/TRUNCATE
	// tail (wal.c:2337, then 2346-2383).
	read0Held := true
	releaseRead0 := func() {
		if read0Held {
			read0Held = false
			_ = w.index.unlock(lockRead0, lockExclusive)
		}
	}
	defer releaseRead0()

	// With reader slot 0 locked, check that the log was not started over
	// since the header was read for this checkpoint (version-3.52.0
	// wal.c:2256-2267). If it was, there was nothing to do: the nBackfill
	// test above passed only because the writer that started the log over
	// had set nBackfill to 0, and the WAL file may hold fewer than nf valid
	// frames. Every restart in this code base holds the checkpoint lock
	// (restartLogLocked's DRIFT), so this is reached only against a writer
	// that follows SQLite's protocol to the letter.
	//
	// The salts are read from the first header copy as they are, without
	// the two-copy validation: walCheckpoint compares walIndexHdr(pWal)'s
	// aSalt and nothing else (wal.c:2257, 2266). A peer between the two
	// copies of a commit's header leaves the header torn and the salts as
	// they were, in both copies: the log is the same one, and the checkpoint
	// goes on. Ending it there would also hide an iterator error behind
	// every such commit.
	if testCheckpointRead0Hook != nil {
		testCheckpointRead0Hook()
	}
	if multiProcess {
		region, err := w.index.shm.region(0, false)
		if err != nil {
			return err
		}
		liveSalt := [2]uint32{
			binary.LittleEndian.Uint32(region[32:36]),
			binary.LittleEndian.Uint32(region[36:40]),
		}
		if liveSalt != ckptHdr.aSalt {
			releaseRead0()
			return downgradeResult(w.checkpointPost(mode, xBusy))
		}
	}

	// Build the iterator (walIteratorInit, wal.c:2247-2251), now that the
	// backfill can run. Its upper bound is the committed frontier;
	// mxSafeFrame is tested only after selecting the newest frame per page.
	// It reads aPgno entries of frames up to nf only, which no writer
	// changes while this log generation lasts. Its error is returned with
	// nothing published.
	iter, err := w.index.newWalIterator(nBackfill, nf)
	if err != nil {
		return err
	}

	// Set nBackfillAttempted BEFORE starting the backfill (issue 7.7).
	// This provides a crash-safety hint: if we crash during backfill,
	// recovery knows that frames up to nBackfillAttempted may have been
	// partially written to the database.
	// Publish the counter alone (wal.c:2268), right before the WAL sync as
	// walCheckpoint does. The bulk shmWriteCkptInfo was a
	// snapshot-isolation hole here: it rewrote aReadMark[1..4] from this
	// process's stale local mirrors while holding only slot-0's lock, erasing
	// a live peer reader's mark so the NEXT checkpoint treated its slot as
	// unused and backfilled past its pinned snapshot. Read-marks are written
	// only by the per-slot-locked reader loop above.
	// The local copy is stored after the publish: publishing the copy in place
	// of mxSafeFrame would then fail every time, not only in a race.
	w.index.shmWriteNBackfillAttempted(mxSafeFrame)
	w.index.nBackfillAttempted.Store(mxSafeFrame)

	// Sync the WAL file before copying frames to the database, matching
	// SQLite's walCheckpoint() (CKPT_SYNC_FLAGS). This ensures all WAL data
	// is durable on disk before we start overwriting the database file with it.
	// Always sync regardless of noCommitSync: noCommitSync only skips per-commit
	// syncs (like SQLite synchronous=NORMAL), but checkpoint always syncs.
	if !w.inMemory {
		if err := w.syncFile(); err != nil {
			return err
		}
	}

	// Over-grow corruption guard, matching SQLite walCheckpoint (wal.c:2276-2294):
	// reject if the committed db size can't be reached from the current file + WAL
	// (+64KiB pending-byte slack). Skipped for InMemory and the mxPage==0 fallback.
	if dbFile != nil && mxPage > 0 {
		info, statErr := dbFile.Stat()
		if statErr != nil {
			return statErr
		}
		nReq := int64(mxPage) * int64(w.pageSize)
		if nSize := info.Size(); nSize < nReq && nSize+65536+int64(nf)*int64(w.pageSize) < nReq {
			return ErrCorrupt
		}
	}

	// walCheckpoint (src/wal.c:2298-2316). A page whose newest committed
	// version is beyond the reader's safe frame stays in the WAL.
	skippedOrphans := 0
	for pgno, frame := iter.next(); frame != 0; pgno, frame = iter.next() {
		if frame <= nBackfill || frame > mxSafeFrame {
			continue
		}
		if mxPage != 0 && pgno > mxPage {
			skippedOrphans++
			continue
		}
		if err := w.copyCheckpointPage(dbFile, master, pgno, frame); err != nil {
			return err
		}
	}

	// No DB-file sync here: SQLite syncs the db once per checkpoint, post-truncate
	// in the full-backfill block (wal.c:2322-2327), never after the copy loop. The
	// copied pages stay recoverable from the WAL synced above (wal.c:2271).

	// Full-backfill truncation. When this checkpoint copied the entire
	// committed WAL frontier into the DB file, shrink the DB file down to the
	// committed page count, so that the trailing pages dropped by a shrinking
	// commit (pager.truncateTo: a vacuum, or a backup of a smaller database) are
	// reclaimed. Mirrors SQLite walCheckpoint (wal.c:2320-2329): on rc==SQLITE_OK
	// and mxSafeFrame==walIndexHdr->mxFrame, szDb = pWal->hdr.nPage*szPage;
	// OsTruncate(pDbFd, szDb); OsSync(pDbFd). An in-memory database drops the same
	// pages of its store.
	//
	// Guards (each maps to C):
	//   - mxSafeFrame == w.authoritativeMxFrame() re-reads the LIVE committed
	//     frontier (C's mxSafeFrame==walIndexHdr(pWal)->mxFrame, wal.c:2322): we
	//     only truncate when no peer commit grew/shrank the DB during backfill,
	//     and when a concurrent reader pinned to an older (pre-shrink) snapshot
	//     lowered mxSafeFrame below the frontier the guard is false and we leave
	//     the trailing pages that reader still reads from the DB file.
	//   - mxPage > 0 guards the no-committed-size fallback (mxPage==0 from a
	//     torn-header read).
	//
	// On Truncate or its fdatasync error we return WITHOUT advancing nBackfill
	// (mirrors C gating AtomicStore(nBackfill) on rc==SQLITE_OK at wal.c:2330),
	// so a failed shrink is retried next checkpoint and the WAL stays
	// authoritative rather than durably advancing the checkpoint frontier.
	if mxPage > 0 && mxSafeFrame == w.authoritativeMxFrame() {
		if dbFile != nil {
			szDb := int64(mxPage) * int64(w.pageSize)
			if err := dbFile.Truncate(szDb); err != nil {
				return err
			}
			if w.onTruncate != nil {
				w.onTruncate(szDb)
			}
			if err := fdatasync(dbFile); err != nil {
				return err
			}
		} else if master != nil {
			master.truncate(mxPage)
		}
	}

	if debugTrace {
		trace("ckpt: backfill done, advancing nBackfill %d -> %d (skippedOrphans=%d) liveMxFrame=%d liveNPage=%d",
			nBackfill, mxSafeFrame, skippedOrphans, w.authoritativeMxFrame(), mxPage)
	}

	// Update nBackfill; publish the counter alone (wal.c:2331) — never the
	// read-marks, and before the local copy (see the nBackfillAttempted
	// publish above).
	w.index.shmWriteNBackfill(mxSafeFrame)
	w.index.nBackfill.Store(mxSafeFrame)

	// Release the reader lock held while backfilling (wal.c:2337), before the
	// RESTART/TRUNCATE tail.
	releaseRead0()

	return downgradeResult(w.checkpointPost(mode, xBusy))
}

// copyCheckpointPage copies the selected one-based frame verbatim. Encrypted
// WAL payloads are already in the database page format (SQLCipher wal.c:2309-2315).
func (w *wal) copyCheckpointPage(dbFile fileHandle, master *masterStore, pgno, frame uint32) error {
	var pageData []byte
	if w.inMemory {
		pageData = w.memFrames[frame-1].data
	} else {
		if w.ckptBuf == nil {
			w.ckptBuf = make([]byte, w.pageSize)
		}
		pageData = w.ckptBuf
		frameSize := int64(walFrameSize) + int64(w.pageSize)
		offset := int64(walHeaderSize) + int64(frame-1)*frameSize + walFrameSize
		if n, err := w.file.ReadAt(pageData, offset); err != nil || n < len(pageData) {
			if err := frameReadResult(len(pageData), n, err); err != nil {
				return err
			}
		}
		// Page 1 reaches the main file with the keyed salt, as every
		// write of page 1 does (encryptPageWithCodec), whatever its
		// frame names: a frame of page 1 written before every write
		// carried the keyed salt can name another (a backup's copy of
		// its source's), and the next Open derives its key from the
		// main file's salt. Bytes 72-87 are in the plaintext header,
		// which the AEAD does not cover (drift-2026-06-25-14), so the
		// page stays valid. In its default header mode SQLCipher
		// writes the ctx's salt into every frame of page 1
		// (sqlcipher.c:3312), so its checkpoint copies each selected
		// frame as it is (wal.c:2306-2315).
		// DRIFT: the checkpoint writes the keyed KDF salt over page 1's salt bytes; SQLite copies each selected frame verbatim. See docs/btree/NOTES.md#drift-2026-11-21-19-the-kdf-salt-belongs-to-the-key-setup-not-to-page-1
		if pgno == 1 && w.keySalt != ([SaltLen]byte{}) {
			copy(pageData[dbHeaderSaltOff:dbHeaderSaltOff+SaltLen], w.keySalt[:])
		}
	}
	if dbFile == nil {
		if master != nil {
			master.writePage(pgno, pageData)
		}
		return nil
	}
	n, err := dbFile.WriteAt(pageData, int64(pgno-1)*int64(w.pageSize))
	if err == nil && n != len(pageData) {
		return io.ErrShortWrite
	}
	return err
}

// checkpointPost is what a checkpoint does after its backfill, for the modes
// above PASSIVE (walCheckpoint, wal.c:2352-2383): an incomplete backfill is
// ErrBusy; RESTART waits until no reader uses the log; TRUNCATE also resets
// the wal-index header and truncates the WAL file.
func (w *wal) checkpointPost(mode CheckpointMode, xBusy BusyHandler) error {
	// The shared nBackfill, as walCheckpoint tests pInfo->nBackfill
	// (wal.c:2355). This is reached without any backfill having run (nothing
	// new, or reader slot 0 busy), when the process-local mirror may still
	// hold a count from an earlier WAL generation: see liveNBackfill.
	backfill := w.index.liveNBackfill()

	// Use mxCommitFrame (not nFrame) so spilled uncommitted frames don't
	// prevent WAL reset when all committed frames are checkpointed.
	//
	// Source mxCommitFrame from SHM in multi-process mode: see
	// authoritativeMxFrame. A stale process-local value could make us
	// proceed to the reset after only backfilling our own frames, wiping
	// a peer's committed frames that we never saw.
	if backfill < w.authoritativeMxFrame() {
		// Not everything was checkpointed. Can't reset the WAL.
		//
		// For non-PASSIVE modes (FULL/RESTART/TRUNCATE) SQLite reports
		// SQLITE_BUSY here so the caller learns active readers/writers
		// prevented copying the whole WAL into the DB and can retry
		// (BUSY-means-retry). Mirrors walCheckpoint (wal.c:2351-2356):
		// `if( eMode!=PASSIVE ){ if( pInfo->nBackfill<pWal->hdr.mxFrame ) rc = SQLITE_BUSY; }`.
		// Note `mode` here is the possibly-downgraded mode (see the write-lock
		// downgrade in checkpointWithMode): when the write lock was busy, mode
		// is already CheckpointPassive, so this returns nil and the downgrade
		// BUSY is surfaced instead at the checkpointWithMode tail (wal.c:4425),
		// exactly as C passes eMode2 to walCheckpoint.
		if mode != CheckpointPassive {
			return ErrBusy
		}
		return nil
	}

	// All frames are checkpointed (wal.c:2357).
	if mode >= CheckpointRestart {
		return w.waitReadersAndTruncate(xBusy, mode == CheckpointTruncate)
	}

	return nil
}

// waitReadersAndTruncate is the RESTART and TRUNCATE tail of a checkpoint
// whose backfill is complete (wal.c:2357-2382). It takes reader slots 1-4
// exclusive, waiting through the busy handler, so that when it returns no
// reader is using the log and the next writer can start it over
// (restartLogLocked). RESTART stops there and leaves the wal-index header as
// it is. TRUNCATE resets the header and then truncates the WAL file
// (wal.c:2363-2378).
//
// A reader that keeps a slot past the busy handler makes this ErrBusy, as
// walBusyLock's result is walCheckpoint's (wal.c:2361).
//
// Caller holds w.mu, the write lock and the checkpoint lock.
func (w *wal) waitReadersAndTruncate(xBusy BusyHandler, truncate bool) error {
	// SQLite locks slots 1..4 as a single range. We lock them individually
	// since our shm interface works per-slot.
	for i := 1; i <= 4; i++ {
		lockSlot := lockRead0 + i
		if err := walBusyLock(w.index, xBusy, lockSlot, lockExclusive); err != nil {
			for j := 1; j < i; j++ {
				_ = w.index.unlock(lockRead0+j, lockExclusive)
			}
			return err
		}
	}
	defer func() {
		for i := 1; i <= 4; i++ {
			_ = w.index.unlock(lockRead0+i, lockExclusive)
		}
	}()
	if !truncate {
		return nil
	}
	return w.doResetWAL(true)
}

// doResetWAL starts the log over: it publishes a wal-index header with no
// frames and new salts (~ walRestartHdr, wal.c:2146-2160). Its two callers
// are the writer about to write the first frames of a transaction
// (restartLogLocked, truncate false) and a TRUNCATE checkpoint
// (waitReadersAndTruncate, truncate true: the WAL file is then cut to zero
// bytes, wal.c:2378).
// Caller holds w.mu, the write lock, the checkpoint lock and reader slots
// 1-4 exclusive.
func (w *wal) doResetWAL(truncate bool) error {
	if debugTrace {
		trace("doResetWAL: truncate=%v nFrame=%d maxFrame=%d nBackfill=%d",
			truncate, w.nFrame.Load(), w.index.maxFrame.Load(), w.index.liveNBackfill())
	}
	// The database size of the last commit, which the reset header keeps
	// (walRestartHdr leaves hdr.nPage alone, wal.c:2146-2160). The whole log
	// has been backfilled, so this is the size of the database file's
	// content. Readers in processes that have not written since a peer grew
	// the database bound their page numbers by it; published as 0 it sent
	// them to their stale process-local size, and valid pages read as
	// corrupt. The caller holds the write lock, so the live header is the
	// last commit's.
	_, nPage := w.index.mxCommitFrame.LoadPos()
	// The first salt goes up by one from the log being replaced
	// (wal.c:2152). The caller holds the write lock, so the live header's is
	// that log's; a process that has not written since a peer's reset has an
	// older one in w.header.
	salt1 := w.header.salt1
	// The header being replaced. In the heap-shm modes it is the index's own
	// copy; with shared memory it is the live one, which under the write
	// lock is the last one published by anybody. A live header that does not
	// validate cannot be continued: the reset is then a rebuild.
	replaced := &w.index.hdr
	if !w.inProcess && !w.inMemory {
		if hdr, valid := w.index.readHeader(); valid {
			nPage = hdr.nPage
			salt1 = hdr.aSalt[0]
			replaced = &hdr
		} else {
			replaced = nil
		}
	}

	// SQLite's order (wal.c:2377-2378): walRestartHdr publishes the reset
	// header, then the WAL is truncated. Until the publish a peer sees the
	// old header, and the WAL it describes must still be there: a writer
	// appends its next commit after the old last frame, and recovery, which
	// reads the WAL from its start, stops at a truncated prefix and drops
	// that commit. After the publish no reader or writer resolves a frame of
	// the old generation, so the file can shrink. Readers of this process
	// likewise see the cleared index before the file shrinks, so none
	// resolves a frame and then reads past the end of the file.
	//
	// The on-disk WAL header is not written here: the next writer's first
	// frame writes and fdatasyncs it (flushHeader), as SQLite's walRestartHdr
	// writes none either (the reset only publishes the shm header, whose
	// fresh salt makes peers rewrite it); on TRUNCATE the WAL stays 0 bytes.
	//
	// readMarksLocked: the caller holds reader slots 1-4 exclusive across
	// this call (wal.c:2361 and wal.c:3876, before walRestartHdr).
	if err := w.restartHeaderStateLocked(true, nPage, salt1+1, replaced); err != nil {
		// The reset header is not published: peers still read the old
		// one, which describes the log as it is, so the log is not
		// truncated under it.
		return err
	}
	if w.inMemory {
		clear(w.memFrames) // the old frames hold the arenas before the last one
		w.memFrames = w.memFrames[:0]
		if truncate {
			// The log's memory is given back, as its file is below. The last
			// arena stays for the next commit when it has the least size.
			w.memFrames = nil
			if len(w.memArena) > w.leastArena() {
				w.memArena = nil
			}
		}
		w.memArenaOff = 0
	}

	if truncate && w.file != nil {
		if testResetWALHook != nil {
			testResetWALHook("truncate")
		}
		if err := w.file.Truncate(0); err != nil {
			return err
		}
		if testResetWALHook != nil {
			testResetWALHook("truncated")
		}
	}
	return nil
}

// fileInfos returns the FileInfo, from fstat, of the open log file and of
// the log's index file; index is nil when the index is in memory
// (DB.OpenFiles). The caller holds pager.mu, under which both are opened and
// closed: w.mu is not taken, as a checkpoint has it while it waits for readers.
func (w *wal) fileInfos() (log, index os.FileInfo, err error) {
	if w.file == nil {
		return nil, nil, ErrClosed
	}
	if log, err = w.file.Stat(); err != nil {
		return nil, nil, err
	}
	if w.index != nil {
		if f, ok := w.index.shm.(shmFile); ok {
			if index, err = f.fileInfo(); err != nil {
				return nil, nil, err
			}
		}
	}
	return log, index, nil
}

// truncateFile truncates the WAL file to zero bytes under the WAL mutex.
// DRIFT: journal_size_limit/mxWalSize WAL truncation unimplemented (truncateOnCommit/walLimitSize) See docs/btree/NOTES.md#drift-105-journal-size-limit-wal-truncation-feature-unimplemented
func (w *wal) truncateFile() {
	w.mu.Lock()
	if w.file != nil {
		_ = w.file.Truncate(0)
	}
	w.mu.Unlock()
}

// close closes the WAL file and shared memory. If isLastClient is true, the
// shm backing file is unlinked (see shm.close).
func (w *wal) close(isLastClient bool) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	var indexErr, fileErr error
	if w.index != nil {
		indexErr = w.index.close(isLastClient)
	}
	if w.file != nil {
		fileErr = w.file.Close()
		w.file = nil
	}
	return errors.Join(indexErr, fileErr)
}

// walFrameChecksum computes a frame's checksum for validation (exported for testing).
func walFrameChecksum(headerFirst8 []byte, pageData []byte, prevS1, prevS2 uint32) (uint32, uint32) {
	s1, s2 := walChecksum(headerFirst8, prevS1, prevS2)
	s1, s2 = walChecksum(pageData, s1, s2)
	return s1, s2
}

// walPageChecksum computes a simple checksum of page data.
func walPageChecksum(data []byte) uint32 {
	return crc32.ChecksumIEEE(data)
}
