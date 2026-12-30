//go:build (linux || darwin) && (amd64 || arm64)

package btree

// A wal-index segment that cannot be mapped fails the page lookup, and with
// it the page read: walFindFrame returns walHashGet's error (wal.c:3576-3579
// `rc = walHashGet(pWal, iHash, &sLoc); if( rc!=SQLITE_OK ){ return rc; }`).
// Taking the segment for one that does not hold the page would send the read
// to an older frame or to the database file: the page from before a commit.

import (
	"bytes"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"
)

var errSegmentMap = errors.New("injected: wal-index segment not mapped")

// mapErrorDB returns a database whose WAL reaches into the second wal-index
// segment: rows 0 and 1 were committed with fill 1 in the first segment, row
// 0 again with fill 2 in the second. failSegment makes mapping that segment
// fail, restore undoes it.
func mapErrorDB(t *testing.T) (db *DB, failSegment, restore func()) {
	t.Helper()
	opts := restartModes[0].opts // shared memory
	opts.NoCommitSync = true
	db, err := testOpen(t, filepath.Join(t.TempDir(), "test.db"), opts)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	restartPut(t, db, 0, 2, 1)
	wtx, err := db.BeginWrite()
	require.NoError(t, err)
	ns, err := wtx.GetNamespace("t1")
	require.NoError(t, err)
	big := bytes.Repeat([]byte{7}, 3000)
	for i := 0; i < htNPageOne+200; i++ { // about a page each
		require.NoError(t, wtx.Put(ns, binary.BigEndian.AppendUint32(nil, uint32(1000+i)), big))
	}
	require.NoError(t, wtx.Commit())
	require.Greater(t, db.pager.wal.index.mxCommitFrame.LoadLocal(), uint32(htNPageOne), "setup: the first segment is full")
	restartPut(t, db, 0, 1, 2)

	wi := db.pager.wal.index
	orig := wi.shm
	failSegment = func() { wi.shm = &errorRegionShm{shm: orig, failRegion: 1, regionErr: errSegmentMap} }
	restore = func() { wi.shm = orig }
	return db, failSegment, restore
}

func TestWalIndexMapError_CheckpointRetries(t *testing.T) {
	db, fail, restore := mapErrorDB(t)
	wi := db.pager.wal.index
	before := wi.liveNBackfill()
	fail()
	defer restore()
	require.ErrorIs(t, db.Checkpoint(CheckpointPassive), errSegmentMap)
	require.Equal(t, before, wi.liveNBackfill())
	restore()
	require.NoError(t, db.Checkpoint(CheckpointPassive))
	require.Equal(t, wi.mxCommitFrame.LoadLocal(), wi.liveNBackfill())
	restartCheck(t, db, 0, 1, 2)
}

// The checkpoint builds its iterator with reader slot 0 held. A segment that
// cannot be mapped fails the build: slot 0 is released (held, it would make
// every later checkpoint in every process busy) and nBackfillAttempted is
// not published, as walCheckpoint publishes it only once it has an iterator
// and the lock (wal.c:2268).
func TestWalIndexMapError_CheckpointReleasesSlot0(t *testing.T) {
	for _, mode := range []CheckpointMode{CheckpointPassive, CheckpointFull, CheckpointTruncate} {
		db, fail, restore := mapErrorDB(t)
		p := db.pager
		wi := p.wal.index
		fail()
		require.ErrorIs(t, p.wal.checkpointWithMode(p.file, p.master, mode, nil), errSegmentMap)
		restore()
		requireReadSlot0Free(t, wi)
		require.Zero(t, wi.liveNBackfill())
		require.Zero(t, wi.nBackfillAttempted.Load(), "a checkpoint without an iterator published nBackfillAttempted")
		require.NoError(t, p.wal.checkpointWithMode(p.file, p.master, mode, nil))
		restartCheck(t, db, 0, 1, 2)
		restartCheck(t, db, 1, 2, 1)
	}
}

// A reader on slot 0 and a segment that cannot be mapped: the checkpoint
// meets the reader first and never builds the iterator, so it reports what a
// blocked checkpoint reports (nothing for PASSIVE, busy above it) and not
// the mapping error. walCheckpoint builds the iterator first and returns its
// error (wal.c:2247-2255). Nothing is copied either way; the mapping error
// is reported by the first checkpoint after the reader has left.
func TestWalIndexMapError_Slot0ReaderIsMetBeforeTheIterator(t *testing.T) {
	for _, mode := range []CheckpointMode{CheckpointPassive, CheckpointFull, CheckpointTruncate} {
		db, fail, restore := mapErrorDB(t)
		p := db.pager
		wi := p.wal.index
		// The lock a read transaction on slot 0 holds.
		require.NoError(t, wi.lock(lockRead0, lockShared))
		fail()
		err := p.wal.checkpointWithMode(p.file, p.master, mode, nil) // no busy handler: no wait
		if mode == CheckpointPassive {
			require.NoError(t, err)
		} else {
			require.ErrorIs(t, err, ErrBusy)
		}
		require.Zero(t, wi.liveNBackfill())
		require.Zero(t, wi.nBackfillAttempted.Load())

		require.NoError(t, wi.unlock(lockRead0, lockShared))
		require.ErrorIs(t, p.wal.checkpointWithMode(p.file, p.master, mode, nil), errSegmentMap)
		requireReadSlot0Free(t, wi)
		restore()
		require.NoError(t, p.wal.checkpointWithMode(p.file, p.master, mode, nil))
		restartCheck(t, db, 0, 1, 2)
	}
}

// The same for the salts: a log started over since the checkpoint read the
// header ends the checkpoint before the iterator is built, so the segment
// that cannot be mapped is not reported.
func TestWalIndexMapError_ChangedSaltsAreMetBeforeTheIterator(t *testing.T) {
	db, fail, restore := mapErrorDB(t)
	w := db.pager.wal
	t.Cleanup(restore)
	ran := atCheckpointRead0(t, func() {
		// What walRestartHdr publishes, by a writer that does not take the
		// checkpoint lock (TestWalCheckpoint_SkipsBackfillAfterLogWrapped).
		hdr, valid := w.index.readHeader()
		require.True(t, valid)
		require.NoError(t, w.restartHeaderStateLocked(false, hdr.nPage, hdr.aSalt[0]+1, &hdr))
	})
	fail()
	require.NoError(t, db.Checkpoint(CheckpointPassive))
	require.True(t, *ran, "setup: the hook ran")
	restore()
	requireReadSlot0Free(t, w.index)
	require.Zero(t, w.index.nBackfillAttempted.Load())
}

// tearHeader rewrites one copy of the wal-index header (0 the first, 1 the
// second) with change applied, as a writer between its two copies leaves it
// (walIndexWriteHdr writes the second copy first, wal.c:942-954). The header
// is whole again when the returned function is called, or when the test
// ends if it was not: the saved bytes are written back once, never over a
// header published since.
func tearHeader(t *testing.T, wi *walIndex, copyNo int, change func(*WalIndexHdr)) (mend func()) {
	t.Helper()
	region, err := wi.shm.region(0, false)
	require.NoError(t, err)
	hdr, valid := wi.readHeader()
	require.True(t, valid)
	raw := region[copyNo*walIndexHdrSize : (copyNo+1)*walIndexHdrSize]
	saved := bytes.Clone(raw)
	mended := false
	mend = func() {
		if !mended {
			mended = true
			copy(raw, saved)
		}
	}
	t.Cleanup(mend)
	change(&hdr)
	hdr.computeCksum()
	hdr.serialize(raw)
	_, valid = wi.readHeader()
	require.False(t, valid, "setup: the header is torn")
	return mend
}

// aCommit is the header change of a commit in the same log.
func aCommit(hdr *WalIndexHdr) {
	hdr.mxFrame++
	hdr.iChange++
}

// newSalts is the header change of a log started over.
func newSalts(hdr *WalIndexHdr) {
	hdr.aSalt[0]++
	hdr.aSalt[1] ^= 0x5a5a5a5a
}

// atCheckpointRead0 runs f once, when a checkpoint holds reader slot 0 and
// is about to compare the salts. The hook is gone when the test ends.
func atCheckpointRead0(t *testing.T, f func()) (ran *bool) {
	t.Helper()
	ran = new(bool)
	t.Cleanup(func() { testCheckpointRead0Hook = nil })
	testCheckpointRead0Hook = func() {
		if !*ran {
			*ran = true
			f()
		}
	}
	return ran
}

// A header torn by a commit in the same log does not end the checkpoint at
// the salt check: walCheckpoint compares the salts of the first copy alone
// (wal.c:2257, 2266), and they are unchanged. The checkpoint goes on to its
// iterator, so a segment that cannot be mapped is reported, and without one
// the log is copied.
//
// The copy is then a partial checkpoint's: with the live header unreadable
// the frontier may have moved (authoritativeMxFrame is mxFrameUnknown), so
// the database file is not truncated to the committed size, as SQLite does
// not truncate when mxSafeFrame is not the live mxFrame (wal.c:2322). What
// is asserted of it: both backfill counters at the checkpoint's frontier,
// and the file's size unchanged, that is, no truncate. The database sync is
// behind the same authoritativeMxFrame test and is not observed here. The
// next checkpoint, which goes on from that nBackfill in the same log under
// a whole header, truncates.
func TestWalIndexMapError_TornHeaderDoesNotEndTheCheckpoint(t *testing.T) {
	for _, failing := range []bool{true, false} {
		db, fail, restore := mapErrorDB(t)
		t.Cleanup(restore)
		p := db.pager
		wi := p.wal.index
		// The database closes on the header of its last commit, not on
		// one the test's undo tore again.
		t.Cleanup(func() {
			hdr, valid := wi.readHeader()
			require.True(t, valid, "the test left a torn header to the close")
			require.Equal(t, wi.mxCommitFrame.LoadLocal(), hdr.mxFrame)
		})
		mx, nPage := wi.mxCommitFrame.LoadPos()
		dbSize := func() int64 {
			info, err := p.file.Stat()
			require.NoError(t, err)
			return info.Size()
		}
		// Pages past the committed size, which a full checkpoint cuts off.
		grown := int64(nPage+10) * int64(p.pageSize)
		require.NoError(t, p.file.Truncate(grown))

		// A reader of the last commit, on one of slots 1-4: it does not
		// hold the backfill back, and while it is there no writer starts
		// the log over.
		rtx, err := db.BeginRead()
		require.NoError(t, err)
		t.Cleanup(func() { _ = rtx.Rollback() })
		require.NotZero(t, rtx.walSlot, "setup: the reader's snapshot is in the log")

		var mend func()
		ran := atCheckpointRead0(t, func() { mend = tearHeader(t, wi, 1, aCommit) })
		if failing {
			fail()
		}
		err = p.wal.checkpointWithMode(p.file, p.master, CheckpointPassive, nil)
		restore()
		require.True(t, *ran, "setup: the hook ran")
		mend()
		if failing {
			require.ErrorIs(t, err, errSegmentMap)
			require.Zero(t, wi.liveNBackfill())
			require.Zero(t, wi.nBackfillAttempted.Load())
		} else {
			require.NoError(t, err)
			require.Equal(t, mx, wi.liveNBackfill(), "the checkpoint stopped at a torn header with the salts unchanged")
			require.Equal(t, mx, wi.nBackfillAttempted.Load())
			require.Equal(t, grown, dbSize(), "the database file was truncated with the live header unreadable")
		}
		requireReadSlot0Free(t, wi)

		// The header is whole. A commit appends to the same log (the
		// reader keeps it from being started over), and the next checkpoint
		// goes on from the nBackfill the torn one left and truncates the
		// file to the committed size.
		resumeAt := wi.liveNBackfill()
		restartPut(t, db, 1, 2, 5)
		require.NoError(t, rtx.Rollback())
		require.Equal(t, resumeAt, wi.liveNBackfill(), "setup: the log was not started over")
		require.Equal(t, grown, dbSize())
		require.NoError(t, db.Checkpoint(CheckpointPassive))
		appended := mx
		mx, nPage = wi.mxCommitFrame.LoadPos()
		require.Greater(t, mx, appended, "setup: the commit's frames follow the old ones")
		require.Equal(t, mx, wi.liveNBackfill())
		require.Equal(t, int64(nPage)*int64(p.pageSize), dbSize())
		restartCheck(t, db, 0, 1, 2)
		restartCheck(t, db, 1, 2, 5)
	}
}

// The salts a checkpoint compares are the first header copy's
// (walIndexHdr(pWal), wal.c:2257). With new salts in the second copy only,
// which is how a writer starting the log over leaves the header between its
// two copies, the checkpoint goes on; with new salts in the first copy it
// ends without copying.
func TestWalIndexMapError_CheckpointComparesTheFirstCopysSalts(t *testing.T) {
	for _, copyNo := range []int{1, 0} {
		db, _, _ := mapErrorDB(t)
		wi := db.pager.wal.index
		mx := wi.mxCommitFrame.LoadLocal()
		var mend func()
		ran := atCheckpointRead0(t, func() { mend = tearHeader(t, wi, copyNo, newSalts) })
		require.NoError(t, db.Checkpoint(CheckpointPassive))
		require.True(t, *ran, "setup: the hook ran")
		mend()
		if copyNo == 1 {
			require.Equal(t, mx, wi.liveNBackfill(), "the second copy's salts ended the checkpoint")
		} else {
			require.Zero(t, wi.liveNBackfill(), "the first copy's salts did not end the checkpoint")
			require.Zero(t, wi.nBackfillAttempted.Load())
		}
		requireReadSlot0Free(t, wi)
	}
}

var errHeaderRegion = errors.New("injected: wal-index header region not mapped")

// failOnceRegionShm fails the next request for the header's region, once.
type failOnceRegionShm struct {
	shm
	failed bool
}

func (s *failOnceRegionShm) region(index int, create bool) ([]byte, error) {
	if index == 0 && !s.failed {
		s.failed = true
		return nil, errHeaderRegion
	}
	return s.shm.region(index, create)
}

// The header's region failing at the salt check, after the checkpoint read
// its header: the checkpoint returns that error, moves neither backfill
// counter and releases reader slot 0. The next one copies the log.
func TestWalIndexMapError_SaltReadErrorEndsTheCheckpoint(t *testing.T) {
	db, _, _ := mapErrorDB(t)
	wi := db.pager.wal.index
	mx := wi.mxCommitFrame.LoadLocal()
	orig := wi.shm
	t.Cleanup(func() { wi.shm = orig })
	once := &failOnceRegionShm{shm: orig}
	ran := atCheckpointRead0(t, func() { wi.shm = once })

	err := db.Checkpoint(CheckpointPassive)
	wi.shm = orig
	require.True(t, *ran, "setup: the hook ran")
	require.True(t, once.failed, "setup: the header's region was asked for")
	require.ErrorIs(t, err, errHeaderRegion)
	require.Zero(t, wi.liveNBackfill())
	require.Zero(t, wi.nBackfillAttempted.Load())
	requireReadSlot0Free(t, wi)

	require.NoError(t, db.Checkpoint(CheckpointPassive))
	require.Equal(t, mx, wi.liveNBackfill())
	restartCheck(t, db, 0, 1, 2)
}

// A lock error on reader slot 0 that is not "busy" is the checkpoint's
// error, also with a segment that cannot be mapped: the lock is asked for
// before the iterator is built.
func TestWalIndexMapError_Slot0LockErrorIsMetBeforeTheIterator(t *testing.T) {
	db, _, _ := mapErrorDB(t)
	p := db.pager
	wi := p.wal.index
	orig := wi.shm
	t.Cleanup(func() { wi.shm = orig })
	wi.shm = &selectiveErrorLockShm{
		shm:          &errorRegionShm{shm: orig, failRegion: 1, regionErr: errSegmentMap},
		failSlot:     lockRead0,
		failLockType: lockExclusive,
		lockErr:      os.ErrPermission,
	}
	err := p.wal.checkpointWithMode(p.file, p.master, CheckpointPassive, nil)
	wi.shm = orig
	require.ErrorIs(t, err, os.ErrPermission)
	require.NotErrorIs(t, err, errSegmentMap)
	require.Zero(t, wi.liveNBackfill())
	require.Zero(t, wi.nBackfillAttempted.Load())
	requireReadSlot0Free(t, wi)
}

// The automatic checkpoint of a commit, with a reader on slot 0 and a
// segment that cannot be mapped: it reports busy (the log is not all
// copied) while the reader is there, and the mapping error on the first
// commit after the reader has left.
func TestWalIndexMapError_AutoCheckpointBehindSlot0Reader(t *testing.T) {
	opts := restartModes[0].opts // shared memory
	opts.NoCommitSync = true
	opts.DisableAutoCheckpoint = false
	opts.AutoCheckpointAfter = 1
	db, err := testOpen(t, filepath.Join(t.TempDir(), "test.db"), opts)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	wi := db.pager.wal.index

	restartPut(t, db, 0, 2, 1)
	require.NoError(t, db.LastAutoCheckpointError())
	require.Equal(t, wi.mxCommitFrame.LoadLocal(), wi.liveNBackfill(), "setup: the log is backfilled")
	rtx, err := db.BeginRead()
	require.NoError(t, err)
	defer func() { _ = rtx.Rollback() }()
	require.Zero(t, rtx.walSlot, "setup: the reader is on slot 0")

	wtx, err := db.BeginWrite()
	require.NoError(t, err)
	ns, err := wtx.GetNamespace("t1")
	require.NoError(t, err)
	big := bytes.Repeat([]byte{7}, 3000)
	for i := 0; i < htNPageOne+200; i++ {
		require.NoError(t, wtx.Put(ns, binary.BigEndian.AppendUint32(nil, uint32(1000+i)), big))
	}
	require.NoError(t, wtx.Commit())
	require.Greater(t, wi.mxCommitFrame.LoadLocal(), uint32(htNPageOne), "setup: the log reaches the second segment")
	require.ErrorIs(t, db.LastAutoCheckpointError(), ErrBusy)

	// The segment fails from the commit's publication on: for its
	// checkpoint, not for the commit.
	orig := wi.shm
	t.Cleanup(func() { testCommitPostPublishHook, wi.shm = nil, orig })
	testCommitPostPublishHook = func() {
		wi.shm = &errorRegionShm{shm: orig, failRegion: 1, regionErr: errSegmentMap}
	}

	restartPut(t, db, 0, 1, 2)
	wi.shm = orig
	require.ErrorIs(t, db.LastAutoCheckpointError(), ErrBusy)
	require.NotErrorIs(t, db.LastAutoCheckpointError(), errSegmentMap)
	require.Zero(t, wi.liveNBackfill())

	require.NoError(t, rtx.Rollback())
	restartPut(t, db, 0, 1, 3)
	wi.shm = orig
	require.ErrorIs(t, db.LastAutoCheckpointError(), errSegmentMap)
	requireReadSlot0Free(t, wi)

	testCommitPostPublishHook = nil
	restartPut(t, db, 0, 1, 4)
	require.NoError(t, db.LastAutoCheckpointError())
	require.Equal(t, wi.mxCommitFrame.LoadLocal(), wi.liveNBackfill())
	restartCheck(t, db, 0, 1, 4)
}

// The reader's transaction and namespace are open before the segment fails,
// and the leaf of row 0 is not in its cache: the failure is the Get's.
func TestWalIndexMapError_ReaderFails(t *testing.T) {
	db, failSegment, restore := mapErrorDB(t)
	coldReaders(db)
	rtx, err := db.BeginRead()
	require.NoError(t, err)
	ns, err := rtx.GetNamespace("t1")
	require.NoError(t, err)
	failSegment()
	_, err = rtx.Get(ns, binary.BigEndian.AppendUint32(nil, 0))
	require.ErrorIs(t, err, errSegmentMap)

	restore()
	require.NoError(t, rtx.Rollback())
	restartCheck(t, db, 0, 1, 2)
	restartCheck(t, db, 1, 2, 1)
	require.NoError(t, db.IntegrityCheck())
}

// The writer reads the leaf of rows 0 and 1 to change row 1. With the page
// from before row 0's commit it would write that commit away. The
// transaction and namespace are open before the segment fails, and the leaf
// is not in the writer's cache: the failure is the Put's page read (the
// transaction never gets as far as writing a frame, which maps the segment
// too, in shmHashWrite).
func TestWalIndexMapError_WriterFails(t *testing.T) {
	db, failSegment, restore := mapErrorDB(t)
	db.pager.writerCache.clear() // the writer has to read its pages
	wtx, err := db.BeginWrite()
	require.NoError(t, err)
	ns, err := wtx.GetNamespace("t1")
	require.NoError(t, err)
	failSegment()
	err = wtx.Put(ns, binary.BigEndian.AppendUint32(nil, 1), bytes.Repeat([]byte{3}, 300))
	require.ErrorIs(t, err, errSegmentMap)

	restore()
	require.NoError(t, wtx.Rollback())
	restartCheck(t, db, 0, 1, 2)
	restartCheck(t, db, 1, 2, 1)
	restartPut(t, db, 1, 2, 3) // the writer goes on
	restartCheck(t, db, 0, 1, 2)
	restartCheck(t, db, 1, 2, 3)
	require.NoError(t, db.IntegrityCheck())
}

// A vacuum whose frames need a segment that cannot be mapped fails, in a spill of
// the copy back or in the commit, and leaves the database as it was: writeFrames
// has to return the error of setBatch.
func TestWalIndexMapError_VacuumFails(t *testing.T) {
	tempFilesIn(t)
	for _, step := range []string{"vacuum", "commit"} {
		opts := Options{CacheSize: 20, NoCommitSync: true, DisableAutoCheckpoint: true}
		if step == "commit" {
			opts.CacheSize = 2000 // no spill
		}
		db, want := holedFile(t, opts, 300)
		require.NoError(t, db.Checkpoint(CheckpointTruncate))
		last := lastRows(1, 10)[0]
		for db.pager.wal.nFrame.Load() < htNPageOne-20 {
			putRows(t, db, "a", last)
		}
		want = want.with("a", last)
		before := versionOf(t, db)
		wi := db.pager.wal.index
		orig := wi.shm
		wi.shm = &errorRegionShm{shm: orig, failRegion: 1, regionErr: errSegmentMap}
		tx := beginWrite(t, db)
		if err := tx.Vacuum(t.Context(), nil); step == "vacuum" {
			require.ErrorIs(t, err, errSegmentMap)
		} else {
			require.NoError(t, err)
		}
		require.ErrorIs(t, tx.Commit(), errSegmentMap)
		wi.shm = orig

		require.Equal(t, before, versionOf(t, db))
		requireNow(t, db, want)
		requireReopened(t, db, opts, want)
		vacuum(t, db)
		require.Greater(t, db.pager.wal.nFrame.Load(), uint32(htNPageOne), "setup: the vacuum needs a second segment")
		requireNow(t, db, want)
		require.NoError(t, db.Close())
	}
}

// The lookups themselves, and the raw page read and the page 1 counters read
// that go through them.
func TestWalIndexMapError_LookupsFail(t *testing.T) {
	db, failSegment, _ := mapErrorDB(t)
	wi := db.pager.wal.index
	mx := wi.mxCommitFrame.LoadLocal()
	region, err := wi.shm.region(1, true)
	require.NoError(t, err)
	seg, idx := htFrameSegIdx(mx)
	require.Equal(t, 1, seg)
	pgno := binary.NativeEndian.Uint32(region[htPgnoOffset(seg, idx):]) // the last commit's last page
	frame, err := wi.get(pgno, mx, 1)
	require.NoError(t, err)
	require.Equal(t, mx, frame)

	failSegment()
	_, err = wi.get(pgno, mx, 1)
	require.ErrorIs(t, err, errSegmentMap)
	_, err = wi.getInTxRange(pgno, mx, 1)
	require.ErrorIs(t, err, errSegmentMap)
	_, err = wi.getLatest(pgno)
	require.ErrorIs(t, err, errSegmentMap)
	_, err = db.pager.readRawPage(pgno, mx, nil)
	require.ErrorIs(t, err, errSegmentMap)
	_, _, err = db.pager.headerCountersAt(mx, 1, false)
	require.ErrorIs(t, err, errSegmentMap)

	// A lookup that ends below the segment does not map it.
	_, err = wi.get(pgno, htNPageOne, 1)
	require.NoError(t, err)
}

// A snapshot that is entirely in the database file has an empty frame window
// (minFrame above maxFrame, what a reader on slot 0 gets): its lookups touch
// no segment, so one that cannot be mapped does not fail them. walFindFrame
// returns before its loop for such a reader (wal.c:3538-3541 `if( iLast==0
// || (pWal->readLock==0 && pWal->bShmUnreliable==0) ){ *piRead = 0; return
// SQLITE_OK; }`).
func TestWalIndexLookup_EmptyWindowMapsNothing(t *testing.T) {
	db, failSegment, _ := mapErrorDB(t)
	wi := db.pager.wal.index
	mx := wi.mxCommitFrame.LoadLocal()
	seg, idx := htFrameSegIdx(mx)
	require.Equal(t, 1, seg)
	require.Less(t, idx, htNPage-1, "setup: frame mx+1 is in the same segment")
	failSegment()

	frame, err := wi.get(2, mx, mx+1)
	require.NoError(t, err)
	require.Zero(t, frame)
	frame, err = wi.getInTxRange(2, mx, mx+1)
	require.NoError(t, err)
	require.Zero(t, frame)
	frame, err = wi.shmHashGet(2, mx, mx+1)
	require.NoError(t, err)
	require.Zero(t, frame)

	heap, err := newWalIndex("", true)
	require.NoError(t, err)
	defer func() { _ = heap.close(false) }()
	require.NoError(t, heap.set(2, 1))
	for _, get := range []func(pgno, maxFrame, minFrame uint32) (uint32, error){heap.get, heap.getInTxRange, heap.shmHashGet} {
		frame, err = get(2, 1, 2)
		require.NoError(t, err)
		require.Zero(t, frame)
		frame, err = get(2, 1, 1)
		require.NoError(t, err)
		require.Equal(t, uint32(1), frame)
	}
}

// The same through a read transaction: once the log is backfilled, a reader
// takes slot 0 and reads every page, page 1 included, from the database
// file, with a segment of the log that cannot be mapped.
func TestWalIndexMapError_CheckpointedReaderReads(t *testing.T) {
	db, failSegment, restore := mapErrorDB(t)
	require.NoError(t, db.Checkpoint(CheckpointRestart))
	wi := db.pager.wal.index
	require.Equal(t, wi.mxCommitFrame.LoadLocal(), wi.liveNBackfill(), "setup: the log is backfilled")
	coldReaders(db)
	failSegment()
	defer restore()
	restartCheck(t, db, 0, 1, 2)
	restartCheck(t, db, 1, 2, 1)
}

// A lookup maps a segment that is in the wal-index file and fails on one that
// is not: it never extends the file. A reader's walIndexPage passes
// pWal->writeLock as the extend flag (wal.c:784-786), unixShmMap leaves a
// region beyond the end of the file unmapped for it (os_unix.c:5163-5164 `if(
// !bExtend ){ goto shmpage_out; }`) and walHashGet turns the missing page
// into an error (wal.c:1185-1187). A segment made of zeros would answer "not
// in the WAL" for every page.
func TestWalIndexLookup_MissingSegmentFails(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.shm")
	writer, err := newWalIndex(path, false)
	require.NoError(t, err)
	defer func() { _ = writer.close(false) }()
	const nFrames = htNPageOne + 10
	for f := uint32(1); f <= nFrames; f++ {
		require.NoError(t, writer.set(f+1, f))
	}
	info, err := os.Stat(path)
	require.NoError(t, err)
	require.Equal(t, int64(2*shmRegionSize), info.Size(), "setup: the writer made two segments")

	// The readers attach as other processes do: they find the file in use
	// (the probe of the DMS byte reports a shared lock) and leave it as it
	// is. In one process the election would truncate it (newPlatformShm).
	stubDMSFcntl(t, func(_ func(uintptr, int, *syscall.Flock_t) syscall.Errno, _ uintptr, cmd int, flock *syscall.Flock_t) (syscall.Errno, bool) {
		if cmd == syscall.F_GETLK {
			flock.Type = syscall.F_RDLCK
			return 0, true
		}
		return 0, false
	})
	attach := func() *walIndex {
		wi, err := newWalIndex(path, false)
		require.NoError(t, err)
		t.Cleanup(func() { _ = wi.close(false) })
		return wi
	}

	// A reader that has mapped nothing maps the second segment, which is in
	// the file, and finds the frame.
	frame, err := attach().shmHashGet(nFrames+1, nFrames, 1)
	require.NoError(t, err)
	require.Equal(t, uint32(nFrames), frame)

	// The file loses its second segment. A reader that has not mapped it
	// fails the lookup and leaves the file as it is.
	reader := attach()
	require.NoError(t, os.Truncate(path, shmRegionSize))
	frame, err = reader.shmHashGet(nFrames+1, nFrames, 1)
	require.ErrorIs(t, err, errShmSegmentMissing, "the lookup answered frame %d from a segment that is not in the file", frame)
	info, err = os.Stat(path)
	require.NoError(t, err)
	require.Equal(t, int64(shmRegionSize), info.Size(), "the lookup extended the wal-index file")
}

// TestShmLookupFileSize_CoversTheMappingGroup: the size a lookup requires of
// the wal-index file is the end of the group of segments one mmap covers,
// which is what region(seg, true) would extend a shorter file to. With 64 KiB
// OS pages a group is two segments: a file that holds segment 0 only must
// fail the lookup of segment 0, or the mapping would add segment 1 as zeros.
func TestShmLookupFileSize_CoversTheMappingGroup(t *testing.T) {
	for _, tc := range []struct {
		seg, regionsPerMap int
		want               int64
	}{
		{0, 1, 1 * shmRegionSize},
		{1, 1, 2 * shmRegionSize},
		{5, 1, 6 * shmRegionSize},
		{0, 2, 2 * shmRegionSize},
		{1, 2, 2 * shmRegionSize},
		{2, 2, 4 * shmRegionSize},
		{3, 2, 4 * shmRegionSize},
		{4, 8, 8 * shmRegionSize},
		{8, 8, 16 * shmRegionSize},
	} {
		require.Equal(t, tc.want, shmLookupFileSize(tc.seg, tc.regionsPerMap), "segment %d, %d segments per mapping", tc.seg, tc.regionsPerMap)
	}
}
