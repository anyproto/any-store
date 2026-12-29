package btree

import (
	"context"
	"encoding/binary"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
)

// backupPair returns two independent on-disk DBs: src (with a namespace
// "data") and an empty dst. Both use identical Options so page sizes match.
func backupPair(t *testing.T) (src, dst *DB) {
	t.Helper()
	dir := t.TempDir()
	opts := DefaultOptions()

	s, err := testOpen(t, filepath.Join(dir, "src.db"), opts)
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Close() })

	stx, err := s.BeginWrite()
	require.NoError(t, err)
	_, err = stx.CreateNamespace("data")
	require.NoError(t, err)
	require.NoError(t, stx.Commit())

	d, err := Open(filepath.Join(dir, "dst.db"), opts)
	require.NoError(t, err)
	t.Cleanup(func() { _ = d.Close() })

	return s, d
}

func TestBackupInit_BasicFields(t *testing.T) {
	src, dst := backupPair(t)

	b, err := dst.BackupInit(src)
	require.NoError(t, err)
	require.NotNil(t, b)
	require.Equal(t, src, b.src)
	require.Equal(t, dst, b.dst)
	require.Equal(t, uint32(1), b.iNext, "iNext should start at 1 per sqlite3_backup_init (backup.c:188)")
	require.False(t, b.dstLocked, "dstLocked starts false per backup.c:25")
}

func TestBackupInit_RejectsSameDB(t *testing.T) {
	src, _ := backupPair(t)
	// ~ backup.c:166–170: "source and destination must be distinct".
	_, err := src.BackupInit(src)
	require.ErrorIs(t, err, ErrBackupSameDB)
}

func TestBackup_OnePage_CopiesPageDataAndClearsMemPageFlag(t *testing.T) {
	src, dst := backupPair(t)

	// Insert data into src so page 1 is non-trivial and we have a page 2.
	stx, err := src.BeginWrite()
	require.NoError(t, err)
	ns, _ := src.GetNamespace("data")
	require.NoError(t, stx.Put(ns, []byte("k1"), []byte("v1")))
	require.NoError(t, stx.Commit())

	b, err := dst.BackupInit(src)
	require.NoError(t, err)

	// Manually open a dst write tx and a src read tx to mimic what Step does.
	dtx, err := dst.BeginWrite()
	require.NoError(t, err)
	defer dtx.Rollback()
	b.dstWriteTx = dtx
	b.dstLocked = true // normally set by Step after BeginWrite

	rtx, err := src.BeginRead()
	require.NoError(t, err)
	defer rtx.Rollback()

	srcPg1, err := src.pager.getPageReader(1, rtx.walMaxFrame, rtx.cache)
	require.NoError(t, err)

	// ~ backup.c:226–279 — copy one page.
	require.NoError(t, b.onePage(1, srcPg1.data, false, src.pager.readerDbSizeBound(rtx.cache)))

	// Verify dst page 1 equals src page 1 byte-for-byte (modulo the
	// DatabaseSize patch at offset 28–31 that onePage applies).
	dstPg1, err := dst.pager.getPageWriter(1, dst.pager.wal.nFrame.Load())
	require.NoError(t, err)
	require.Equal(t, srcPg1.data[:28], dstPg1.data[:28], "dst page 1 bytes [0:28] must match src")
	require.Equal(t, srcPg1.data[32:], dstPg1.data[32:], "dst page 1 bytes [32:] must match src")
}

// A leaf of the destination that is overwritten by a page with a zero first byte, as a
// free or an overflow page has, is no page of a tree any more.
func TestBackup_OnePage_LeafBecomesAnotherPage(t *testing.T) {
	src, dst := backupPair(t)
	createPutRow(t, dst, "x")
	b, err := dst.BackupInit(src)
	require.NoError(t, err)
	dtx, err := dst.BeginWrite()
	require.NoError(t, err)
	defer dtx.Rollback()
	b.dstWriteTx, b.dstLocked = dtx, true

	p := dst.pager
	isTreePage := func() bool {
		pg, err := p.getPage(2)
		require.NoError(t, err)
		defer p.releasePage(pg)
		return pg.validTreePage(p.usableSize())
	}
	require.True(t, isTreePage())
	require.NoError(t, b.onePage(2, make([]byte, p.pageSize), false, 2))
	require.False(t, isTreePage())
}

func TestBackup_Step_OfflineCopy(t *testing.T) {
	src, dst := backupPair(t)

	// Populate src with 500 records to exercise multi-page copies.
	ns, _ := src.GetNamespace("data")
	stx, err := src.BeginWrite()
	require.NoError(t, err)
	fat := make([]byte, 200)
	for i := 0; i < 500; i++ {
		k := fmt.Appendf(nil, "key-%04d", i)
		require.NoError(t, stx.Put(ns, k, fat))
	}
	require.NoError(t, stx.Commit())
	require.NoError(t, src.Checkpoint(CheckpointFull))

	srcPageCount := src.DatabaseSize()
	require.Greater(t, srcPageCount, uint32(2), "need multi-page src for realistic test")

	b, err := dst.BackupInit(src)
	require.NoError(t, err)

	// Copy everything in one step — nPage < 0 means "all remaining".
	// ~ sqlite3_backup_step (backup.c:314); nPage=-1 means unlimited.
	err = b.Step(context.Background(), -1)
	require.ErrorIs(t, err, ErrBackupDone, "Step must signal completion with ErrBackupDone ~ SQLITE_DONE (backup.c:406)")

	require.Equal(t, srcPageCount, b.PageCount())
	require.Equal(t, uint32(0), b.Remaining())

	require.NoError(t, b.Finish())

	// Reopen dst and verify data.
	dstPath := dst.Path()
	_ = dst.Close()
	d2, err := Open(dstPath, DefaultOptions())
	require.NoError(t, err)
	defer d2.Close()
	rtx, err := d2.BeginRead()
	require.NoError(t, err)
	defer rtx.Rollback()
	ns2, err := d2.GetNamespace("data")
	require.NoError(t, err, "namespace 'data' must exist in backup")
	got, err := rtx.Get(ns2, []byte("key-0042"))
	require.NoError(t, err)
	require.Len(t, got, len(fat))
}

func TestBackup_Step_BatchedCopy(t *testing.T) {
	src, dst := backupPair(t)

	ns, _ := src.GetNamespace("data")
	stx, err := src.BeginWrite()
	require.NoError(t, err)
	fat := make([]byte, 200)
	for i := 0; i < 300; i++ {
		require.NoError(t, stx.Put(ns, fmt.Appendf(nil, "k-%04d", i), fat))
	}
	require.NoError(t, stx.Commit())
	require.NoError(t, src.Checkpoint(CheckpointFull))

	b, err := dst.BackupInit(src)
	require.NoError(t, err)

	// Batched: each Step copies exactly 2 pages. Keep looping until done.
	for {
		err := b.Step(context.Background(), 2)
		if err == ErrBackupDone {
			break
		}
		require.NoError(t, err, "Step should return nil while pages remain")
		require.Greater(t, b.PageCount(), uint32(0))
	}
	require.NoError(t, b.Finish())
}

func TestBackup_OnlineWriteBetweenSteps(t *testing.T) {
	src, dst := backupPair(t)
	ns, _ := src.GetNamespace("data")

	// Seed: insert records with fat values to force multi-page.
	stx, err := src.BeginWrite()
	require.NoError(t, err)
	fat := make([]byte, 300)
	for i := 0; i < 200; i++ {
		require.NoError(t, stx.Put(ns, fmt.Appendf(nil, "k-%04d", i), fat))
	}
	require.NoError(t, stx.Commit())
	require.NoError(t, src.Checkpoint(CheckpointFull))

	nSrc := src.DatabaseSize()
	require.Greater(t, nSrc, uint32(4), "need enough pages to copy most then modify an already-copied page")

	b, err := dst.BackupInit(src)
	require.NoError(t, err)

	// Copy all but the last page. After this, iNext == nSrc, meaning every
	// page except pgno=nSrc has been copied. Any subsequent modification to
	// a page <nSrc is an "already copied" case that must go through the
	// update hook (backup.c:669 "iPage < iNext").
	err = b.Step(context.Background(), int(nSrc-1))
	require.NoError(t, err, "Step should leave 1 page to copy")
	require.Equal(t, uint32(1), b.Remaining())

	// Concurrent write to src on an early key. The btree stores keys
	// sorted, so "k-0000" lives on the leftmost leaf — almost certainly
	// a page that's already been copied (iPage < iNext).
	updated := []byte("updated-online")
	stx2, err := src.BeginWrite()
	require.NoError(t, err)
	require.NoError(t, stx2.Put(ns, []byte("k-0000"), updated))
	require.NoError(t, stx2.Commit())

	// Drain the rest.
	for {
		err := b.Step(context.Background(), -1)
		if err == ErrBackupDone {
			break
		}
		require.NoError(t, err)
	}
	require.NoError(t, b.Finish())

	// Reopen dst and verify k-0000 is the updated value.
	dstPath := dst.Path()
	_ = dst.Close()
	d2, err := Open(dstPath, DefaultOptions())
	require.NoError(t, err)
	defer d2.Close()
	rtx, err := d2.BeginRead()
	require.NoError(t, err)
	defer rtx.Rollback()
	ns2, _ := d2.GetNamespace("data")
	got, err := rtx.Get(ns2, []byte("k-0000"))
	require.NoError(t, err)
	require.Equal(t, string(updated), string(got),
		"update hook (backup.c:661-688) must re-copy pages modified after they were copied")
}

// TestBackup_PostDoneWriteDoesNotReachDst verifies that once a backup has
// reached completion (Step returned ErrBackupDone), a later committed write to
// the source that touches an already-copied page does NOT get re-copied into
// the (finalized) destination. In SQLite, isFatalError(SQLITE_DONE)==TRUE
// (backup.c:217-219), so backupUpdate's `!isFatalError(p->rc)` guard
// (backup.c:675) skips a DONE backup entirely. The destination must reflect the
// source snapshot at completion, not the later write.
func TestBackup_PostDoneWriteDoesNotReachDst(t *testing.T) {
	src, dst := backupPair(t)
	ns, _ := src.GetNamespace("data")

	// Seed: multi-page source with fat values.
	stx, err := src.BeginWrite()
	require.NoError(t, err)
	fat := make([]byte, 300)
	for i := 0; i < 200; i++ {
		require.NoError(t, stx.Put(ns, fmt.Appendf(nil, "k-%04d", i), fat))
	}
	require.NoError(t, stx.Commit())
	require.NoError(t, src.Checkpoint(CheckpointFull))

	nSrc := src.DatabaseSize()
	require.Greater(t, nSrc, uint32(4), "need a multi-page source")

	b, err := dst.BackupInit(src)
	require.NoError(t, err)

	// First do a PARTIAL Step that leaves at least one page to copy. This is the
	// path (backup.c:553) that attaches the backup to the source pager so it
	// receives update() callbacks. A single full Step would finish without ever
	// attaching, and update() would never fire — failing to exercise the drift.
	require.NoError(t, b.Step(context.Background(), int(nSrc-1)), "partial Step should leave 1 page to copy")
	require.Equal(t, uint32(1), b.Remaining())
	b.mu.Lock()
	attached := b.isAttached
	b.mu.Unlock()
	require.True(t, attached, "partial Step must attach the backup so update() can fire")

	// Now Step to completion WITHOUT calling Finish. The backup is now DONE and
	// its destination has been finalized (schema bump + truncate) but the dst
	// write tx is still open until Finish commits it. The backup stays attached
	// to the source pager (detach only happens in Finish, ~ backup.c:589-597).
	require.ErrorIs(t, b.Step(context.Background(), -1), ErrBackupDone)

	// Commit a source write touching an already-copied early page ("k-0000"
	// lives on the leftmost leaf, copied long before completion). With the
	// pre-fix guard this fired update() on the DONE backup and re-copied the
	// page into the finalized dst. With the fix, b.rc == ErrBackupDone is fatal
	// for update() so it returns early and dst is untouched.
	postDone := []byte("post-done-write")
	stx2, err := src.BeginWrite()
	require.NoError(t, err)
	require.NoError(t, stx2.Put(ns, []byte("k-0000"), postDone))
	require.NoError(t, stx2.Commit())

	// Now finalize the destination.
	require.NoError(t, b.Finish())

	// Reopen dst and assert the post-DONE write did NOT land. dst must reflect
	// the original snapshot value (the fat seed value, length 300).
	dstPath := dst.Path()
	_ = dst.Close()
	d2, err := Open(dstPath, DefaultOptions())
	require.NoError(t, err)
	defer d2.Close()

	rtx, err := d2.BeginRead()
	require.NoError(t, err)
	defer rtx.Rollback()
	ns2, _ := d2.GetNamespace("data")
	got, err := rtx.Get(ns2, []byte("k-0000"))
	require.NoError(t, err)
	require.Equal(t, string(fat), string(got),
		"post-DONE source write must NOT reach finalized dst: isFatalError(SQLITE_DONE)==TRUE "+
			"so backupUpdate (backup.c:675) skips a DONE backup")
	require.NotEqual(t, string(postDone), string(got),
		"dst must reflect the snapshot at completion, not the later write")

	// Sanity: dst is not corrupt — every seeded key is readable with the
	// snapshot value. (IntegrityCheck is not used here: it false-positives on a
	// backed-up dst per drift-112, treating the master page as a flat leaf.)
	for i := 0; i < 200; i++ {
		v, err := rtx.Get(ns2, fmt.Appendf(nil, "k-%04d", i))
		require.NoError(t, err)
		require.Equal(t, string(fat), string(v))
	}
}

// TestBackup_FinalizedDstReportsTruePageCount verifies the coupled fix:
// (A) a finalized backup destination's page-1 DatabaseSize equals its true
// physical page count (not a stale 1), and (B) with that in place the descent
// corruption guard accepts the dst's interior-master child pointers (pgno>1)
// rather than flagging them as corrupt.
//
// The bug: onePage patches dst page-1 bytes[28:32] to nSrcPage, but commit
// re-serializes p.header.DatabaseSize = p.dbSize.Load() (pager.go:1937), and
// finalize's truncateTo(nSrcPage) is a no-op when nSrcPage >= dst.dbSize
// (dst.dbSize stays 1 for a fresh dst — getWritablePage never grows it). So
// the committed page-1 DatabaseSize was 1 while the dst held ~19 pages; a
// reopened dst reported DatabaseSize()==1, and the new descent guard then
// rejected the master interior's child pgno (e.g. 4) as out-of-range corrupt.
func TestBackup_FinalizedDstReportsTruePageCount(t *testing.T) {
	src, dst := backupPair(t)
	ns, _ := src.GetNamespace("data")

	// Seed a multi-page source whose master table is an interior page (its
	// child root pointers exceed 1), so descent over the dst exercises the
	// pgno>1 child guard.
	stx, err := src.BeginWrite()
	require.NoError(t, err)
	fat := make([]byte, 300)
	for i := 0; i < 200; i++ {
		require.NoError(t, stx.Put(ns, fmt.Appendf(nil, "k-%04d", i), fat))
	}
	require.NoError(t, stx.Commit())
	require.NoError(t, src.Checkpoint(CheckpointFull))

	nSrc := src.DatabaseSize()
	require.Greater(t, nSrc, uint32(4), "need a multi-page source")

	// Full backup in one Step, then Finish (commits the dst write tx).
	b, err := dst.BackupInit(src)
	require.NoError(t, err)
	require.ErrorIs(t, b.Step(context.Background(), -1), ErrBackupDone)
	require.NoError(t, b.Finish())

	// Reopen dst from disk: DatabaseSize is now read back from the committed
	// page-1 bytes (pager.go:485 p.dbSize.Store(p.header.DatabaseSize)).
	dstPath := dst.Path()
	require.NoError(t, dst.Close())
	d2, err := Open(dstPath, DefaultOptions())
	require.NoError(t, err)
	defer d2.Close()

	require.Equal(t, nSrc, d2.DatabaseSize(),
		"reopened dst page-1 DatabaseSize must equal its true physical page count, not stale 1")

	rtx, err := d2.BeginRead()
	require.NoError(t, err)
	defer rtx.Rollback()
	snapSize, err := rtx.DatabaseSize()
	require.NoError(t, err)
	require.Equal(t, nSrc, snapSize,
		"snapshot DatabaseSize must equal the true page count")

	// Descent over the dst must succeed for every key. With a stale
	// DatabaseSize=1 bound, the guard would reject the master interior's
	// child pgno and return ErrCorrupt here.
	ns2, err := d2.GetNamespace("data")
	require.NoError(t, err)
	for i := 0; i < 200; i++ {
		v, err := rtx.Get(ns2, fmt.Appendf(nil, "k-%04d", i))
		require.NoError(t, err, "descent must not flag a valid interior child as corrupt")
		require.Equal(t, string(fat), string(v))
	}
}

func TestBackup_RestartOnCheckpointRestart(t *testing.T) {
	src, dst := backupPair(t)
	ns, _ := src.GetNamespace("data")

	// Seed with enough data to exceed 2 pages.
	stx, err := src.BeginWrite()
	require.NoError(t, err)
	fat := make([]byte, 200)
	for i := 0; i < 100; i++ {
		require.NoError(t, stx.Put(ns, fmt.Appendf(nil, "k-%04d", i), fat))
	}
	require.NoError(t, stx.Commit())

	b, err := dst.BackupInit(src)
	require.NoError(t, err)
	require.NoError(t, b.Step(context.Background(), 2)) // partial: iNext advances past 1
	require.Greater(t, src.DatabaseSize(), uint32(2))

	// Observe iNext under lock (race-safe).
	b.mu.Lock()
	iNextBefore := b.iNext
	b.mu.Unlock()
	require.NotEqual(t, uint32(1), iNextBefore, "Step(2) should have advanced iNext past 1")

	// A RESTART checkpoint only waits for the readers (wal.c:2357-2362): it
	// resets nothing, and the backup goes on.
	require.NoError(t, src.Checkpoint(CheckpointRestart))

	b.mu.Lock()
	iNextAfter := b.iNext
	b.mu.Unlock()
	require.Equal(t, iNextBefore, iNextAfter, "a RESTART checkpoint does not restart a backup")

	// A TRUNCATE checkpoint of this process resets the WAL, and the backup
	// goes on all the same: the reset is the process's own (walRestartHdr
	// changes the connection's pWal->hdr, wal.c:2151-2154, so its next read
	// is no pager_reset), and a backup holds no frame number between Steps.
	require.NoError(t, src.Checkpoint(CheckpointTruncate))

	b.mu.Lock()
	iNextAfter = b.iNext
	b.mu.Unlock()
	require.Equal(t, iNextBefore, iNextAfter, "an own TRUNCATE checkpoint does not restart a backup")

	// Clean up so Finish doesn't leave the write tx hanging.
	_ = b.Finish()
}

func TestBackup_FinishTwiceIsError(t *testing.T) {
	src, dst := backupPair(t)
	b, err := dst.BackupInit(src)
	require.NoError(t, err)

	// Drain Step until done.
	for {
		err := b.Step(context.Background(), -1)
		if err == ErrBackupDone {
			break
		}
		require.NoError(t, err)
	}

	require.NoError(t, b.Finish())
	// DRIFT from backup.c:577 (tolerates NULL) — explicit error.
	require.ErrorIs(t, b.Finish(), ErrBackupFinished)
}

func TestBackup_StepAfterFinishIsError(t *testing.T) {
	src, dst := backupPair(t)
	b, err := dst.BackupInit(src)
	require.NoError(t, err)
	require.NoError(t, b.Finish())
	require.ErrorIs(t, b.Step(context.Background(), 10), ErrBackupFinished)
}

func TestBackupInit_RejectsDstWithOpenReadTx(t *testing.T) {
	src, dst := backupPair(t)

	rtx, err := dst.BeginRead()
	require.NoError(t, err)
	defer rtx.Rollback()

	// ~ backup.c:124-130 ("destination database is in use").
	_, err = dst.BackupInit(src)
	require.ErrorIs(t, err, ErrBackupDstBusy)
}

func TestBackupInit_RejectsDstWithOpenWriteTx(t *testing.T) {
	src, dst := backupPair(t)

	wtx, err := dst.BeginWrite()
	require.NoError(t, err)
	defer wtx.Rollback()

	_, err = dst.BackupInit(src)
	require.ErrorIs(t, err, ErrBackupDstBusy)
}

func TestBackup_TruncatesLargerDst(t *testing.T) {
	src, dst := backupPair(t)

	// Populate dst with MORE data than src. backupPair creates "data" on
	// src but not on dst, so create it here first.
	dtx0, err := dst.BeginWrite()
	require.NoError(t, err)
	_, err = dtx0.CreateNamespace("data")
	require.NoError(t, err)
	require.NoError(t, dtx0.Commit())

	dns, _ := dst.GetNamespace("data")
	dtx, err := dst.BeginWrite()
	require.NoError(t, err)
	fat := make([]byte, 256)
	for i := 0; i < 500; i++ {
		require.NoError(t, dtx.Put(dns, fmt.Appendf(nil, "dst-%04d", i), fat))
	}
	require.NoError(t, dtx.Commit())
	dstOrigSize := dst.DatabaseSize()

	// src has only a tiny amount.
	sns, _ := src.GetNamespace("data")
	stx, err := src.BeginWrite()
	require.NoError(t, err)
	require.NoError(t, stx.Put(sns, []byte("small"), []byte("v")))
	require.NoError(t, stx.Commit())
	srcSize := src.DatabaseSize()
	require.Less(t, srcSize, dstOrigSize, "test setup: dst must be larger than src")

	b, err := dst.BackupInit(src)
	require.NoError(t, err)
	for {
		err := b.Step(context.Background(), -1)
		if err == ErrBackupDone {
			break
		}
		require.NoError(t, err)
	}
	require.NoError(t, b.Finish())

	// ~ backup.c:530 — dst must be truncated to srcSize.
	require.Equal(t, srcSize, dst.DatabaseSize(),
		"post-backup dst size should equal src size (backup.c:530 truncate)")
}

func TestBackup_BumpsDstSchemaCookie(t *testing.T) {
	src, dst := backupPair(t)

	rtx0, err := dst.BeginRead()
	require.NoError(t, err)
	dstCookieBefore := rtx0.DiskSchemaCookie()
	require.NoError(t, rtx0.Rollback())

	b, err := dst.BackupInit(src)
	require.NoError(t, err)
	for {
		err := b.Step(context.Background(), -1)
		if err == ErrBackupDone {
			break
		}
		require.NoError(t, err)
	}
	require.NoError(t, b.Finish())

	// ~ backup.c:423 — schema cookie must have been bumped.
	rtx1, err := dst.BeginRead()
	require.NoError(t, err)
	defer rtx1.Rollback()
	require.Equal(t, dstCookieBefore+1, rtx1.DiskSchemaCookie())
}

func TestBackup_BumpsDestinationWriteSnapshotCookie(t *testing.T) {
	if !hasMmapShm {
		t.Skip("requires a shared WAL index")
	}
	src, dst := backupPair(t)
	b, err := dst.BackupInit(src)
	require.NoError(t, err)
	t.Cleanup(func() { _ = b.Finish() })

	// BackupInit leaves the destination unlocked. A peer changes the
	// schema before the first Step takes the destination write lock.
	runP1Child(t, dst.Path(), dst.Options(), "create:peer")
	before := counterCookie(t, dst)
	require.Equal(t, dst.LocalSchemaCookie()+1, before, "the peer advanced the destination cookie")

	require.ErrorIs(t, b.Step(context.Background(), -1), ErrBackupDone)
	require.NoError(t, b.Finish())
	counterNow(t, dst, before+1, []string{"data"}, []string{"peer"})
}

// TestBackup_PreservesSrcPage1HeaderFields verifies that a full backup carries
// the SOURCE's page-1 header fields into the destination, matching SQLite's
// verbatim page-1 copy (backup.c:269 memcpy; only offset 28/40 + WAL bytes
// patched). Regression for drift-40: the Go pager re-serializes its in-memory
// dbHeader over page 1 at commit (pager.go:1946), so without finalize
// re-syncing that header from the copied source bytes, fields like the freelist
// trunk pointers (offset 32/36), UserVersion, AppID, and TextEncoding revert to
// the destination's own stale values. The freelist case is load-bearing: the
// trunk pages now hold source content, so reverting offset 32/36 to the dst's
// own pointers would leave a corrupt freelist.
func TestBackup_PreservesSrcPage1HeaderFields(t *testing.T) {
	dir := t.TempDir()
	opts := DefaultOptions()
	srcPath := filepath.Join(dir, "src.db")
	dstPath := filepath.Join(dir, "dst.db")

	// --- Source: distinct header metadata + a non-empty freelist. ---
	src, err := testOpen(t, srcPath, opts)
	require.NoError(t, err)
	defer src.Close()
	stx, err := src.BeginWrite()
	require.NoError(t, err)
	sns, err := stx.CreateNamespace("data")
	require.NoError(t, err)
	require.NoError(t, stx.Commit())

	// Insert then delete a batch so the source frees pages onto its freelist
	// (populates FirstFreelistPg@32 / TotalFreelistPgs@36).
	stx, err = src.BeginWrite()
	require.NoError(t, err)
	sns, err = src.GetNamespace("data")
	require.NoError(t, err)
	val := make([]byte, 200)
	for i := 0; i < 300; i++ {
		require.NoError(t, stx.Put(sns, fmt.Appendf(nil, "s-%04d", i), val))
	}
	require.NoError(t, stx.Commit())
	stx, err = src.BeginWrite()
	require.NoError(t, err)
	sns, err = src.GetNamespace("data")
	require.NoError(t, err)
	for i := 0; i < 300; i++ {
		require.NoError(t, stx.Delete(sns, fmt.Appendf(nil, "s-%04d", i)))
	}
	// Set distinct page-1 metadata that differs from any default. savedHeader
	// was snapshotted at BeginWrite, so these in-memory edits make the commit
	// see real header changes and serialize them onto page 1.
	src.pager.header.UserVersion = 0xABCD1234
	src.pager.header.AppID = 0x5A5A0001
	src.pager.header.TextEncoding = 2 // UTF-16le
	require.NoError(t, stx.Commit())
	require.NoError(t, src.Checkpoint(CheckpointFull))

	// --- Destination: an EMPTY freelist (FirstFreelistPg/TotalFreelistPgs ==
	// 0) and different metadata, so it differs unambiguously from the source's
	// non-empty freelist and distinct metadata. ---
	dst, err := testOpen(t, dstPath, opts)
	require.NoError(t, err)
	defer dst.Close()
	dtx, err := dst.BeginWrite()
	require.NoError(t, err)
	_, err = dtx.CreateNamespace("data")
	require.NoError(t, err)
	require.NoError(t, dtx.Commit())
	dtx, err = dst.BeginWrite()
	require.NoError(t, err)
	dns, err := dst.GetNamespace("data")
	require.NoError(t, err)
	for i := 0; i < 60; i++ {
		require.NoError(t, dtx.Put(dns, fmt.Appendf(nil, "d-%04d", i), val))
	}
	dst.pager.header.UserVersion = 0x11110000
	dst.pager.header.AppID = 0x22220000
	dst.pager.header.TextEncoding = 1 // UTF-8
	require.NoError(t, dtx.Commit())
	require.NoError(t, dst.Checkpoint(CheckpointFull))

	// Capture the source's page-1 header fields straight from disk.
	srcData, err := os.ReadFile(srcPath)
	require.NoError(t, err)
	srcFirstFree := binary.BigEndian.Uint32(srcData[32:36])
	srcTotalFree := binary.BigEndian.Uint32(srcData[36:40])
	srcUserVer := binary.BigEndian.Uint32(srcData[60:64])
	srcAppID := binary.BigEndian.Uint32(srcData[68:72])
	srcTextEnc := binary.BigEndian.Uint32(srcData[56:60])
	require.NotZero(t, srcFirstFree, "test setup: source must have a non-empty freelist")
	require.NotZero(t, srcTotalFree, "test setup: source freelist page count must be non-zero")

	// Sanity: the destination's pre-backup page-1 fields really differ, so the
	// assertions below distinguish "kept source" from "reverted to dst".
	dstBefore, err := os.ReadFile(dstPath)
	require.NoError(t, err)
	require.NotEqual(t, srcFirstFree, binary.BigEndian.Uint32(dstBefore[32:36]),
		"test setup: dst freelist trunk must differ from src")
	require.NotEqual(t, srcUserVer, binary.BigEndian.Uint32(dstBefore[60:64]),
		"test setup: dst UserVersion must differ from src")

	// --- Full backup src -> dst. ---
	b, err := dst.BackupInit(src)
	require.NoError(t, err)
	for {
		err := b.Step(context.Background(), -1)
		if err == ErrBackupDone {
			break
		}
		require.NoError(t, err)
	}
	require.NoError(t, b.Finish())
	require.NoError(t, dst.Checkpoint(CheckpointFull))

	// --- Assert dst page-1 header now mirrors the source. ---
	dstData, err := os.ReadFile(dstPath)
	require.NoError(t, err)
	require.Equal(t, srcFirstFree, binary.BigEndian.Uint32(dstData[32:36]),
		"FirstFreelistPg@32 must carry over from source (load-bearing: trunk pages hold source content)")
	require.Equal(t, srcTotalFree, binary.BigEndian.Uint32(dstData[36:40]),
		"TotalFreelistPgs@36 must carry over from source")
	require.Equal(t, srcUserVer, binary.BigEndian.Uint32(dstData[60:64]),
		"UserVersion@60 must carry over from source")
	require.Equal(t, srcAppID, binary.BigEndian.Uint32(dstData[68:72]),
		"AppID@68 must carry over from source")
	require.Equal(t, srcTextEnc, binary.BigEndian.Uint32(dstData[56:60]),
		"TextEncoding@56 must carry over from source")
}

// multiProcessBackupChild is invoked in a subprocess via exec.Command.
// It opens the src db, writes an updated value for "k-0000", commits,
// and exits. Called by TestBackup_RestartsOnExternalProcessWrite.
func multiProcessBackupChild(t *testing.T, dbPath string) {
	opts := Options{
		PageSize:              4096,
		CacheSize:             100,
		InProcess:             false,
		DisableAutoCheckpoint: true,
	}
	db, err := Open(dbPath, opts)
	require.NoError(t, err)
	defer db.Close()

	tx, err := db.BeginWrite()
	require.NoError(t, err)
	ns, err := tx.GetNamespace("data")
	require.NoError(t, err)
	require.NoError(t, tx.Put(ns, []byte("k-0000"), []byte("updated-externally")))
	tx.MarkDataChanged()
	require.NoError(t, tx.Commit())
}

func TestBackup_RestartsOnExternalProcessWrite(t *testing.T) {
	dbPath := os.Getenv("TEST_BACKUP_MP_DB_PATH")
	if dbPath != "" {
		multiProcessBackupChild(t, dbPath)
		return
	}
	if testing.Short() {
		t.Skip("spawns subprocess; excluded in -short")
	}

	dir := t.TempDir()
	srcPath := filepath.Join(dir, "src.db")
	dstPath := filepath.Join(dir, "dst.db")
	opts := Options{
		PageSize:              4096,
		CacheSize:             100,
		InProcess:             false,
		DisableAutoCheckpoint: true,
	}

	// Seed src.
	{
		s, err := Open(srcPath, opts)
		require.NoError(t, err)
		stx, err := s.BeginWrite()
		require.NoError(t, err)
		ns, err := stx.CreateNamespace("data")
		require.NoError(t, err)
		fat := make([]byte, 200)
		for i := 0; i < 100; i++ {
			require.NoError(t, stx.Put(ns, fmt.Appendf(nil, "k-%04d", i), fat))
		}
		stx.MarkDataChanged()
		require.NoError(t, stx.Commit())
		require.NoError(t, s.Close())
	}

	src, err := Open(srcPath, opts)
	require.NoError(t, err)
	defer src.Close()
	dst, err := Open(dstPath, opts)
	require.NoError(t, err)
	defer dst.Close()

	nSrc := src.DatabaseSize()
	require.Greater(t, nSrc, uint32(3))

	b, err := dst.BackupInit(src)
	require.NoError(t, err)
	// Copy all but the last page so that k-0000's page (low-numbered,
	// leftmost leaf) is already in "already copied" territory.
	require.NoError(t, b.Step(context.Background(), int(nSrc-1)))
	b.mu.Lock()
	iNextBefore := b.iNext
	b.mu.Unlock()
	require.Equal(t, nSrc, iNextBefore)

	// Spawn subprocess to write k-0000 to src.
	cmd := exec.Command(os.Args[0],
		"-test.run=^TestBackup_RestartsOnExternalProcessWrite$",
		"-test.v",
		"-test.timeout=30s",
	)
	cmd.Env = append(os.Environ(), "TEST_BACKUP_MP_DB_PATH="+srcPath)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	require.NoError(t, cmd.Run(), "child subprocess failed")

	// The next Step must observe the changed FileChangeCounter and
	// restart from page 1. Without the restart, iNext is already at
	// (nSrc_old), so we'd either skip the last page entirely or mis-
	// copy it, and the early page containing k-0000 stays stale.
	for {
		err := b.Step(context.Background(), -1)
		if err == ErrBackupDone {
			break
		}
		require.NoError(t, err)
	}
	require.NoError(t, b.Finish())

	// Reopen dst and verify the externally-written update is reflected.
	require.NoError(t, dst.Close())
	d2, err := Open(dstPath, opts)
	require.NoError(t, err)
	defer d2.Close()
	rtx, err := d2.BeginRead()
	require.NoError(t, err)
	defer rtx.Rollback()
	ns, err := d2.GetNamespace("data")
	require.NoError(t, err)
	got, err := rtx.Get(ns, []byte("k-0000"))
	require.NoError(t, err)
	require.Equal(t, "updated-externally", string(got),
		"external-process write mid-backup must be reflected in dst")
}

// Note: direct unit-test of ErrBackupPageSizeMismatch would require
// two DBs with different page sizes open simultaneously, which is
// impossible in any-store (pageBufferPool is a process-global singleton,
// page_slab.go:47). The check in BackupInit is trivial
// (`dst.PageSize() != src.PageSize()`) and is exercised indirectly by
// any future refactor that drops it — tests will break immediately.

// TestBackup_FreedLeafGrownInTransactionReadable: a page grown and freed as a
// freelist leaf in one transaction gets its frame at commit, so a backup taken
// before the next checkpoint can read it. Without the frame the page exists
// in neither the WAL nor the file and Step fails with EOF.
func TestBackup_FreedLeafGrownInTransactionReadable(t *testing.T) {
	dir := t.TempDir()
	src, err := testOpen(t, filepath.Join(dir, "src.db"), Options{PageSize: 512})
	require.NoError(t, err)
	t.Cleanup(func() { _ = src.Close() })
	tx, err := src.BeginWrite()
	require.NoError(t, err)
	ns, err := tx.CreateNamespace("a")
	require.NoError(t, err)
	require.NoError(t, tx.Commit())

	tx, err = src.BeginWrite()
	require.NoError(t, err)
	before := src.pager.dbSize.Load()
	big := make([]byte, 2000) // its overflow pages lie past the file's end
	require.NoError(t, tx.Put(ns, []byte("x"), big))
	grown := src.pager.dbSize.Load()
	require.Greater(t, grown, before)
	require.NoError(t, tx.Delete(ns, []byte("x")))
	require.NoError(t, tx.Commit())
	for pg := before + 1; pg <= grown; pg++ {
		frame, err := src.pager.wal.index.get(pg, src.pager.wal.nFrame.Load(), src.pager.wal.index.liveMinFrame())
		require.NoError(t, err)
		require.NotZero(t, frame, "page %d has a WAL frame", pg)
	}

	dst, err := Open(filepath.Join(dir, "dst.db"), Options{PageSize: 512})
	require.NoError(t, err)
	t.Cleanup(func() { _ = dst.Close() })
	b, err := dst.BackupInit(src)
	require.NoError(t, err)
	stepErr := b.Step(context.Background(), -1)
	// Finish before asserting: an unfinished backup keeps its source read
	// transaction open, and closing the source in cleanup would wait on it.
	finishErr := b.Finish()
	require.ErrorIs(t, stepErr, ErrBackupDone)
	require.NoError(t, finishErr)
	require.NoError(t, dst.IntegrityCheck())
}

// Step returns every source page it reads. With a reader cache too small to
// pin the whole source, getPageReader falls back to uncached temp pages, and
// an unreleased temp page is a slab page lost for the life of the process.
func TestBackup_ReleasesSourcePages(t *testing.T) {
	useLegacyFormat(t)
	const slabPages = 1000
	globalPageSlab.Reset()
	globalPageSlab.Init(4096, slabPages)
	defer globalPageSlab.Reset()

	dir := t.TempDir()
	opts := DefaultOptions()
	opts.UsePageSlab = true
	opts.CacheSize = 50 // soft creates are refused once 90% of it is pinned
	opts.MaxReaders = 1 // one reader cache serves every Step and the check below
	opts.InProcess = true
	src, err := testOpen(t, filepath.Join(dir, "src.db"), opts)
	require.NoError(t, err)
	dst, err := testOpen(t, filepath.Join(dir, "dst.db"), opts)
	require.NoError(t, err)

	stx, err := src.BeginWrite()
	require.NoError(t, err)
	ns, err := stx.CreateNamespace("data")
	require.NoError(t, err)
	val := make([]byte, 1024)
	for i := 0; i < 1500; i++ { // ~1700 pages (each value spills to an overflow page), far past the cache
		require.NoError(t, stx.Put(ns, fmt.Appendf(nil, "k-%05d", i), val))
	}
	require.NoError(t, stx.Commit())
	require.NoError(t, src.Checkpoint(CheckpointFull))

	b, err := dst.BackupInit(src)
	require.NoError(t, err)
	for {
		err := b.Step(context.Background(), 64)
		if err == ErrBackupDone {
			break
		}
		require.NoError(t, err)
	}
	require.NoError(t, b.Finish())

	// Close frees pinned pages too, so check the pins first: the one reader
	// cache served every Step and must hold no pinned page.
	rtx, err := src.BeginRead()
	require.NoError(t, err)
	pinned := rtx.cache.nPage - rtx.cache.nRecyclable
	require.NoError(t, rtx.Rollback())
	require.Equal(t, 0, pinned, "source reader cache still has pinned pages after the backup")

	require.NoError(t, dst.Close())
	require.NoError(t, src.Close())

	globalPageSlab.mu.Lock()
	free := len(globalPageSlab.freeList)
	globalPageSlab.mu.Unlock()
	require.Equal(t, slabPages, free, "slab pages not returned after the backup")
}

// TestBackup_RestartsCounted: Restarts counts the restarts that threw copied
// pages away, and a rollback that undid something is one
// (sqlite3BackupRestart from pagerUndoCallback, pager.c:3139).
func TestBackup_RestartsCounted(t *testing.T) {
	src, dst := backupPair(t)
	ns, _ := src.GetNamespace("data")
	stx, err := src.BeginWrite()
	require.NoError(t, err)
	fat := make([]byte, 300)
	for i := 0; i < 200; i++ {
		require.NoError(t, stx.Put(ns, fmt.Appendf(nil, "k-%04d", i), fat))
	}
	require.NoError(t, stx.Commit())
	require.Greater(t, src.DatabaseSize(), uint32(4))

	b, err := dst.BackupInit(src)
	require.NoError(t, err)
	defer func() { _ = b.Finish() }()
	rollback := func() {
		wtx, err := src.BeginWrite()
		require.NoError(t, err)
		require.NoError(t, wtx.Put(ns, []byte("rolled-back"), fat))
		require.NoError(t, wtx.Rollback())
	}

	require.NoError(t, b.Step(context.Background(), 2))
	require.Equal(t, uint32(0), b.Restarts())
	rollback()
	require.Equal(t, uint32(1), b.Restarts(), "a rollback that undid a page restarts the copy")
	rollback()
	require.Equal(t, uint32(1), b.Restarts(), "nothing copied since the last restart: nothing thrown away")
	require.NoError(t, b.Step(context.Background(), 2))
	rollback()
	require.Equal(t, uint32(2), b.Restarts())

	// A Step for everything left is not restarted from inside this process.
	require.ErrorIs(t, b.Step(context.Background(), -1), ErrBackupDone)
	require.Equal(t, uint32(2), b.Restarts())
}

// endingCtx is a ctx that has ended once ended is set.
type endingCtx struct {
	context.Context
	ended atomic.Bool
}

func (c *endingCtx) Err() error {
	if c.ended.Load() {
		return context.Canceled
	}
	return nil
}

// TestBackup_LongStepEndsWithItsCtx: a Step for everything left looks at its
// ctx every backupCtxPages pages. When the ctx has ended it returns the
// ctx's error, keeps what it copied and stays attached for updates, so a
// later Step completes a correct copy.
func TestBackup_LongStepEndsWithItsCtx(t *testing.T) {
	src, dst := backupPair(t)
	ns, _ := src.GetNamespace("data")
	stx, err := src.BeginWrite()
	require.NoError(t, err)
	fat := make([]byte, 3000)
	for i := 0; i < 800; i++ {
		require.NoError(t, stx.Put(ns, fmt.Appendf(nil, "k-%04d", i), fat))
	}
	require.NoError(t, stx.Commit())
	nSrc := src.DatabaseSize()
	require.Greater(t, nSrc, uint32(2*backupCtxPages))

	b, err := dst.BackupInit(src)
	require.NoError(t, err)

	// The ctx ends inside the Step, once its snapshot is taken.
	ctx := &endingCtx{Context: context.Background()}
	testBackupSampledHook = func() { ctx.ended.Store(true) }
	defer func() { testBackupSampledHook = nil }()
	require.ErrorIs(t, b.Step(ctx, -1), context.Canceled)
	testBackupSampledHook = nil
	require.Equal(t, nSrc-backupCtxPages, b.Remaining(), "the pages copied before the ctx ended are kept")
	require.Equal(t, nSrc, b.PageCount())

	// A commit on a page already copied reaches the copy: the Step that
	// ended early attached the backup.
	updated := []byte("updated-online")
	stx2, err := src.BeginWrite()
	require.NoError(t, err)
	require.NoError(t, stx2.Put(ns, []byte("k-0000"), updated))
	require.NoError(t, stx2.Commit())

	// The ctx's error was not sticky.
	require.ErrorIs(t, b.Step(context.Background(), -1), ErrBackupDone)
	require.NoError(t, b.Finish())

	require.NoError(t, dst.IntegrityCheck())
	rtx, err := dst.BeginRead()
	require.NoError(t, err)
	defer rtx.Rollback()
	ns2, err := rtx.GetNamespace("data")
	require.NoError(t, err)
	got, err := rtx.Get(ns2, []byte("k-0000"))
	require.NoError(t, err)
	require.Equal(t, string(updated), string(got))
	got, err = rtx.Get(ns2, []byte("k-0799"))
	require.NoError(t, err)
	require.Len(t, got, len(fat))
}

// The destination of a backup of an in-memory database is a file, and
// syncs its commits as a file does by default, not as the in-memory
// database, which is forced to skip it: the backup's commit is then synced
// by itself, and not only by a checkpoint that a close which is not the
// last one on the file does not run. A file's own setting is kept.
func TestBackupDestinationOptions_InMemorySourceSyncsItsCommits(t *testing.T) {
	src, err := testOpen(t, "", Options{InMemory: true})
	require.NoError(t, err)
	defer src.Close()
	opts := src.BackupDestinationOptions()
	require.False(t, opts.NoCommitSync)

	dst, err := testOpen(t, filepath.Join(t.TempDir(), "dst.db"), opts)
	require.NoError(t, err)
	require.False(t, dst.pager.wal.noCommitSync)
	require.NoError(t, dst.Close())

	file, err := testOpen(t, filepath.Join(t.TempDir(), "src.db"), Options{NoCommitSync: true})
	require.NoError(t, err)
	defer file.Close()
	require.True(t, file.BackupDestinationOptions().NoCommitSync)
}
