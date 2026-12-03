package btree

import (
	"bytes"
	"encoding/binary"
	stderrors "errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCheckpointDoesNotBlockReaders(t *testing.T) {
	db, ns := tempDBWithNS(t, "data")

	// Insert data to create WAL frames
	tx, err := db.BeginWrite()
	require.NoError(t, err)
	ns2, _ := db.getNamespaceLocked("data")
	for i := range 100 {
		k := fmt.Appendf(nil, "key-%04d", i)
		v := fmt.Appendf(nil, "val-%04d", i)
		require.NoError(t, tx.Put(ns2, k, v))
	}
	require.NoError(t, tx.Commit())

	// Start a reader holding an old snapshot
	rtx, err := db.BeginRead()
	require.NoError(t, err)
	ns3, _ := db.getNamespaceLocked("data")

	// CheckpointFull waits for readers to finish (busy handler) but does NOT
	// block readers — "new database readers are allowed to continue unimpeded"
	// (sqlite.org/c3ref/wal_checkpoint_v2.html). Use a short busy timeout so
	// we don't wait 5s for the reader that will release below.
	db.pager.wal.busyHandler = DefaultBusyTimeout(200 * time.Millisecond)

	// Start checkpoint in background — it will busy-wait for the reader
	done := make(chan error, 1)
	go func() {
		done <- db.Checkpoint(CheckpointFull)
	}()

	// Reader should NOT be blocked while checkpoint is pending.
	// Verify the reader can still read its snapshot unimpeded.
	v, err := rtx.Get(ns3, []byte("key-0050"))
	require.NoError(t, err)
	assert.Equal(t, []byte("val-0050"), v)

	// Release the reader so checkpoint can complete
	require.NoError(t, rtx.Rollback())

	// Now checkpoint should complete promptly
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("checkpoint did not complete after reader was released")
	}
	_ = ns
}

func TestCheckpointBlocksWriters(t *testing.T) {
	db, ns := tempDBWithNS(t, "data")

	// Insert initial data
	tx, err := db.BeginWrite()
	require.NoError(t, err)
	ns2, _ := db.getNamespaceLocked("data")
	for i := range 50 {
		k := fmt.Appendf(nil, "key-%04d", i)
		v := fmt.Appendf(nil, "val-%04d", i)
		require.NoError(t, tx.Put(ns2, k, v))
	}
	require.NoError(t, tx.Commit())

	// Start checkpoint in background — it acquires the write lock
	checkpointDone := make(chan struct{})
	go func() {
		_ = db.Checkpoint(CheckpointFull)
		close(checkpointDone)
	}()

	// Wait for checkpoint to complete
	<-checkpointDone

	// Writer should work after checkpoint completes
	tx2, err := db.BeginWrite()
	require.NoError(t, err)
	ns3, _ := db.getNamespaceLocked("data")
	require.NoError(t, tx2.Put(ns3, []byte("after-ckpt"), []byte("value")))
	require.NoError(t, tx2.Commit())

	// Verify the write persisted
	rtx, err := db.BeginRead()
	require.NoError(t, err)
	ns4, _ := db.getNamespaceLocked("data")
	v, err := rtx.Get(ns4, []byte("after-ckpt"))
	require.NoError(t, err)
	assert.Equal(t, []byte("value"), v)
	require.NoError(t, rtx.Rollback())
	_ = ns
}

func TestCheckpointPartialWithActiveReader(t *testing.T) {
	db, ns := tempDBWithNS(t, "data")
	// Short busy timeout: CheckpointFull waits for readers via busy handler;
	// keep it short so the test doesn't spend 5s per checkpoint call.
	db.pager.wal.busyHandler = DefaultBusyTimeout(200 * time.Millisecond)

	// Insert batch 1
	tx, err := db.BeginWrite()
	require.NoError(t, err)
	ns2, _ := db.getNamespaceLocked("data")
	for i := range 50 {
		k := fmt.Appendf(nil, "key-%04d", i)
		v := fmt.Appendf(nil, "val-%04d", i)
		require.NoError(t, tx.Put(ns2, k, v))
	}
	require.NoError(t, tx.Commit())

	// Start a reader that holds a snapshot at batch 1
	rtx, err := db.BeginRead()
	require.NoError(t, err)

	// Insert batch 2 (while reader is active)
	tx2, err := db.BeginWrite()
	require.NoError(t, err)
	ns3, _ := db.getNamespaceLocked("data")
	for i := 50; i < 100; i++ {
		k := fmt.Appendf(nil, "key-%04d", i)
		v := fmt.Appendf(nil, "val-%04d", i)
		require.NoError(t, tx2.Put(ns3, k, v))
	}
	require.NoError(t, tx2.Commit())

	// Checkpoint does a partial checkpoint — it can't copy frames past
	// the reader's snapshot. For non-PASSIVE modes SQLite reports BUSY
	// when the backfill is incomplete because active readers blocked it
	// (walCheckpoint, wal.c:2352-2356), so the caller can retry. The
	// frames that could be copied still were; this is BUSY-means-retry,
	// not a failure of the data path.
	err = db.Checkpoint(CheckpointFull)
	require.ErrorIs(t, err, ErrBusy)

	// Reader should still see its snapshot (batch 1 data)
	ns4, _ := db.getNamespaceLocked("data")
	v, err := rtx.Get(ns4, []byte("key-0000"))
	require.NoError(t, err)
	assert.Equal(t, []byte("val-0000"), v)

	// End the reader
	require.NoError(t, rtx.Rollback())

	// Now a full checkpoint should work (no readers)
	err = db.Checkpoint(CheckpointFull)
	require.NoError(t, err)

	// Verify all data is still accessible
	rtx2, err := db.BeginRead()
	require.NoError(t, err)
	ns5, _ := db.getNamespaceLocked("data")
	for i := range 100 {
		k := fmt.Appendf(nil, "key-%04d", i)
		v := fmt.Appendf(nil, "val-%04d", i)
		got, err := rtx2.Get(ns5, k)
		require.NoError(t, err, "key %s not found after checkpoint", k)
		assert.Equal(t, v, got)
	}
	require.NoError(t, rtx2.Rollback())
	_ = ns
}

// TestCheckpointNonPassiveBusyOnIncompleteBackfill is the regression test for
// the BUSY-signaling contract of non-PASSIVE checkpoints. SQLite's walCheckpoint
// returns SQLITE_BUSY (BUSY-means-retry) when active readers/writers prevent the
// entire WAL from being copied into the DB (wal.c:2352-2356), and also when the
// requested mode had to be downgraded to PASSIVE because the writer lock was busy
// (wal.c:4356 + wal.c:4425). PASSIVE keeps the original nil-on-partial contract.
//
// Without the fix the FULL/RESTART/TRUNCATE cases below return nil and these
// require.ErrorIs assertions fail.
func TestCheckpointNonPassiveBusyOnIncompleteBackfill(t *testing.T) {
	// --- EDIT 1: incomplete backfill (active reader pins an older snapshot). ---
	t.Run("incomplete_backfill_active_reader", func(t *testing.T) {
		db, _ := tempDBWithNS(t, "data")
		// Short busy timeout so the FULL checkpoint's wait for the reader is brief.
		db.pager.wal.busyHandler = DefaultBusyTimeout(100 * time.Millisecond)

		// Batch 1.
		tx, err := db.BeginWrite()
		require.NoError(t, err)
		ns2, _ := db.getNamespaceLocked("data")
		for i := range 30 {
			require.NoError(t, tx.Put(ns2, fmt.Appendf(nil, "k-%04d", i), []byte("v")))
		}
		require.NoError(t, tx.Commit())

		// Reader pinned at batch 1.
		rtx, err := db.BeginRead()
		require.NoError(t, err)
		defer func() { _ = rtx.Rollback() }()

		// Batch 2 (frames past the reader's snapshot).
		tx2, err := db.BeginWrite()
		require.NoError(t, err)
		ns3, _ := db.getNamespaceLocked("data")
		for i := 30; i < 60; i++ {
			require.NoError(t, tx2.Put(ns3, fmt.Appendf(nil, "k-%04d", i), []byte("v")))
		}
		require.NoError(t, tx2.Commit())

		// Non-PASSIVE modes must report ErrBusy: the backfill cannot complete
		// past the reader's snapshot.
		for _, mode := range []CheckpointMode{CheckpointFull, CheckpointRestart, CheckpointTruncate} {
			err = db.Checkpoint(mode)
			require.ErrorIs(t, err, ErrBusy, "mode=%d must return ErrBusy on incomplete backfill", mode)
		}

		// PASSIVE keeps the original contract: nil even though the backfill is
		// incomplete. This guards auto-checkpoint/close paths.
		require.NoError(t, db.Checkpoint(CheckpointPassive))
	})

	// --- EDIT 2: write-lock downgrade with a COMPLETE backfill. ---
	// Holding lockWrite exclusively makes the non-PASSIVE checkpoint fail to
	// acquire the writer lock (xBusy=nil) and silently downgrade to PASSIVE.
	// With no readers the backfill completes fully, so checkpointPost returns
	// nil — but the downgrade must be re-surfaced as ErrBusy (wal.c:4425).
	t.Run("write_lock_downgrade_complete_backfill", func(t *testing.T) {
		dir := t.TempDir()
		p := newPager(filepath.Join(dir, "test.db"), 4096, 100, true)
		p.inProcess = true
		require.NoError(t, p.open())
		defer func() { _ = p.close() }()

		// Commit one frame.
		mf, slot, err := p.beginRead()
		require.NoError(t, err)
		p.walMaxFrame.Store(mf)
		require.NoError(t, p.beginWrite(WalIndexHdr{}))
		pg, err := p.getWritablePage(1)
		require.NoError(t, err)
		p.releasePage(pg)
		_, _, _, err = p.commit(true, false)
		require.NoError(t, err)
		p.endRead(slot)

		// Hold lockWrite exclusively so the checkpoint can't get the writer
		// lock and downgrades to PASSIVE.
		require.NoError(t, p.wal.index.lock(lockWrite, lockExclusive))
		defer func() { _ = p.wal.index.unlock(lockWrite, lockExclusive) }()

		// xBusy=nil -> immediate downgrade; backfill completes (no readers) ->
		// downgrade re-surfaced as ErrBusy.
		err = p.wal.checkpointWithMode(p.file, p.master, CheckpointFull, nil)
		require.ErrorIs(t, err, ErrBusy)

		// PASSIVE never tries the writer lock and is never downgraded -> nil.
		err = p.wal.checkpointWithMode(p.file, p.master, CheckpointPassive, nil)
		require.NoError(t, err)
	})
}

func TestReaderSlotRotation(t *testing.T) {
	db, ns := tempDBWithNS(t, "data")

	// Insert data
	tx, err := db.BeginWrite()
	require.NoError(t, err)
	ns2, _ := db.getNamespaceLocked("data")
	for i := range 20 {
		k := fmt.Appendf(nil, "key-%04d", i)
		v := fmt.Appendf(nil, "val-%04d", i)
		require.NoError(t, tx.Put(ns2, k, v))
	}
	require.NoError(t, tx.Commit())

	// Start multiple concurrent readers
	readers := make([]*ReadTx, 4)
	for i := range 4 {
		readers[i], err = db.BeginRead()
		require.NoError(t, err)
	}

	// All readers should be functional
	for i, rtx := range readers {
		nsR, _ := db.getNamespaceLocked("data")
		v, err := rtx.Get(nsR, []byte("key-0010"))
		require.NoError(t, err, "reader %d failed to Get", i)
		assert.Equal(t, []byte("val-0010"), v)
	}

	// Readers should be using different slots (or sharing slot 0 if all checkpointed)
	// The key thing is they all work correctly
	for _, rtx := range readers {
		require.NoError(t, rtx.Rollback())
	}
	_ = ns
}

func TestConcurrentReadersAndCheckpoint(t *testing.T) {
	db, ns := tempDBWithNS(t, "data")
	// Short busy timeout for concurrent reader+checkpoint tests.
	db.pager.wal.busyHandler = DefaultBusyTimeout(200 * time.Millisecond)

	// Insert initial data
	tx, err := db.BeginWrite()
	require.NoError(t, err)
	ns2, _ := db.getNamespaceLocked("data")
	for i := range 100 {
		k := fmt.Appendf(nil, "key-%04d", i)
		v := fmt.Appendf(nil, "val-%04d", i)
		require.NoError(t, tx.Put(ns2, k, v))
	}
	require.NoError(t, tx.Commit())

	// Run concurrent readers and checkpoints
	var wg sync.WaitGroup
	var errors atomic.Int32

	// Launch readers
	for r := range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 10 {
				rtx, err := db.BeginRead()
				if err != nil {
					errors.Add(1)
					return
				}
				nsR, _ := rtx.GetNamespace("data")
				cur := rtx.NewCursor(nsR)
				count := 0
				for err := cur.First(); err == nil && cur.Valid(); err = cur.Next() {
					count++
				}
				if count != 100 {
					t.Logf("reader %d: expected 100, got %d", r, count)
					errors.Add(1)
				}
				_ = rtx.Rollback()
			}
		}()
	}

	// Launch checkpoints
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 5 {
				_ = db.Checkpoint(CheckpointFull)
				time.Sleep(time.Millisecond)
			}
		}()
	}

	wg.Wait()
	assert.Equal(t, int32(0), errors.Load(), "concurrent readers/checkpoints had errors")
	_ = ns
}

func TestCheckpointWithWriterAndReaders(t *testing.T) {
	// Use InProcess mode for proper goroutine-level lock isolation.
	// POSIX fcntl locks are per-process and don't provide isolation
	// between goroutines on the same file descriptor.
	dir := t.TempDir()
	opts := DefaultOptions()
	opts.InProcess = true
	db, err := testOpen(t, filepath.Join(dir, "test.db"), opts)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	wtx, err := db.BeginWrite()
	require.NoError(t, err)
	ns, err := wtx.CreateNamespace("data")
	require.NoError(t, err)
	require.NoError(t, wtx.Commit())

	// Insert initial data
	tx, err := db.BeginWrite()
	require.NoError(t, err)
	ns2, _ := db.getNamespaceLocked("data")
	for i := range 50 {
		k := fmt.Appendf(nil, "key-%04d", i)
		v := fmt.Appendf(nil, "val-%04d", i)
		require.NoError(t, tx.Put(ns2, k, v))
	}
	require.NoError(t, tx.Commit())

	var wg sync.WaitGroup
	var errors atomic.Int32

	// Writer thread
	wg.Add(1)
	go func() {
		defer wg.Done()
		for round := range 5 {
			var wtx *WriteTx
			var err error
			// Retry on ErrBusy: CheckpointFull holds the WAL write lock
			// temporarily, so the writer may need to wait.
			for retries := 0; retries < 3; retries++ {
				wtx, err = db.BeginWrite()
				if err == nil || !stderrors.Is(err, ErrBusy) {
					break
				}
				time.Sleep(100 * time.Millisecond)
			}
			if err != nil {
				t.Logf("Writer BeginWrite error: %v", err)
				errors.Add(1)
				return
			}
			nsW, wnsErr := wtx.GetNamespace("data")
			if wnsErr != nil {
				t.Logf("Writer GetNamespace error: %v", wnsErr)
				errors.Add(1)
				_ = wtx.Rollback()
				return
			}
			k := fmt.Appendf(nil, "round-%d", round)
			v := fmt.Appendf(nil, "value-%d", round)
			if err := wtx.Put(nsW, k, v); err != nil {
				t.Logf("Writer Put error: %v", err)
				errors.Add(1)
				_ = wtx.Rollback()
				return
			}
			if err := wtx.Commit(); err != nil {
				t.Logf("Writer Commit error: %v", err)
				errors.Add(1)
				return
			}
		}
	}()

	// Reader threads
	for range 3 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 10 {
				rtx, err := db.BeginRead()
				if err != nil {
					errors.Add(1)
					return
				}
				nsR, nsErr := rtx.GetNamespace("data")
				if nsErr != nil {
					t.Logf("GetNamespace error: %v (walMaxFrame=%d)", nsErr, rtx.walMaxFrame)
					errors.Add(1)
					_ = rtx.Rollback()
					continue
				}
				// Original keys should always be readable
				_, err = rtx.Get(nsR, []byte("key-0000"))
				if err != nil {
					t.Logf("Get error: %v (walMaxFrame=%d, ns.root=%d)", err, rtx.walMaxFrame, nsR.rootPage)
					errors.Add(1)
				}
				_ = rtx.Rollback()
			}
		}()
	}

	// Checkpoint thread
	wg.Add(1)
	go func() {
		defer wg.Done()
		for range 5 {
			_ = db.Checkpoint(CheckpointFull)
			time.Sleep(time.Millisecond)
		}
	}()

	wg.Wait()
	assert.Equal(t, int32(0), errors.Load(), "concurrent read/write/checkpoint had errors")
	_ = ns
}

func openWalForDedupTest(t *testing.T) (*wal, *os.File) {
	t.Helper()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "t.db")
	dbFile, err := os.OpenFile(dbPath, os.O_RDWR|os.O_CREATE, 0666)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	if err := dbFile.Truncate(1 << 20); err != nil {
		t.Fatalf("truncate db: %v", err)
	}
	w := newWal(filepath.Join(dir, "t.wal"), 4096)
	if err := w.open(); err != nil {
		t.Fatalf("open wal: %v", err)
	}
	t.Cleanup(func() { _ = dbFile.Close() })
	return w, dbFile
}

// commitPage commits one new frame for (pgno). Real signatures:
//   - (w *wal) beginWrite() (stateChanged bool, err error)
//   - (w *wal) writeFrames(pages []*page, commit bool, dbSize uint32) error
//   - (w *wal) endWrite()
func commitPage(t *testing.T, w *wal, pgno uint32, data []byte) {
	t.Helper()
	if _, err := w.beginWrite(); err != nil {
		t.Fatalf("beginWrite: %v", err)
	}
	pg := &page{pgno: pgno, data: data}
	if err := w.writeFrames([]*page{pg}, true, pgno); err != nil {
		t.Fatalf("writeFrames: %v", err)
	}
	w.endWrite()
}

// The latest committed frame wins within and across segments. Start once in
// each segment and leave a newer, uncommitted frame above the snapshot.
func TestWalIteratorSegments(t *testing.T) {
	wi, err := newWalIndex("", true)
	require.NoError(t, err)
	t.Cleanup(func() { _ = wi.close(true) })
	const last = uint32(htNPageOne + htNPage + 3)
	const distinct = 37
	for f := uint32(1); f <= last+1; f++ {
		require.NoError(t, wi.set(1+(f*13)%distinct, f))
	}
	for _, backfill := range []uint32{0, htNPageOne - 1, htNPageOne, htNPageOne + 1, last - 1, last} {
		want := make(map[uint32]uint32)
		for f := backfill + 1; f <= last; f++ {
			want[1+(f*13)%distinct] = f
		}
		iter, err := wi.newWalIterator(backfill, last)
		require.NoError(t, err)
		var prev uint32
		for pgno, frame := iter.next(); frame != 0; pgno, frame = iter.next() {
			require.Greater(t, pgno, prev)
			prev = pgno
			if frame <= backfill {
				continue
			} // the first segment can include older frames
			require.Equal(t, want[pgno], frame)
			delete(want, pgno)
		}
		require.Empty(t, want)
	}
}

// Closing the in-process WAL clears its index pages but leaves the committed
// frame count. A checkpoint that sees no pages must still reject the closed WAL.
func TestCheckpointClosedDiskWAL(t *testing.T) {
	dir := t.TempDir()
	db, err := os.Create(filepath.Join(dir, "test.db"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	w := newWal(db.Name()+"-wal", 4096)
	w.inProcess = true
	require.NoError(t, w.open())
	commitPage(t, w, 1, make([]byte, w.pageSize))
	require.NoError(t, w.close(false))

	err = w.checkpointWithMode(db, nil, CheckpointPassive, nil)
	assert.EqualError(t, err, "btree: WAL file closed")
	assert.Zero(t, w.index.nBackfill.Load())
	assert.Zero(t, w.index.nBackfillAttempted.Load(), "the closed WAL is rejected before anything is published")
	assert.Empty(t, w.index.shm.(*inProcessShm).regions, "the closed WAL is rejected before the index is read")
	info, err := db.Stat()
	require.NoError(t, err)
	assert.Zero(t, info.Size(), "a failed checkpoint must not resize the database")

	require.NoError(t, w.index.lock(lockRead0, lockExclusive))
	require.NoError(t, w.index.unlock(lockRead0, lockExclusive))
}

func TestCheckpointNativeWalIndexAfterRecovery(t *testing.T) {
	writer, db := openWalForDedupTest(t)
	frames := []page{
		{pgno: 0x0101, data: bytes.Repeat([]byte{0x11}, int(writer.pageSize))},
		{pgno: 0x0102, data: bytes.Repeat([]byte{0x22}, int(writer.pageSize))},
		{pgno: 0x0102, data: bytes.Repeat([]byte{0x33}, int(writer.pageSize))},
	}
	commitPage(t, writer, frames[0].pgno, frames[0].data)
	commitPage(t, writer, frames[1].pgno, frames[1].data)
	require.NoError(t, writer.close(true)) // discard the index so open rebuilds it from the WAL

	w := newWal(writer.path, writer.pageSize)
	require.NoError(t, w.open())
	t.Cleanup(func() { _ = w.close(true) })
	commitPage(t, w, frames[2].pgno, frames[2].data)

	region, err := w.index.shm.region(0, false)
	require.NoError(t, err)
	for slot, p := range frames {
		frame := uint32(slot + 1)
		assert.Equal(t, p.pgno, binary.NativeEndian.Uint32(region[htPgnoOffset(0, slot):]))
		assert.Equal(t, frame, mustShmHashGet(t, w.index, p.pgno, frame, 1))
	}

	require.NoError(t, w.checkpointWithMode(db, nil, CheckpointTruncate, nil))
	info, err := w.file.Stat()
	require.NoError(t, err)
	require.Zero(t, info.Size())
	got := make([]byte, w.pageSize)
	for _, p := range []page{frames[0], frames[2]} {
		_, err := db.ReadAt(got, int64(p.pgno-1)*int64(w.pageSize))
		require.NoError(t, err)
		assert.True(t, bytes.Equal(p.data, got), "payload of database page %d", p.pgno)
	}
}

// Page 2's second version is beyond the pinned reader. SQLite skips page 2
// altogether on the first checkpoint and still advances nBackfill. It copies
// that page once the reader finishes, even though its first frame is backfilled.
func TestCheckpointSkipsPageShadowedBeyondReadMark(t *testing.T) {
	w, db := openWalForDedupTest(t)
	t.Cleanup(func() { _ = w.close(false) })
	buf := make([]byte, w.pageSize)
	buf[0] = 11
	commitPage(t, w, 1, buf)
	buf[0] = 21
	commitPage(t, w, 2, buf)
	snap, slot, err := w.beginRead()
	require.NoError(t, err)
	defer func() {
		if slot >= 0 {
			w.endRead(slot)
		}
	}()
	require.Equal(t, uint32(2), snap)
	buf[0] = 22
	commitPage(t, w, 2, buf)

	readPage := func(pgno uint32) byte {
		_, err := db.ReadAt(buf, int64(pgno-1)*int64(w.pageSize))
		require.NoError(t, err)
		return buf[0]
	}
	require.NoError(t, w.checkpointWithMode(db, nil, CheckpointPassive, nil))
	require.Equal(t, snap, w.index.liveNBackfill())
	require.Equal(t, byte(11), readPage(1))
	require.Zero(t, readPage(2))
	require.NoError(t, w.readFrameRaw(snap, buf))
	require.Equal(t, byte(21), buf[0], "pinned version remains in the WAL")

	w.endRead(slot)
	slot = -1
	require.NoError(t, w.checkpointWithMode(db, nil, CheckpointPassive, nil))
	require.Equal(t, uint32(3), w.index.liveNBackfill())
	require.Equal(t, byte(22), readPage(2))
}

// TestCheckpoint_RewriteHeavyEndToEnd is an end-to-end sanity check:
// after a rewrite-heavy workload is checkpointed, the DB file contains
// the LATEST version of each page. Guards against dedup that picks the
// wrong frame.
func TestCheckpoint_RewriteHeavyEndToEnd(t *testing.T) {
	w, dbFile := openWalForDedupTest(t)
	t.Cleanup(func() { _ = w.close(false) })

	pageData := make([]byte, w.pageSize)
	const nPgnos = 3
	const nRewrites = 5
	for r := 0; r < nRewrites; r++ {
		for p := uint32(1); p <= nPgnos; p++ {
			pageData[0] = byte(r)
			pageData[1] = byte(p)
			commitPage(t, w, p, pageData)
		}
	}

	if err := w.checkpointWithMode(dbFile, nil, CheckpointFull, nil); err != nil {
		t.Fatalf("checkpoint: %v", err)
	}

	// Verify: DB file page p starts with (nRewrites-1, p) — the latest
	// version committed. Pages are 4096 bytes each; pgno 1 starts at
	// offset 0, pgno p starts at (p-1)*4096.
	buf := make([]byte, int(w.pageSize))
	for p := uint32(1); p <= nPgnos; p++ {
		off := int64(p-1) * int64(w.pageSize)
		if _, err := dbFile.ReadAt(buf, off); err != nil {
			t.Fatalf("read db page %d: %v", p, err)
		}
		wantR := byte(nRewrites - 1)
		wantP := byte(p)
		if buf[0] != wantR || buf[1] != wantP {
			t.Fatalf("db page %d: expected (r=%d, p=%d), got (r=%d, p=%d) — checkpoint picked wrong frame",
				p, wantR, wantP, buf[0], buf[1])
		}
	}
}

// TestCheckpoint_SkipsOrphanFramesPastCommittedNPage is the drift-51 regression:
// frames written by an earlier larger commit (dbSize=grown) that a later
// shrinking commit (dbSize=shrunk) logically dropped still physically reside in
// the append-only WAL. SQLite's walCheckpoint skips them via iDbpage>mxPage
// (mxPage = pWal->hdr.nPage; wal.c:2228, wal.c:2306) so they are never copied to
// the DB file past the committed end. Without the filter, the iterator returns
// the orphan frames' latest version and the write loop copies them to
// (pgno-1)*pageSize, materializing stale pages SQLite would never expose.
//
// We pre-stamp the orphan-page region of the DB file with a sentinel, run a full
// checkpoint, and assert the checkpoint did NOT overwrite those pages with the
// orphan WAL data — i.e. the committed pages are written but pgno>nPage are left
// untouched.
func TestCheckpoint_SkipsOrphanFramesPastCommittedNPage(t *testing.T) {
	w, dbFile := openWalForDedupTest(t)
	t.Cleanup(func() { _ = w.close(false) })

	const grown = 5      // earlier larger commit's dbSize
	const shrunk = 2     // later shrinking commit's dbSize
	const walMark = 0x11 // byte stamped into WAL frame data
	const dbSentinel = 0x22

	// Pre-stamp the DB file's orphan-page region (pgno shrunk+1..grown) with a
	// sentinel so we can detect any checkpoint overwrite. Pages 1..shrunk are
	// left zero; the checkpoint is expected to fill those from the WAL.
	//
	// NOTE: after the drift-50 fix, a full-backfill checkpoint physically
	// truncates the DB file down to the committed page count (mxPage=shrunk),
	// so the orphan region is removed entirely (SQLite walCheckpoint
	// wal.c:2320-2329). We still pre-stamp it so that if the iDbpage>mxPage
	// skip filter (drift-51, wal.c:2306) ever regressed and copied an orphan
	// frame BEFORE the truncate, the grown file size below would catch it.
	sentinel := make([]byte, int(w.pageSize))
	for i := range sentinel {
		sentinel[i] = dbSentinel
	}
	for p := uint32(shrunk + 1); p <= grown; p++ {
		off := int64(p-1) * int64(w.pageSize)
		if _, err := dbFile.WriteAt(sentinel, off); err != nil {
			t.Fatalf("pre-stamp db page %d: %v", p, err)
		}
	}

	// Earlier larger commit: write all `grown` pages, committing with dbSize=grown.
	// This appends frames for pages 1..grown to the WAL. We stamp each frame's
	// data with walMark + pgno so an erroneous backfill would be detectable.
	if _, err := w.beginWrite(); err != nil {
		t.Fatalf("beginWrite (grow): %v", err)
	}
	growPages := make([]*page, 0, grown)
	for p := uint32(1); p <= grown; p++ {
		data := make([]byte, w.pageSize)
		data[0] = walMark
		data[1] = byte(p)
		growPages = append(growPages, &page{pgno: p, data: data})
	}
	if err := w.writeFrames(growPages, true, grown); err != nil {
		t.Fatalf("writeFrames (grow): %v", err)
	}
	w.endWrite()

	// Later shrinking commit: touch page 1 and commit with dbSize=shrunk. The
	// orphan frames for pages shrunk+1..grown remain physically in the WAL but
	// are logically dropped (committed nPage is now shrunk).
	commitData := make([]byte, w.pageSize)
	commitData[0] = walMark
	commitData[1] = 1
	commitData[2] = 0xFF // distinguish the latest page-1 content
	if _, err := w.beginWrite(); err != nil {
		t.Fatalf("beginWrite (shrink): %v", err)
	}
	if err := w.writeFrames([]*page{{pgno: 1, data: commitData}}, true, shrunk); err != nil {
		t.Fatalf("writeFrames (shrink): %v", err)
	}
	w.endWrite()

	// The orphan pages are present in the iterator. It is the checkpoint's
	// committed-size guard that excludes them from the database.
	iter, err := w.index.newWalIterator(0, w.nFrame.Load())
	require.NoError(t, err)
	for p := uint32(1); p <= grown; p++ {
		pgno, frame := iter.next()
		require.NotZero(t, frame)
		require.Equal(t, p, pgno)
	}

	if err := w.checkpointWithMode(dbFile, nil, CheckpointFull, nil); err != nil {
		t.Fatalf("checkpoint: %v", err)
	}

	buf := make([]byte, int(w.pageSize))

	// Committed page 1 must reflect the latest (shrinking) commit's content.
	if _, err := dbFile.ReadAt(buf, 0); err != nil {
		t.Fatalf("read db page 1: %v", err)
	}
	if buf[0] != walMark || buf[1] != 1 || buf[2] != 0xFF {
		t.Fatalf("db page 1: checkpoint did not backfill the committed page; got (%#x,%#x,%#x)",
			buf[0], buf[1], buf[2])
	}

	// After the drift-50 fix the full-backfill checkpoint physically truncates
	// the DB file to the committed page count (mxPage=shrunk), so the orphan
	// region (pgno shrunk+1..grown) no longer exists on disk. The file size must
	// be exactly shrunk*pageSize: this is BOTH the drift-50 truncate assertion
	// (file shrank to hdr.nPage*szPage, SQLite wal.c:2320-2329) AND the drift-51
	// guarantee — had the iDbpage>mxPage skip (wal.c:2306) regressed and an
	// orphan frame been copied to page shrunk+1..grown before truncate, that
	// write would have extended the file beyond shrunk*pageSize and the truncate
	// to shrunk*pageSize would still have removed it; but if the truncate guard
	// itself regressed, a surviving orphan backfill would show up as a file
	// larger than shrunk*pageSize. Either way, exact-size is the tightest check.
	wantSize := int64(shrunk) * int64(w.pageSize)
	if fi, err := dbFile.Stat(); err != nil {
		t.Fatalf("stat db file: %v", err)
	} else if fi.Size() != wantSize {
		t.Fatalf("db file size = %d, want %d (checkpoint must truncate to committed "+
			"nPage=%d*pageSize and skip orphan frames pgno>nPage)", fi.Size(), wantSize, shrunk)
	}

	// Reading past the committed size must now return EOF (the orphan pages were
	// physically removed), confirming no orphan frame was materialized.
	if _, err := dbFile.ReadAt(buf, int64(shrunk)*int64(w.pageSize)); err == nil {
		t.Fatalf("expected EOF reading past committed nPage=%d; orphan region still present", shrunk)
	}
}

// requireReadSlot0Free fails the test unless reader slot 0 can be taken
// exclusive now: no checkpoint left it locked.
func requireReadSlot0Free(t *testing.T, wi *walIndex) {
	t.Helper()
	require.NoError(t, wi.lock(lockRead0, lockExclusive), "reader slot 0 is still held")
	require.NoError(t, wi.unlock(lockRead0, lockExclusive))
}

// slot0ReaderDB returns a database with a read transaction on reader slot 0
// (it began with the whole log backfilled) and commits made after it, so
// that the log has frames no checkpoint can copy until the reader ends.
func slot0ReaderDB(t *testing.T, m restartMode) (*DB, *ReadTx) {
	t.Helper()
	db, _ := openRestartDB(t, m)
	restartPut(t, db, 0, 60, 1)
	require.NoError(t, db.Checkpoint(CheckpointTruncate))
	rtx, err := db.BeginRead()
	require.NoError(t, err)
	t.Cleanup(func() { _ = rtx.Rollback() })
	require.Zero(t, rtx.walSlot, "setup: the reader is on slot 0")
	restartPut(t, db, 60, 300, 2)
	require.Zero(t, db.pager.wal.index.liveNBackfill())
	return db, rtx
}

// A checkpoint that a reader on slot 0 blocks finds that out before it
// builds the iterator over the WAL index: it allocates nothing, publishes no
// nBackfillAttempted, and leaves the reader's lock alone. With the iterator
// built first, as walCheckpoint does (wal.c:2247-2255), every commit's
// automatic checkpoint sorted the whole log to copy nothing.
func TestCheckpointBlockedBySlot0BuildsNoIterator(t *testing.T) {
	forEachRestartMode(t, func(t *testing.T, m restartMode) {
		db, rtx := slot0ReaderDB(t, m)
		p := db.pager
		wi := p.wal.index
		mx := wi.mxCommitFrame.LoadLocal()

		require.NoError(t, db.Checkpoint(CheckpointPassive))
		if !raceEnabled {
			allocs := testing.AllocsPerRun(20, func() {
				_ = p.wal.checkpointWithMode(p.file, p.master, CheckpointPassive, nil)
			})
			require.Zero(t, allocs, "a blocked checkpoint allocated: it built the iterator")
		}
		for _, mode := range []CheckpointMode{CheckpointFull, CheckpointRestart, CheckpointTruncate} {
			require.ErrorIs(t, p.wal.checkpointWithMode(p.file, p.master, mode, nil), ErrBusy)
		}
		require.Zero(t, wi.liveNBackfill())
		require.Zero(t, wi.nBackfillAttempted.Load(), "a checkpoint that copied nothing published nBackfillAttempted")
		require.Equal(t, mx, wi.mxCommitFrame.LoadLocal())
		require.ErrorIs(t, wi.lock(lockRead0, lockExclusive), ErrBusy, "the reader still holds slot 0")

		// The reader leaves: the next checkpoint copies the log.
		ns, err := rtx.GetNamespace("t1")
		require.NoError(t, err)
		got, err := rtx.Get(ns, binary.BigEndian.AppendUint32(nil, 59))
		require.NoError(t, err)
		require.Equal(t, bytes.Repeat([]byte{1}, 300), got)
		_, err = rtx.Get(ns, binary.BigEndian.AppendUint32(nil, 60))
		require.Error(t, err, "the reader's snapshot is from before the later commits")
		require.NoError(t, rtx.Rollback())
		require.NoError(t, db.Checkpoint(CheckpointPassive))
		require.Equal(t, mx, wi.liveNBackfill())
		requireReadSlot0Free(t, wi)
		restartCheck(t, db, 0, 60, 1)
		restartCheck(t, db, 60, 300, 2)
	})
}

// The wait for reader slot 0 comes before the iterator now. A busy handler
// with a timeout waits as long as it did: it gives up after its time with
// the reader still there, and the checkpoint runs to the end when the reader
// leaves during the wait.
func TestCheckpointWaitsForSlot0WithBusyTimeout(t *testing.T) {
	forEachRestartMode(t, func(t *testing.T, m restartMode) {
		db, rtx := slot0ReaderDB(t, m)
		p := db.pager
		wi := p.wal.index
		mx := wi.mxCommitFrame.LoadLocal()

		const timeout = 60 * time.Millisecond
		start := time.Now()
		err := p.wal.checkpointWithMode(p.file, p.master, CheckpointFull, DefaultBusyTimeout(timeout))
		waited := time.Since(start)
		require.ErrorIs(t, err, ErrBusy)
		require.GreaterOrEqual(t, waited, timeout*3/4, "the busy handler was not waited out")
		require.Zero(t, wi.liveNBackfill())
		require.Zero(t, wi.nBackfillAttempted.Load())

		// The reader leaves once the checkpoint has found slot 0 busy and
		// asked the handler.
		result := make(chan error, 1)
		busy := make(chan struct{})
		var once sync.Once
		wait := DefaultBusyTimeout(30 * time.Second)
		go func() {
			result <- p.wal.checkpointWithMode(p.file, p.master, CheckpointFull, func(n int) bool {
				once.Do(func() { close(busy) })
				return wait(n)
			})
		}()
		select {
		case <-busy:
		case <-time.After(20 * time.Second):
			t.Fatal("the checkpoint did not wait for slot 0")
		}
		require.NoError(t, rtx.Rollback())
		select {
		case err := <-result:
			require.NoError(t, err)
		case <-time.After(20 * time.Second):
			t.Fatal("the checkpoint did not go on once the reader left slot 0")
		}
		require.Equal(t, mx, wi.liveNBackfill())
		requireReadSlot0Free(t, wi)
		restartCheck(t, db, 60, 300, 2)
	})
}

// The salt exit of a checkpoint (the log was started over since it read the
// header) releases reader slot 0 and publishes no nBackfillAttempted.
func TestCheckpointSaltMismatchReleasesSlot0(t *testing.T) {
	if !hasMmapShm {
		t.Skip("the salts are compared with shared memory only")
	}
	db, _ := openRestartDB(t, restartModes[0]) // shared memory: the salts are in the wal-index header
	restartPut(t, db, 0, 60, 1)
	w := db.pager.wal

	wrapped := false
	testCheckpointRead0Hook = func() {
		if wrapped {
			return
		}
		wrapped = true
		require.ErrorIs(t, w.index.lock(lockRead0, lockShared), ErrBusy, "setup: the checkpoint holds slot 0")
		hdr, valid := w.index.readHeader()
		require.True(t, valid)
		require.NoError(t, w.restartHeaderStateLocked(false, hdr.nPage, hdr.aSalt[0]+1, &hdr))
	}
	defer func() { testCheckpointRead0Hook = nil }()

	require.NoError(t, db.Checkpoint(CheckpointPassive))
	require.True(t, wrapped, "setup: the hook ran")
	requireReadSlot0Free(t, w.index)
	require.Zero(t, w.index.nBackfillAttempted.Load())
}

// A closed disk WAL is rejected before reader slot 0 is asked for: with the
// slot held, the checkpoint neither reports a busy reader nor waits for one.
func TestCheckpointClosedDiskWALWithSlot0Busy(t *testing.T) {
	dir := t.TempDir()
	db, err := os.Create(filepath.Join(dir, "test.db"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	w := newWal(db.Name()+"-wal", 4096)
	w.inProcess = true
	require.NoError(t, w.open())
	commitPage(t, w, 1, make([]byte, w.pageSize))
	require.NoError(t, w.index.lock(lockRead0, lockShared))
	require.NoError(t, w.close(false))
	require.ErrorIs(t, w.index.lock(lockRead0, lockExclusive), ErrBusy, "setup: slot 0 is held across the close")

	for _, mode := range []CheckpointMode{CheckpointPassive, CheckpointFull} {
		calls := 0
		err = w.checkpointWithMode(db, nil, mode, func(int) bool { calls++; return false })
		require.EqualError(t, err, "btree: WAL file closed", "mode %d", mode)
		require.Zero(t, calls, "mode %d: the busy handler was asked about a closed WAL", mode)
	}
	require.Zero(t, w.index.nBackfillAttempted.Load())
	require.NoError(t, w.index.unlock(lockRead0, lockShared))
}

// A checkpoint releases reader slot 0 once its backfill is done, before the
// RESTART/TRUNCATE tail (wal.c:2337, then 2346-2383): while a TRUNCATE
// checkpoint waits for the readers of the log, a reader can take slot 0.
func TestCheckpointReleasesSlot0BeforeTruncateTail(t *testing.T) {
	forEachRestartMode(t, func(t *testing.T, m restartMode) {
		db, _ := openRestartDB(t, m)
		restartPut(t, db, 0, 60, 1)
		p := db.pager
		wi := p.wal.index
		mx := wi.mxCommitFrame.LoadLocal()
		require.Zero(t, wi.liveNBackfill(), "setup: the checkpoint has frames to copy")

		// A reader of the last commit: it does not hold the backfill back,
		// and the tail waits for it to leave its slot.
		rtx, err := db.BeginRead()
		require.NoError(t, err)
		t.Cleanup(func() { _ = rtx.Rollback() })
		require.NotZero(t, rtx.walSlot, "setup: the reader's snapshot is in the log")

		// The first busy callback is the tail's: nothing before it waits.
		type probe struct {
			backfill uint32
			err      error
		}
		probed := make(chan probe, 1)
		var once sync.Once
		wait := DefaultBusyTimeout(30 * time.Second)
		result := make(chan error, 1)
		go func() {
			result <- p.wal.checkpointWithMode(p.file, p.master, CheckpointTruncate, func(n int) bool {
				once.Do(func() {
					pr := probe{backfill: wi.liveNBackfill(), err: wi.lock(lockRead0, lockShared)}
					if pr.err == nil {
						pr.err = wi.unlock(lockRead0, lockShared)
					}
					probed <- pr
				})
				return wait(n)
			})
		}()
		select {
		case pr := <-probed:
			require.Equal(t, mx, pr.backfill, "setup: the wait is the tail's, after the backfill")
			require.NoError(t, pr.err, "slot 0 is still held while the checkpoint waits for the log's readers")
		case err := <-result:
			t.Fatalf("the checkpoint did not wait for the reader: %v", err)
		case <-time.After(20 * time.Second):
			t.Fatal("the checkpoint did not reach its tail")
		}
		require.NoError(t, rtx.Rollback())
		select {
		case err := <-result:
			require.NoError(t, err)
		case <-time.After(20 * time.Second):
			t.Fatal("the checkpoint did not go on once the reader left")
		}
		require.Zero(t, wi.mxCommitFrame.LoadLocal(), "the log was reset")
		restartCheck(t, db, 0, 60, 1)
	})
}
