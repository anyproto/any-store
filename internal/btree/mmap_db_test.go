//go:build (linux || darwin) && (amd64 || arm64)

package btree

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestDBMmap_DisabledUsesReadAt verifies that with MmapSize=0 the
// reader reports disabled. readDBPage falls through to ReadAt.
func TestDBMmap_DisabledUsesReadAt(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "t.db")
	db, err := Open(dbPath, Options{MmapSize: 0})
	require.NoError(t, err)
	defer db.Close()

	if db.pager.dbMmap.enabled() {
		t.Fatal("MmapSize=0 should leave dbMmap disabled")
	}
}

// TestDBMmap_EnabledSmallDB verifies the mapping is populated on demand
// after a read when MmapSize > DB size.
func TestDBMmap_EnabledSmallDB(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "t.db")
	db, err := Open(dbPath, Options{MmapSize: 16 << 20}) // 16 MiB
	require.NoError(t, err)
	defer db.Close()

	// Drive a write + checkpoint so there's something in the DB file.
	tx, err := db.BeginWrite()
	require.NoError(t, err)
	_, err = tx.CreateNamespace("ns")
	require.NoError(t, err)
	require.NoError(t, tx.Commit())
	require.NoError(t, db.Checkpoint(CheckpointFull))

	// Force a read that exercises readDBPage.
	tx2, err := db.BeginRead()
	require.NoError(t, err)
	require.NoError(t, tx2.Rollback())

	// The mapping should be populated after at least one readDBPage hit.
	db.pager.dbMmap.mu.RLock()
	regionLen := len(db.pager.dbMmap.region)
	db.pager.dbMmap.mu.RUnlock()
	if regionLen == 0 {
		t.Fatal("mapping should be populated after a readDBPage call")
	}
}

// TestDBMmap_GrowRemapsAndReadsCorrect writes enough pages to force a
// remap past the initial small cap, then reads back and verifies no
// error. Coverage: miss-then-remap path in readDBPage.
func TestDBMmap_GrowRemapsAndReadsCorrect(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "t.db")

	// 64 KiB cap — tiny. After a handful of page allocations the DB
	// file will exceed the initial mapping and force remap() calls.
	db, err := Open(dbPath, Options{MmapSize: 64 << 10})
	require.NoError(t, err)
	defer db.Close()

	tx, err := db.BeginWrite()
	require.NoError(t, err)
	// Create many namespaces — each allocates at least one page.
	for i := 0; i < 50; i++ {
		name := []byte{'n', byte('a' + (i % 26)), byte('0' + (i / 26))}
		_, _ = tx.CreateNamespace(string(name))
		// Ignore dup errors from name collisions.
	}
	require.NoError(t, tx.Commit())
	require.NoError(t, db.Checkpoint(CheckpointFull))

	// Read back — readDBPage's miss-then-remap should kick in for
	// pages past the 64 KiB initial cap.
	tx2, err := db.BeginRead()
	require.NoError(t, err)
	require.NoError(t, tx2.Rollback())
}

// TestDBMmap_ConcurrentReadVsRemap runs N readers hitting readAt while
// another goroutine forces miss-then-remap via a tiny-cap mapping that
// must grow on every few accesses. Pre-fix, this raced between fetch's
// slice return and remap's Munmap. Post-fix, readAt copies under the
// RLock so Munmap cannot overlap. Guard against re-introducing the bug.
//
// Run with: go test -race -run TestDBMmap_ConcurrentReadVsRemap
func TestDBMmap_ConcurrentReadVsRemap(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "t.db")
	// Small cap to force remaps as pages are added.
	db, err := Open(dbPath, Options{MmapSize: 32 << 10}) // 32 KiB
	require.NoError(t, err)
	defer db.Close()

	// Seed a few pages.
	tx, err := db.BeginWrite()
	require.NoError(t, err)
	for i := 0; i < 20; i++ {
		name := []byte{'n', byte('a' + (i % 26)), byte('0' + (i / 26))}
		_, _ = tx.CreateNamespace(string(name))
	}
	require.NoError(t, tx.Commit())
	require.NoError(t, db.Checkpoint(CheckpointFull))

	// Hammer readAt from multiple goroutines while another goroutine
	// periodically forces a remap to a larger size. If the fix is in
	// place, `go test -race` reports no hazards. Each goroutine gets
	// its own buf so the race detector catches only mmap-layer races,
	// not shared-buffer test-harness noise.
	var wg sync.WaitGroup
	stopCh := make(chan struct{})
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			buf := make([]byte, db.pager.pageSize)
			for {
				select {
				case <-stopCh:
					return
				default:
					_ = db.pager.dbMmap.readAt(buf, 0)
				}
			}
		}()
	}
	// Remap churn goroutine.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 1; i <= 8; i++ {
			_ = db.pager.dbMmap.remap(int64(i) * (32 << 10))
		}
	}()

	// Let it run briefly, then stop.
	time.Sleep(100 * time.Millisecond)
	close(stopCh)
	wg.Wait()
}

// TestDBMmap_CloseUnmapsCleanly verifies Close tears down the mapping
// without panic / leak.
func TestDBMmap_CloseUnmapsCleanly(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "t.db")
	db, err := Open(dbPath, Options{MmapSize: 1 << 20})
	require.NoError(t, err)

	tx, err := db.BeginRead()
	require.NoError(t, err)
	require.NoError(t, tx.Rollback())

	require.NoError(t, db.Close())
}

// The file is cut under its mapping: reads may use what the file has, and the
// mapping is given back as it was made.
func TestDBMmap_Truncated(t *testing.T) {
	const page = 4096
	path := filepath.Join(t.TempDir(), "f")
	content := make([]byte, 100*page)
	for i := range content {
		content[i] = byte(i/page + 1)
	}
	require.NoError(t, os.WriteFile(path, content, 0o644))
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	require.NoError(t, err)
	defer f.Close()
	m := newDBMmap(f, 1<<20)
	m.truncated(page) // nothing is mapped yet
	require.NoError(t, m.remap(100*page))
	buf := make([]byte, page)
	reads := func(pgno int, ok bool) {
		t.Helper()
		require.Equal(t, ok, m.readAt(buf, int64(pgno-1)*page))
		if ok {
			require.Equal(t, byte(pgno), buf[page-1])
		}
	}
	reads(100, true)
	require.NoError(t, f.Truncate(100*page))
	m.truncated(100 * page)
	reads(100, true)

	require.NoError(t, f.Truncate(10*page))
	m.truncated(10 * page)
	m.truncated(20 * page) // never more than there was
	require.EqualValues(t, 10*page, len(m.region))
	require.EqualValues(t, 100*page, len(m.mapped))
	reads(10, true)
	reads(11, false)
	reads(100, false)
	require.NoError(t, m.remap(10*page), "covered")
	require.EqualValues(t, 100*page, len(m.mapped))

	// the file grows again, with other content
	content[49*page+page-1] = 50
	_, err = f.WriteAt(content[10*page:50*page], 10*page)
	require.NoError(t, err)
	reads(11, false)
	require.NoError(t, m.remap(50*page))
	require.EqualValues(t, 50*page, len(m.region))
	require.EqualValues(t, 50*page, len(m.mapped))
	reads(50, true)

	m.truncated(20 * page)
	require.NoError(t, m.unmap())
	reads(1, false)
	m.truncated(page)
	require.NoError(t, m.unmap())
}

// The mapping is cut and made anew beside the readers of it, whose reads it may
// refuse. The race detector sees a cut, a mapping or a read that does not wait
// for the others: reads fall between any two cuts.
func TestDBMmap_TruncatedBesideReaders(t *testing.T) {
	const page = 4096
	f, err := os.Create(filepath.Join(t.TempDir(), "f"))
	require.NoError(t, err)
	defer f.Close()
	require.NoError(t, f.Truncate(100*page))
	m := newDBMmap(f, 1<<20)
	require.NoError(t, m.remap(100*page))
	var readers sync.WaitGroup
	var stop atomic.Bool
	var reads atomic.Int64
	for _, pgno := range []int64{3, 50, 100} {
		readers.Go(func() {
			buf := make([]byte, page)
			for !stop.Load() {
				reads.Add(1)
				m.readAt(buf, (pgno-1)*page)
				runtime.Gosched()
			}
		})
	}
	for range 200 {
		for n := reads.Load(); reads.Load() < n+3; {
			runtime.Gosched()
		}
		m.truncated(10 * page)
		if err = m.remap(100 * page); err != nil {
			break
		}
	}
	stop.Store(true)
	readers.Wait()
	require.NoError(t, err)
	require.NoError(t, m.unmap())
}

// A backup of a smaller database into one that is mapped in full, and a
// checkpoint: the file is shorter than its mapping, and what is read next is
// read from the file.
func TestDBMmap_BackupShrinks(t *testing.T) {
	dir := t.TempDir()
	opts := Options{InProcess: true, MmapSize: 64 << 20, DisableAutoCheckpoint: true}
	open := func(name string, rows int) *DB {
		db, err := testOpen(t, filepath.Join(dir, name), opts)
		require.NoError(t, err)
		t.Cleanup(func() { _ = db.Close() })
		tx, err := db.BeginWrite()
		require.NoError(t, err)
		ns, err := tx.CreateNamespace("data")
		require.NoError(t, err)
		for i := range rows {
			require.NoError(t, tx.Put(ns, fmt.Appendf(nil, "%05d", i), make([]byte, 1000)))
		}
		require.NoError(t, tx.Commit())
		require.NoError(t, db.Checkpoint(CheckpointTruncate))
		return db
	}
	src, dst := open("src.db", 100), open("dst.db", 1000)
	m, full := dst.pager.dbMmap, fileSize(t, dst.Path())
	require.NoError(t, m.remap(full))
	b, err := dst.BackupInit(src)
	require.NoError(t, err)
	require.ErrorIs(t, b.Step(t.Context(), -1), ErrBackupDone)
	require.NoError(t, b.Finish())
	require.EqualValues(t, full, len(m.region))
	require.NoError(t, dst.Checkpoint(CheckpointTruncate))
	require.Less(t, 5*fileSize(t, dst.Path()), full)
	require.EqualValues(t, fileSize(t, dst.Path()), len(m.region))
	require.NoError(t, dst.IntegrityCheck())
}
