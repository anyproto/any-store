//go:build (linux || darwin) && (amd64 || arm64)

package btree

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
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

	require.False(t, db.pager.dbMmap.mayHold(1), "MmapSize=0 should leave dbMmap disabled")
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
	require.NotZero(t, regionLen, "mapping should be populated after a readDBPage call")
}

// TestDBMmap_GrowRemapsAndReadsCorrect writes more pages than MmapSize has
// room for, then reads them all back: those past it with ReadAt.
func TestDBMmap_GrowRemapsAndReadsCorrect(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "t.db")

	// 64 KiB cap — tiny. The DB file becomes longer.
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

	require.NoError(t, db.IntegrityCheck())
	require.Len(t, db.pager.dbMmap.region, 64<<10)
}

// TestDBMmap_ConcurrentReadVsRemap runs N readers hitting readAt while
// another goroutine maps the file anew. readAt copies under the RLock, so
// Munmap cannot overlap.
//
// Run with: go test -race -run TestDBMmap_ConcurrentReadVsRemap
func TestDBMmap_ConcurrentReadVsRemap(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "t.db")
	db, err := Open(dbPath, Options{MmapSize: 1 << 20})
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
	// maps the file anew: its window is lowered to one page, so that a
	// read of the next one asks for more. Each goroutine gets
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
		for range 8 {
			db.pager.dbMmap.truncated(DefaultPageSize)
			_ = db.pager.dbMmap.remap(2 * DefaultPageSize)
			time.Sleep(time.Millisecond)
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

// faultErr runs f. A read of a mapping past the end of its file, which ends the
// process, is an error of f instead.
func faultErr(f func() error) (err error) {
	defer debug.SetPanicOnFault(debug.SetPanicOnFault(true))
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("fault: %v", r)
		}
	}()
	return f()
}

// A database file that is shorter than its page count says, which here a commit
// in the log keeps the open from seeing, is the same error with a mapping as
// without one: where the file ends inside its last page, whose missing bytes a
// mapping shows as zeros, and where whole pages are gone, which it cannot show.
func TestDBMmap_ShortFile(t *testing.T) {
	copies := func(t *testing.T, path string, opts Options) *DB {
		dir := t.TempDir()
		copyFile(t, path, filepath.Join(dir, "copy.db"))
		copyFile(t, path+"-wal", filepath.Join(dir, "copy.db-wal"))
		db, err := testOpen(t, filepath.Join(dir, "copy.db"), opts)
		require.NoError(t, err)
		t.Cleanup(func() { _ = db.Close() })
		return db
	}
	inRead := func(f func(tx *ReadTx) error) func(db *DB) error {
		return func(db *DB) error {
			tx, err := db.BeginRead()
			if err != nil {
				return err
			}
			defer func() { _ = tx.Rollback() }()
			return f(tx)
		}
	}
	big := bytes.Repeat([]byte("x"), 100_000)
	ops := []struct {
		name string
		run  func(db *DB) error
	}{
		{"Get", inRead(func(tx *ReadTx) error {
			ns, err := tx.GetNamespace("big")
			if err != nil {
				return err
			}
			value, err := tx.Get(ns, []byte("k"))
			if err == nil && !bytes.Equal(value, big) {
				return errors.New("a wrong value and no error")
			}
			return err
		})},
		{"scan", inRead(func(tx *ReadTx) error {
			for _, name := range []string{"rows", "big"} {
				ns, err := tx.GetNamespace(name)
				if err != nil {
					return err
				}
				cur := tx.NewCursor(ns)
				defer cur.Close()
				for err = cur.First(); err == nil && cur.Valid(); err = cur.Next() {
					if _, err = cur.Value(); err != nil {
						break
					}
				}
				if err != nil {
					return err
				}
			}
			return nil
		})},
		{"IntegrityCheck", func(db *DB) error { return db.IntegrityCheck() }},
		{"VerifyIntegrity", func(db *DB) error {
			res, err := db.VerifyIntegrity(context.Background())
			for _, e := range res.Errors {
				err = errors.Join(err, fmt.Errorf("page %d, %d: %w", e.PageNo, e.Kind, e.Inner))
			}
			return err
		}},
		{"Vacuum", func(db *DB) error {
			tx, err := db.BeginWrite()
			if err != nil {
				return err
			}
			defer func() { _ = tx.Rollback() }()
			return tx.Vacuum(context.Background(), nil)
		}},
		{"VacuumInto", inRead(func(tx *ReadTx) error {
			return tx.VacuumInto(context.Background(), tx.pager.path+".into", nil)
		})},
		{"Backup", func(db *DB) error {
			dst, err := Open(db.Path()+".backup", db.BackupDestinationOptions())
			if err != nil {
				return err
			}
			defer func() { _ = dst.Close() }()
			b, err := dst.BackupInit(db)
			if err != nil {
				return err
			}
			err = b.Step(context.Background(), -1)
			_ = b.Finish()
			return err
		}},
	}
	for _, tc := range tempCodecs {
		tempFilesIn(t)
		opts := tc.opts
		opts.DisableAutoCheckpoint, opts.DisableCheckpointOnClose, opts.CacheSize = true, true, 20
		path := filepath.Join(t.TempDir(), "test.db")
		db, err := testOpen(t, path, opts)
		require.NoError(t, err)
		tx := beginWrite(t, db)
		for _, name := range []string{"rows", "big"} {
			_, err = tx.CreateNamespace(name)
			require.NoError(t, err)
		}
		require.NoError(t, tx.Commit())
		putRows(t, db, "rows", lastRows(400, 1000)...)
		putRows(t, db, "big", row{[]byte("k"), big})
		require.NoError(t, db.Checkpoint(CheckpointTruncate))
		putRows(t, db, "rows", lastRows(1, 10)...)
		require.NoError(t, db.Close())
		full := fileSize(t, path)

		for _, cut := range []struct {
			name string
			size int64
		}{
			{"inside the last page", full - 1000},
			{"in the middle", full / 2 / DefaultPageSize * DefaultPageSize},
			{"after the first page", DefaultPageSize},
		} {
			require.NoError(t, os.Truncate(path, cut.size))
			for _, op := range ops {
				if tc.name == "plain" && op.name == "VerifyIntegrity" {
					continue // it has nothing to verify
				}
				t.Run(tc.name+", cut "+cut.name+", "+op.name, func(t *testing.T) {
					opts := opts
					want := op.run(copies(t, path, opts))
					require.ErrorIs(t, want, ErrCorrupt)
					opts.MmapSize = 64 << 20
					db := copies(t, path, opts)
					err := faultErr(func() error { return op.run(db) })
					require.EqualError(t, err, want.Error())
					require.ErrorIs(t, err, ErrCorrupt)
					require.LessOrEqual(t, int64(len(db.pager.dbMmap.mapped)), fileSize(t, db.Path()))
				})
			}
		}
	}
}

// countDBMaps counts the mappings of database files from now on. fail, when set,
// says whether the next one fails. The wal-index is mapped for writing too.
func countDBMaps(t *testing.T, fail *atomic.Bool) *atomic.Int64 {
	t.Helper()
	made := new(atomic.Int64)
	mmap := sysMmap
	sysMmap = func(fd int, off int64, size, prot, flags int) ([]byte, error) {
		if prot == syscall.PROT_READ {
			made.Add(1)
			if fail != nil && fail.Load() {
				return nil, syscall.ENOMEM
			}
		}
		return mmap(fd, off, size, prot, flags)
	}
	t.Cleanup(func() { sysMmap = mmap })
	return made
}

// The file is mapped once, all of it or as much as MmapSize allows, and once more
// when it has grown. Pages past MmapSize, and those that only the log has, are no
// reason to map again.
func TestDBMmap_OneMapUntilTheFileGrows(t *testing.T) {
	for _, limit := range []int64{64 << 20, 100 * DefaultPageSize} {
		t.Run(fmt.Sprintf("MmapSize %d", limit), func(t *testing.T) {
			opts := Options{MmapSize: limit, DisableAutoCheckpoint: true, CacheSize: 20}
			db, want := holedFile(t, opts, 600)
			vacuum(t, db)
			require.NoError(t, db.Checkpoint(CheckpointTruncate))
			path := db.Path()
			require.NoError(t, db.Close())
			require.Greater(t, fileSize(t, path), int64(150*DefaultPageSize))

			maps := countDBMaps(t, nil)
			db, err := testOpen(t, path, opts)
			require.NoError(t, err)
			t.Cleanup(func() { _ = db.Close() })
			mapped := func(times int64) {
				t.Helper()
				requireNow(t, db, want)
				requireNow(t, db, want)
				require.Equal(t, times, maps.Load())
				require.Len(t, db.pager.dbMmap.region, int(min(fileSize(t, path), limit)))
			}
			mapped(1)
			rows := lastRows(300, 5000)
			putRows(t, db, "a", rows...)
			want = want.with("a", rows...)
			mapped(1)
			require.NoError(t, db.Checkpoint(CheckpointTruncate))
			if limit == 64<<20 {
				mapped(2)
			} else {
				mapped(1)
			}
		})
	}
}

// A mapping that cannot be made is tried once, and the reads go to the file from
// then on: at the first read, by any of several readers, and when a file has grown,
// whose old mapping is gone by then.
func TestDBMmap_MapFails(t *testing.T) {
	for _, grown := range []bool{false, true} {
		t.Run(fmt.Sprintf("grown=%v", grown), func(t *testing.T) {
			opts := Options{MmapSize: 64 << 20, DisableAutoCheckpoint: true, CacheSize: 20}
			db, want := holedFile(t, opts, 200)
			vacuum(t, db)
			require.NoError(t, db.Checkpoint(CheckpointTruncate))
			path := db.Path()
			require.NoError(t, db.Close())

			var fail atomic.Bool
			maps, tried := countDBMaps(t, &fail), int64(1)
			db, err := testOpen(t, path, opts)
			require.NoError(t, err)
			t.Cleanup(func() { _ = db.Close() })
			if grown {
				requireNow(t, db, want)
				require.True(t, db.pager.dbMmap.mayHold(1))
				rows := lastRows(100, 5000)
				putRows(t, db, "a", rows...)
				want = want.with("a", rows...)
				require.NoError(t, db.Checkpoint(CheckpointTruncate))
				tried++
			}
			fail.Store(true)
			var readers sync.WaitGroup
			for range 3 {
				tx := beginRead(t, db)
				readers.Go(func() {
					assert.NoError(t, tx.IntegrityCheck())
					_ = tx.Rollback()
				})
			}
			readers.Wait()
			requireNow(t, db, want)
			require.Equal(t, tried, maps.Load())
			require.False(t, db.pager.dbMmap.mayHold(1))
			require.Nil(t, db.pager.dbMmap.mapped)
		})
	}
}

// Readers that wait in remap while an mmap fails do not try again.
func TestDBMmap_MapFailsBesideWaiters(t *testing.T) {
	const page = 4096
	f, err := os.Create(filepath.Join(t.TempDir(), "f"))
	require.NoError(t, err)
	defer f.Close()
	require.NoError(t, f.Truncate(10*page))
	var fail atomic.Bool
	fail.Store(true)
	maps := countDBMaps(t, &fail)
	m := newDBMmap(f, 1<<20)
	m.mu.Lock()
	var readers sync.WaitGroup
	for range 4 {
		readers.Go(func() {
			assert.NoError(t, m.remap(page))
		})
	}
	time.Sleep(20 * time.Millisecond) // for all of them to wait
	m.mu.Unlock()
	readers.Wait()
	require.EqualValues(t, 1, maps.Load())
	require.Nil(t, m.mapped)
	require.False(t, m.mayHold(1))
}

// A page that ends within MmapSize is read from the mapping, not from the file,
// also when that read is the one that maps it; another is read from the file. Once
// the file is mapped, neither waits for the lock that remap takes.
func TestDBMmap_ReadsThatDoNotRemap(t *testing.T) {
	const page = 4096
	path := filepath.Join(t.TempDir(), "f")
	content := make([]byte, 20*page)
	for i := range content {
		content[i] = byte(i/page + 1)
	}
	require.NoError(t, os.WriteFile(path, content, 0o600))
	file, err := os.Open(path)
	require.NoError(t, err)
	defer file.Close()
	closed, err := os.Open(path)
	require.NoError(t, err)
	require.NoError(t, closed.Close())
	for _, limit := range []int64{10 * page, 10*page + page/2} {
		t.Run(fmt.Sprintf("MmapSize %d", limit), func(t *testing.T) {
			m := newDBMmap(file, limit)
			read := func(file *os.File, pgno uint32) {
				t.Helper()
				p, buf := &pager{file: file, pageSize: page, dbMmap: m}, make([]byte, page)
				done := make(chan error, 1)
				go func() { done <- p.readDBPage(pgno, buf) }()
				select {
				case err := <-done:
					require.NoError(t, err, "page %d", pgno)
					require.Equal(t, byte(pgno), buf[page-1])
				case <-time.After(5 * time.Second):
					require.FailNow(t, "a read waits for the lock", "page %d", pgno)
				}
			}
			read(file, 11)
			require.Nil(t, m.mapped)
			read(closed, 10)
			m.mu.RLock()
			defer func() {
				m.mu.RUnlock()
				require.NoError(t, m.unmap())
			}()
			read(closed, 1)
			read(closed, 10)
			read(file, 11)
			read(file, 20)
		})
	}
}

// remap maps the file as long as it is, whatever read asked for it, and gives up a
// mapping for a larger one alone.
func TestDBMmap_RemapFollowsTheFile(t *testing.T) {
	const page = 4096
	f, err := os.Create(filepath.Join(t.TempDir(), "f"))
	require.NoError(t, err)
	defer f.Close()
	maps, unmaps := countDBMaps(t, nil), int64(0)
	munmap := sysMunmap
	sysMunmap = func(b []byte) error { unmaps++; return munmap(b) }
	defer func() { sysMunmap = munmap }()
	m := newDBMmap(f, 60*page)
	remap := func(need, usable, mapped, times int64) {
		t.Helper()
		require.NoError(t, m.remap(need))
		require.EqualValues(t, usable, len(m.region))
		require.EqualValues(t, mapped, len(m.mapped))
		require.Equal(t, times, maps.Load())
		require.True(t, m.mayHold(1))
	}
	remap(page, 0, 0, 0) // an empty file
	require.NoError(t, f.Truncate(10*page+page/2))
	remap(page, 10*page+page/2, 10*page+page/2, 1)
	require.False(t, m.readAt(make([]byte, page), 10*page), "the page is in the file in part")
	require.True(t, m.readAt(make([]byte, 100), 10*page))
	remap(11*page, 10*page+page/2, 10*page+page/2, 1)
	// cut by another process
	require.NoError(t, f.Truncate(5*page))
	remap(11*page, 10*page+page/2, 10*page+page/2, 1)
	require.NoError(t, f.Truncate(50*page))
	remap(3*page, 10*page+page/2, 10*page+page/2, 1)
	remap(11*page, 50*page, 50*page, 2)
	// cut by this one
	require.NoError(t, f.Truncate(20*page))
	m.truncated(20 * page)
	remap(21*page, 20*page, 50*page, 2)
	require.NoError(t, f.Truncate(100*page))
	remap(60*page, 60*page, 60*page, 3)

	// The size is asked for only when there may be more to map. One that cannot be
	// read is the error of the read, and changes nothing.
	file, err := os.Open(f.Name())
	require.NoError(t, err)
	defer file.Close()
	require.NoError(t, f.Close())
	remap(60*page, 60*page, 60*page, 3)
	m.truncated(20 * page)
	require.ErrorIs(t, m.remap(21*page), os.ErrClosed)
	p := &pager{file: file, pageSize: page, dbMmap: m}
	require.ErrorIs(t, p.readDBPage(21, make([]byte, page)), os.ErrClosed)
	require.NoError(t, p.readDBPage(20, make([]byte, page)))
	require.True(t, m.mayHold(1))
	require.Len(t, m.mapped, 60*page)

	require.NoError(t, m.unmap())
	require.EqualValues(t, 3, unmaps)
}

// The file is cut and grows beside reads that map it anew. Once truncated has
// returned, the usable size is not above that of the file until it grows, also when
// a mapping was under way whose size was asked for before the cut.
func TestDBMmap_RemapBesideTruncate(t *testing.T) {
	const page = 4096
	f, err := os.Create(filepath.Join(t.TempDir(), "f"))
	require.NoError(t, err)
	defer f.Close()
	require.NoError(t, f.Truncate(100*page))
	m := newDBMmap(f, 1<<20)
	var readers sync.WaitGroup
	var stop atomic.Bool
	var reads atomic.Int64
	for range 3 {
		readers.Go(func() {
			buf := make([]byte, page)
			for !stop.Load() {
				// a snapshot of the shorter file reads what it holds
				if !assert.NoError(t, m.remap(100*page)) {
					return
				}
				m.readAt(buf, 9*page)
				reads.Add(1)
			}
		})
	}
	longest := 0
	for end := time.Now().Add(500 * time.Millisecond); time.Now().Before(end); {
		if err = f.Truncate(10 * page); err != nil {
			break
		}
		m.truncated(10 * page)
		for n := reads.Load(); reads.Load() < n+6 && !t.Failed(); {
			m.mu.RLock()
			longest = max(longest, len(m.region))
			m.mu.RUnlock()
		}
		if err = f.Truncate(100 * page); err != nil {
			break
		}
		for n := reads.Load(); reads.Load() < n+3 && !t.Failed(); {
			runtime.Gosched()
		}
	}
	stop.Store(true)
	readers.Wait()
	require.NoError(t, err)
	require.LessOrEqual(t, longest, 10*page)
	require.NoError(t, m.unmap())
}
