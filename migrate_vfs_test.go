//go:build vfs

package anystore

// CopyToLatestFormat under faults of the file system: a write or a sync of
// the copy that fails, and a process that dies after any step of the
// guide's replacement protocol.

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-store/v2/anyenc"
)

var errInjectedCopyIO = errors.New("injected I/O failure of the copy")

// faultyFile is a file of a staged copy, whose writes fail once failWrite
// is set if it is the copy's log.
type faultyFile struct {
	File
	name      string
	failWrite *atomic.Bool
}

func (f *faultyFile) WriteAt(b []byte, off int64) (int, error) {
	if strings.HasSuffix(f.name, "-wal") && f.failWrite.Load() {
		return 0, errInjectedCopyIO
	}
	return f.File.WriteAt(b, off)
}

// copyFaults installs a VFS that wraps the files of every copy staged
// beside dstPath: once failWrite is set the writes to a staging log fail,
// and once failSync is set so do the syncs of a staging database file.
func copyFaults(t *testing.T, dstPath string, failWrite, failSync *atomic.Bool) {
	t.Helper()
	staged := func(name string) bool { return strings.HasPrefix(name, dstPath+".copy-staging") }
	SetVFS(VFS{
		OpenFile: func(name string, flag int, perm os.FileMode) (File, error) {
			f, err := os.OpenFile(name, flag, perm)
			if err != nil || !staged(name) {
				return f, err
			}
			return &faultyFile{File: f, name: name, failWrite: failWrite}, nil
		},
		Fdatasync: func(f File) error {
			if ff, ok := f.(*faultyFile); ok && failSync.Load() && !strings.HasSuffix(ff.name, "-wal") {
				return errInjectedCopyIO
			}
			return f.Sync()
		},
	})
	t.Cleanup(ResetVFS)
}

// An I/O fault of the copy fails the call, which closes the copy and
// removes every file of it: a write of its log while the documents are
// copied, once a first batch of them has committed, and the sync of its
// database file at the checkpoint that precedes the verification.
func TestCopyToLatestFormat_DestinationIOFault(t *testing.T) {
	src, _ := openSource(t, nil)
	coll, err := src.CreateCollection(ctx, "docs")
	require.NoError(t, err)
	require.NoError(t, coll.CreateIndex(ctx, IndexInfo{Fields: []string{"n"}}))
	for i := 0; i < 3*copyBatch; i++ {
		require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(fmt.Sprintf(`{"id":%d,"n":%d}`, i, i))))
	}
	t.Run("log write", func(t *testing.T) {
		dstPath := filepath.Join(t.TempDir(), "copy.db")
		var failWrite atomic.Bool
		copyFaults(t, dstPath, &failWrite, new(atomic.Bool))
		var batches atomic.Int32
		// The second batch's commit is the first write after the first one.
		testHookCopiedBatch = func(int) {
			batches.Add(1)
			failWrite.Store(true)
		}
		defer func() { testHookCopiedBatch = nil }()
		report, err := CopyToLatestFormat(ctx, src, dstPath, nil)
		require.ErrorIs(t, err, errInjectedCopyIO)
		assert.Equal(t, int32(1), batches.Load(), "one batch committed, the next failed")
		assert.Zero(t, report)
		ResetVFS()
		assertNoCopy(t, dstPath)
	})
	t.Run("database sync", func(t *testing.T) {
		dstPath := filepath.Join(t.TempDir(), "copy.db")
		var failSync atomic.Bool
		copyFaults(t, dstPath, new(atomic.Bool), &failSync)
		// Armed once the documents are in: the database file is synced
		// when the copy is created, and next by a checkpoint.
		testHookCopiedCollection = func(string) { failSync.Store(true) }
		defer func() { testHookCopiedCollection = nil }()
		report, err := CopyToLatestFormat(ctx, src, dstPath, nil)
		require.ErrorIs(t, err, errInjectedCopyIO)
		assert.Contains(t, err.Error(), "checkpoint of the copy")
		assert.Zero(t, report)
		ResetVFS()
		assertNoCopy(t, dstPath)
	})
}

// errCrashed stops replaceWithCopy where the process would have died.
var errCrashed = errors.New("crashed")

// replaceWithCopy is the replacement protocol of
// docs/migration-format-5-to-6.md, the guide's example for one process,
// with crash(step) after each step: when it returns true the function stops
// there and leaves every handle and file as a process that died would.
// On an error before the source is closed it returns db, still open; after
// that it returns nil, and path is to be opened again.
func replaceWithCopy(ctx context.Context, db DB, path string, config *Config, crash func(step string) bool) (DB, error) {
	tmp := path + ".format6"
	// 1. The caller has stopped every writer, and this is the only run.
	// So a file at tmp is a copy an earlier run left when it failed or was
	// killed. It can be older than the database: never put it in place.
	if err := os.Remove(tmp); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return db, err
	}
	// 2. Copy. With ErrCopyPublished the copy is complete at tmp and only a
	// step after it failed, the directory sync at worst: go on, step 5 syncs
	// the same directory before anything relies on it, and checks the error.
	if _, err := CopyToLatestFormat(ctx, db, tmp, config); err != nil && !errors.Is(err, ErrCopyPublished) {
		return db, err
	}
	if crash("copied") {
		return nil, errCrashed
	}
	// 3. Checkpoint the source and check the error: Close drops it.
	if err := db.Flush(ctx, 0, FlushModeCheckpointTruncate); err != nil {
		_ = os.Remove(tmp)
		return db, err
	}
	if crash("checkpointed") {
		return nil, errCrashed
	}
	// 4. Close the source. From here on, path has to be opened again.
	if err := db.Close(); err != nil {
		_ = os.Remove(tmp)
		return nil, err
	}
	if crash("closed") {
		return nil, errCrashed
	}
	// 5. Remove the source's log and its index, then sync the directory. On
	// a failure path still holds the database: reopen it.
	for _, sidecar := range []string{path + "-wal", path + "-wal-shm"} {
		if err := os.Remove(sidecar); err != nil && !errors.Is(err, fs.ErrNotExist) {
			_ = os.Remove(tmp)
			return nil, err
		}
		if crash("removed " + sidecar[len(path):]) {
			return nil, errCrashed
		}
	}
	if err := exampleSyncDir(filepath.Dir(path)); err != nil {
		_ = os.Remove(tmp)
		return nil, err
	}
	if crash("synced") {
		return nil, errCrashed
	}
	// 6. Put the copy in place, then sync the directory.
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return nil, err
	}
	if crash("renamed") {
		return nil, errCrashed
	}
	if err := exampleSyncDir(filepath.Dir(path)); err != nil {
		return nil, err
	}
	if crash("synced again") {
		return nil, errCrashed
	}
	// 7. Open the new file before any writer resumes.
	newDB, err := Open(ctx, path, config)
	if err != nil {
		return nil, err
	}
	if crash("opened") {
		return newDB, errCrashed
	}
	return newDB, nil
}

// exampleSyncDir is the guide's directory sync: the directory is synced
// on Unix, and not on Windows, where NTFS journals the names.
func exampleSyncDir(dir string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// The replacement protocol of the guide, with the process dying after each
// of its steps: whatever the step, the database at the path reopens
// complete, either the old file, with the log it had, or the copy, never the
// copy beside an old log. Each run starts over what a killed earlier run
// left: a copy at the example's own name that is older than the database,
// and the staging files and the lock file of a copy that died. The stale
// copy is never the one put in place, and the run after the crash, which
// finds what the crashed one left, completes.
func TestReplaceWithCopy_CrashAfterEveryStep(t *testing.T) {
	steps := []string{"copied", "checkpointed", "closed", "removed -wal", "removed -wal-shm", "synced", "renamed", "synced again", "opened", ""}
	for i, step := range steps {
		name := step
		if name == "" {
			name = "no crash"
		}
		t.Run(name, func(t *testing.T) {
			createFormat(t, true)
			dir := t.TempDir()
			path := filepath.Join(dir, "app.db")
			// Commits stay in the log until a checkpoint: a crash before
			// step 3 leaves the source's newest data in its log.
			conf := &Config{DisableAutoCheckpoint: true}
			src, err := Open(ctx, path, conf)
			require.NoError(t, err)
			coll, err := src.CreateCollection(ctx, "docs")
			require.NoError(t, err)
			require.NoError(t, coll.CreateIndex(ctx, IndexInfo{Name: "n", Fields: []string{"n"}}))
			for j := 0; j < 100; j++ {
				require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(fmt.Sprintf(`{"id":%d,"n":%d}`, j, j%13))))
			}
			// An earlier run got as far as its copy, a valid database, and
			// writes went on after it; another died while it was copying.
			_, err = CopyToLatestFormat(ctx, src, path+".format6", conf)
			require.NoError(t, err)
			for _, left := range []string{".format6.copy-lock", ".format6.copy-staging", ".format6.copy-staging-wal"} {
				require.NoError(t, os.WriteFile(path+left, []byte("left by a killed copy"), 0o644))
			}
			for j := 100; j < 200; j++ {
				require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(fmt.Sprintf(`{"id":%d,"n":%d}`, j, j%13))))
			}
			reference := filepath.Join(t.TempDir(), "reference.db")
			require.NoError(t, src.Backup(ctx, reference))
			fi, err := os.Stat(path + "-wal")
			require.NoError(t, err)
			require.NotZero(t, fi.Size(), "the source's commits are in its log")

			// A handle that stays open does not stand in for one of a dead process
			// where the file is locked by it. The process goes on in a copy of the
			// folder, as the crash left it.
			left := t.TempDir()
			replaced, err := replaceWithCopy(ctx, src, path, conf, func(s string) bool {
				if s != step {
					return false
				}
				for name, content := range dirFiles(t, dir) {
					require.NoError(t, os.WriteFile(filepath.Join(left, name), []byte(content), 0o644))
				}
				return true
			})
			if step == "" {
				require.NoError(t, err)
				require.NoError(t, replaced.Close())
			} else {
				require.ErrorIs(t, err, errCrashed)
				_ = src.Close() // closed already after step 4
				if replaced != nil {
					require.NoError(t, replaced.Close())
				}
				dir, path = left, filepath.Join(left, "app.db")
			}
			for _, name := range dirNames(t, dir) {
				assert.NotContains(t, name, ".copy-", "the copy's lock and staging files are gone")
			}

			reopened, err := Open(ctx, path, conf)
			require.NoError(t, err)
			format, err := SchemaFormat(reopened)
			require.NoError(t, err)
			if i < 6 { // before the rename
				assert.Equal(t, 5, format, "the old file")
			} else {
				assert.Equal(t, LatestSchemaFormat, format, "the copy")
			}
			require.NoError(t, reopened.IntegrityCheck(ctx))
			want := openCopy(t, reference, nil)
			assertSameDatabase(t, want, reopened)

			// The run after the crash, over whatever the crashed one left,
			// its copy included.
			again, err := replaceWithCopy(ctx, reopened, path, conf, func(string) bool { return false })
			require.NoError(t, err)
			defer func() { require.NoError(t, again.Close()) }()
			format, err = SchemaFormat(again)
			require.NoError(t, err)
			assert.Equal(t, LatestSchemaFormat, format)
			require.NoError(t, again.IntegrityCheck(ctx))
			assertSameDatabase(t, want, again)
			files := []string{"app.db", "app.db-wal"}
			if mmapShm() {
				files = append(files, "app.db-wal-shm")
			}
			assert.Equal(t, files, dirNames(t, dir))
		})
	}
}

// The guide's example goes on when the copy comes back published with an
// error of a step after the publication, here the directory sync: the copy
// is complete, and the example's own directory sync covers the name.
func TestReplaceWithCopy_CopyPublishedWithError(t *testing.T) {
	createFormat(t, true)
	path := filepath.Join(t.TempDir(), "app.db")
	src, err := Open(ctx, path, nil)
	require.NoError(t, err)
	coll, err := src.CreateCollection(ctx, "docs")
	require.NoError(t, err)
	insertJSON(t, coll, `{"id":1}`, `{"id":2}`)
	reference := filepath.Join(t.TempDir(), "reference.db")
	require.NoError(t, src.Backup(ctx, reference))
	errSync := errors.New("cannot sync")
	var failed int
	prevSync := dirSync
	dirSync = func(string) error { failed++; return errSync }
	defer func() { dirSync = prevSync }()

	replaced, err := replaceWithCopy(ctx, src, path, nil, func(string) bool { return false })
	require.NoError(t, err)
	defer func() { require.NoError(t, replaced.Close()) }()
	assert.Equal(t, 1, failed, "the copy's directory sync failed")
	format, err := SchemaFormat(replaced)
	require.NoError(t, err)
	assert.Equal(t, LatestSchemaFormat, format)
	assertSameDatabase(t, openCopy(t, reference, nil), replaced)
}

// The guide's example keeps the source open when it fails before closing
// it, here on a file beside its copy's path that is not a copy's: the
// caller goes on with the handle it gets back, and the file is left alone.
func TestReplaceWithCopy_EarlyFailureKeepsSource(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "app.db")
	src, err := Open(ctx, path, nil)
	require.NoError(t, err)
	defer func() { require.NoError(t, src.Close()) }()
	coll, err := src.CreateCollection(ctx, "docs")
	require.NoError(t, err)
	insertJSON(t, coll, `{"id":1}`)
	require.NoError(t, os.WriteFile(path+".format6-wal", []byte("not a copy's"), 0o644))

	got, err := replaceWithCopy(ctx, src, path, nil, func(string) bool { return false })
	require.ErrorIs(t, err, ErrDestinationExists)
	require.Equal(t, src, got, "the source comes back open")
	insertJSON(t, coll, `{"id":2}`)
	assertCollCount(t, coll, 2)
	data, err := os.ReadFile(path + ".format6-wal")
	require.NoError(t, err)
	assert.Equal(t, "not a copy's", string(data))
}
