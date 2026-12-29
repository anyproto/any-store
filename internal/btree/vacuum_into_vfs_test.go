//go:build vfs && !(js && wasm)

package btree

// A vacuum into another database, over files that fail, and the size of one.

import (
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"
)

// sizelessFile is a file of a file system that gives no size for what is not a
// regular file, as btrfs for an empty directory.
type sizelessFile struct{ File }

type sizelessInfo struct{ os.FileInfo }

func (sizelessInfo) Size() int64 { return 0 }

func (f sizelessFile) Stat() (os.FileInfo, error) {
	fi, err := f.File.Stat()
	if err != nil || fi.Mode().IsRegular() {
		return fi, err
	}
	return sizelessInfo{fi}, nil
}

// The look is at the file a VFS opens, wherever it keeps it, and a directory is
// none, also where its size reads 0.
func TestWouldCreate_VFS(t *testing.T) {
	dir := t.TempDir()
	SetVFS(VFS{OpenFile: func(name string, flag int, perm os.FileMode) (File, error) {
		f, err := os.OpenFile(filepath.Join(dir, name), flag, perm)
		if err != nil {
			return nil, err
		}
		return sizelessFile{f}, nil
	}})
	t.Cleanup(ResetVFS)
	require.NoError(t, os.Mkdir(filepath.Join(dir, "directory"), 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "empty"), nil, 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "file"), make([]byte, 7), 0o600))
	for name, want := range map[string]bool{"missing": true, "empty": true, "file": false, "directory": false} {
		free, err := wouldCreate(name)
		require.NoError(t, err, name)
		require.Equal(t, want, free, name)
	}
}

// Every call the copy makes on a file fails once, together with all after it, or
// halfway, and every read of the output gives a wrong byte. The error is the file's
// and never says that the database is damaged, which is as it was. What is left at
// the path is no database: an empty file, or one with a hot journal when the call
// could not empty it. The next call makes its copy there.
//
// The commit ends with the delete of an emptied journal, or with the sync of the
// directory. When one of its last steps fails, and the file cannot be emptied either, the
// copy stays, and is whole.
func TestVacuumIntoFault_EveryCall(t *testing.T) {
	// The cache is less than the overflow chain of a last key: it is read back for the divider.
	opts := Options{Checksum: true, CacheSize: 10, DisableAutoCheckpoint: true}
	db, want := holedFile(t, opts, 160)
	require.NoError(t, db.Checkpoint(CheckpointPassive))
	putRows(t, db, "a", lastRows(40, 3000)...) // the root of the next tree leaves the cache
	want = want.with("a", lastRows(40, 3000)...)
	state := versionOf(t, db)
	path := db.Path()
	require.NoError(t, db.Close())

	fs := &callFS{}
	fs.install(t)
	db, err := testOpen(t, path, opts)
	require.NoError(t, err)
	defer func() { _ = db.Close() }()
	putRows(t, db, "empty") // the log has a header
	everyCallFails(t, db, fs, want, state, false)
	t.Run("the platform syncs no directory", func(t *testing.T) {
		defer func(was bool) { dirSyncs = was }(dirSyncs)
		dirSyncs = false
		everyCallFails(t, db, fs, want, state, true)
	})
	t.Run("the file system syncs no directory", func(t *testing.T) {
		fs.dirs = syscall.EINVAL
		everyCallFails(t, db, fs, want, state, true)
	})
	requireNow(t, db, want)
}

// everyCallFails has each call fail, or only those of the commit.
func everyCallFails(t *testing.T, db *DB, fs *callFS, want content, state version, onlyCommit bool) {
	dirs := fs.dirs
	*fs = callFS{dirs: dirs}
	path := db.Path()
	run := func() (out string, err error) {
		out = filepath.Join(t.TempDir(), "out.db")
		tx, err := db.BeginRead()
		require.NoError(t, err)
		defer func() { require.NoError(t, tx.Rollback()) }()
		fs.on = true
		defer func() { fs.on = false }()
		return out, vacuumInto(tx, out, nil, nil)
	}
	out, err := run()
	require.NoError(t, err)
	requireOutput(t, db, out, want)
	calls := fs.calls
	reached := map[string]int{}
	for _, call := range calls {
		reached[call]++
	}
	t.Logf("%d calls: %v", len(calls), reached)
	for _, call := range []string{"read " + filepath.Base(path), "read out.db", "write out.db", "sync out.db", "write out.db-journal", "sync out.db-journal", "remove out.db-journal"} {
		require.NotZero(t, reached[call], call)
	}
	require.Equal(t, !dirSyncs, reached["truncate out.db-journal"] != 0)
	commit := slices.Index(calls, "remove out.db-journal")
	var last []string
	if dirSyncs {
		last = append(last, "sync dir")
	}
	if dirs != nil && (runtime.GOOS == "darwin" || runtime.GOOS == "ios") {
		last = append(last, "sync out.db")
	}
	require.Equal(t, last, append([]string(nil), calls[commit+1:]...))
	if !dirSyncs {
		commit = slices.Index(calls, "truncate out.db-journal")
	}
	require.Zero(t, reached["open out.db-wal"])
	require.Zero(t, reached["open temp"])
	for _, kind := range []callFS{{}, {sticky: true}, {torn: true}, {flips: true}} {
		failed, emptied, hot, kept := 0, 0, 0, 0
		for n := 1; n <= len(calls); n++ {
			if kind.flips && calls[n-1] != "read out.db" || onlyCommit && n <= commit {
				continue
			}
			*fs = kind
			fs.failAt, fs.dirs = n, dirs
			out, err := run()
			what := []any{"call %d (%s), %+v: %v", n, calls[n-1], kind, err}
			require.Equal(t, calls[:n], fs.calls[:n], what...)
			require.Equal(t, state, versionOf(t, db))
			if err == nil {
				// The look at the header before the open decides nothing.
				require.True(t, calls[n-1] == "open out.db" && !kind.sticky && !kind.flips, what...)
				requireOutput(t, db, out, want)
				continue
			}
			failed++
			require.NotErrorIs(t, err, ErrCorrupt, what...)
			if !kind.flips {
				require.ErrorIs(t, err, errInjectedFault, what...)
			}
			free, err := wouldCreate(out)
			require.NoError(t, err, what...)
			if !free { // its commit could not be taken back
				require.True(t, kind.sticky && n-1 > commit, what...)
				if !dirSyncs {
					require.NoError(t, os.Remove(out+creationJournalSuffix))
				}
				requireOutput(t, db, out, want)
				kept++
				continue
			}
			if fi, err := os.Stat(out); err == nil && fi.Size() == 0 {
				emptied++
			} else if err == nil {
				hot++
			}
			if !kind.sticky {
				require.Zero(t, hot, what...)
				require.NotContains(t, fileNames(t, filepath.Dir(out)), "out.db-journal", what...)
			}
			tx, err := db.BeginRead()
			require.NoError(t, err)
			require.NoError(t, vacuumInto(tx, out, nil, nil), what...)
			require.NoError(t, tx.Rollback())
			requireOutput(t, db, out, want)
		}
		t.Logf("%+v: %d calls failed, %d left an empty file, %d a hot journal, %d the copy", kind, failed, emptied, hot, kept)
		require.Equal(t, !onlyCommit || !kind.sticky && !kind.flips, emptied != 0)
		require.Equal(t, kind.sticky, hot != 0)
		require.Equal(t, kind.sticky, kept != 0)
	}
}

// The directory does not open for the sync after the commit, which is no error. On
// Darwin the file is synced instead.
func TestVacuumInto_DirectoryDoesNotOpen(t *testing.T) {
	if !dirSyncs {
		t.Skip("no directory is synced here")
	}
	db, want := holedFile(t, Options{Checksum: true, CacheSize: 20}, 40)
	dir := t.TempDir()
	path := filepath.Join(dir, "out.db")
	fs := &callFS{}
	fs.install(t)
	testOpenStageHook = func(_ *pager, stage string) {
		if stage == "journal-deleted" {
			require.NoError(t, os.Rename(dir, dir+".away"))
			fs.on = true
		}
	}
	defer func() { testOpenStageHook = nil }()
	require.NoError(t, vacuumInto(beginRead(t, db), path, nil, nil))
	fs.on = false
	require.Equal(t, runtime.GOOS == "darwin" || runtime.GOOS == "ios", slices.Equal(fs.calls, []string{"sync out.db"}), fs.calls)
	require.NoError(t, os.Rename(dir+".away", dir))
	requireOutput(t, db, path, want)
}

// The call fails, and then one step of its rollback, once. The journal stays beside a
// part of the copy, and the next call begins again.
func TestVacuumInto_RollbackFails(t *testing.T) {
	db, want := holedFile(t, Options{Checksum: true, CacheSize: 20}, 160)
	tx := beginRead(t, db)
	for step, calls := range map[string]int{"truncate out.db": 2, "sync out.db": 3, "truncate out.db-journal": 5, "remove out.db-journal": 6} {
		t.Run(step, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "out.db")
			fs := &callFS{}
			fs.install(t)
			testOpenStageHook = func(_ *pager, stage string) {
				if stage == "filled" {
					fs.on = true
					fs.failAt = 1 + slices.Index([]string{"open out.db", "truncate out.db", "sync out.db", "truncate out.db-journal", "sync out.db-journal", "remove out.db-journal"}, step)
					panic(errInjectedFault)
				}
			}
			func() {
				defer func() { require.Equal(t, errInjectedFault, recover()) }()
				defer func() { testOpenStageHook = nil }()
				_ = vacuumInto(tx, path, nil, nil)
			}()
			fs.on = false
			require.Len(t, fs.calls, calls) // with the file not emptied, durably, the journal stays hot
			require.Equal(t, step, fs.calls[fs.failAt-1])
			require.Equal(t, step == "truncate out.db", fileSize(t, path) != 0)
			free, err := wouldCreate(path)
			require.NoError(t, err)
			require.True(t, free)
			require.NoError(t, vacuumInto(tx, path, nil, nil))
			requireOutput(t, db, path, want)
		})
	}
}

// Damage that another process does to the output while it is written is not damage
// of the database either: an error of a VFS that matches ErrCorrupt.
func TestVacuumInto_OutputErrorIsNoDamage(t *testing.T) {
	db, _ := holedFile(t, Options{Checksum: true, CacheSize: 20}, 160)
	tx := beginRead(t, db)
	for _, at := range []string{"", creationJournalSuffix} {
		failed := 0
		for once := 1; ; once++ {
			n := 0
			path := filepath.Join(t.TempDir(), "out.db")
			SetVFS(VFS{OpenFile: func(name string, flag int, perm os.FileMode) (File, error) {
				if name == path+at {
					if n++; n == once {
						return nil, ErrPageIntegrity
					}
				}
				return os.OpenFile(name, flag, perm)
			}})
			err := vacuumInto(tx, path, nil, nil)
			ResetVFS()
			if n < once {
				require.NoError(t, err)
				break
			}
			if err != nil {
				failed++
				require.NotErrorIs(t, err, ErrCorrupt)
				require.ErrorContains(t, err, ErrPageIntegrity.Error())
			}
		}
		require.Greater(t, failed, 1, at)
	}
}
