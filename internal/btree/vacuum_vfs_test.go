//go:build vfs && !(js && wasm)

package btree

// A vacuum over files that fail.

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

var errInjectedFault = errors.New("injected failure of a file")

// callFS counts the calls on the files opened through it and fails the one at
// failAt: that one alone, every one from there on (sticky), or that one after
// half of what it had to write or read (torn). The wal-index is not among them.
type callFS struct {
	on     bool
	calls  []string // "write main.db"
	failAt int      // 0 for none
	sticky bool
	torn   bool
	silent bool // the caller of the one at failAt need not report it
}

type callFile struct {
	File
	fs   *callFS
	name string
}

// fails counts a call and reports whether it is to fail.
func (fs *callFS) fails(call string) bool {
	if !fs.on {
		return false
	}
	fs.calls = append(fs.calls, call)
	n := len(fs.calls)
	if n == fs.failAt {
		fs.silent = !fs.sticky && (call == "open temp" || calledFrom(".committedPage1"))
	}
	return n == fs.failAt || fs.sticky && fs.failAt != 0 && n > fs.failAt
}

// calledFrom reports whether a function whose name ends in fn is running.
func calledFrom(fn string) bool {
	var pcs [32]uintptr
	frames := runtime.CallersFrames(pcs[:runtime.Callers(2, pcs[:])])
	for {
		fr, more := frames.Next()
		if strings.HasSuffix(fr.Function, fn) {
			return true
		}
		if !more {
			return false
		}
	}
}

func (f *callFile) ReadAt(b []byte, off int64) (int, error) {
	if f.fs.fails("read " + f.name) {
		n := 0
		if f.fs.torn {
			n, _ = f.File.ReadAt(b[:len(b)/2], off)
		}
		return n, errInjectedFault
	}
	return f.File.ReadAt(b, off)
}

func (f *callFile) WriteAt(b []byte, off int64) (int, error) {
	if f.fs.fails("write " + f.name) {
		n := 0
		if f.fs.torn {
			n, _ = f.File.WriteAt(b[:len(b)/2], off)
		}
		return n, errInjectedFault
	}
	return f.File.WriteAt(b, off)
}

func (f *callFile) Truncate(size int64) error {
	if f.fs.fails("truncate " + f.name) {
		return errInjectedFault
	}
	return f.File.Truncate(size)
}

func (fs *callFS) install(t *testing.T) {
	SetVFS(VFS{
		OpenFile: func(name string, flag int, perm os.FileMode) (File, error) {
			base := filepath.Base(name)
			if strings.HasSuffix(base, "-shm") {
				return os.OpenFile(name, flag, perm)
			}
			if strings.HasPrefix(base, tempFilePrefix) {
				base = "temp"
			}
			if fs.fails("open " + base) {
				return nil, errInjectedFault
			}
			f, err := os.OpenFile(name, flag, perm)
			if err != nil {
				return nil, err
			}
			return &callFile{f, fs, base}, nil
		},
		Fdatasync: func(f File) error {
			if ff, ok := f.(*callFile); ok && fs.fails("sync "+ff.name) {
				return errInjectedFault
			}
			return nil
		},
	})
	t.Cleanup(ResetVFS)
}

// vacuumAndCheckpoint returns the step that failed.
func vacuumAndCheckpoint(db *DB) (step string, err error) {
	tx, err := db.BeginWrite()
	if err != nil {
		return "begin", err
	}
	if err = tx.Vacuum(context.Background(), nil); err != nil {
		return "vacuum", errors.Join(err, tx.Rollback())
	}
	if err = tx.Commit(); err != nil {
		return "commit", err
	}
	if err = db.Checkpoint(CheckpointTruncate); err != nil {
		return "checkpoint", err
	}
	return "", nil
}

// Every call on a file a vacuum, its commit and a truncate checkpoint make fails
// once, together with all after it, or halfway. The database is the old one until
// the commit has returned, and the new one from then on; after a failed sync of
// the commit a process that comes later may find either. The error is the file's,
// never one that says the database is damaged, and the handle goes on. Two single
// failures give none: the temporary file is then made in another directory, and
// the look at page 1 that only tests take lets the call it guards go on.
func TestVacuumFault_EveryCall(t *testing.T) {
	temps := tempFilesIn(t)
	// Of a long run of one call, or of two in turn, every fifth and both ends.
	every, kinds := 5, []callFS{{}, {sticky: true}, {torn: true}}
	if testing.Short() {
		every, kinds = 50, kinds[:1]
	}
	for i, opts := range []Options{
		{SchemaFormat: 6, Checksum: true},
		{SchemaFormat: 5, InProcess: true},
	} {
		opts.CacheSize, opts.DisableAutoCheckpoint = 20, true
		seed, want := holedFile(t, opts, 160)
		require.NoError(t, seed.Close())
		more := lastRows(5, 3000)
		want = want.with("a", more...)

		fs := &callFS{}
		fs.install(t)
		path := filepath.Join(t.TempDir(), "main.db")
		open := func() (db *DB, old version) {
			copyFile(t, seed.Path(), path)
			require.NoError(t, os.RemoveAll(path+"-wal"))
			*fs = callFS{}
			db, err := testOpen(t, path, opts)
			require.NoError(t, err)
			putRows(t, db, "a", more...) // and some of it is in the log
			if opts.InProcess {          // or the vacuum starts the log over
				require.NoError(t, db.Checkpoint(CheckpointPassive))
			}
			return db, versionOf(t, db)
		}
		db, old := open()
		fs.on = true
		step, err := vacuumAndCheckpoint(db)
		fs.on = false
		require.NoError(t, err, step)
		done := versionOf(t, db)
		require.Equal(t, old.cookie+1, done.cookie)
		require.Less(t, 2*done.size, old.size)
		require.NoError(t, db.Close())
		calls := fs.calls
		reached := map[string]int{}
		for _, call := range calls {
			reached[call]++
		}
		t.Logf("%d calls: %v", len(calls), reached)
		for _, call := range []string{
			"open temp", "write temp", "read temp",
			"read main.db", "write main.db", "truncate main.db", "sync main.db",
			"read main.db-wal", "write main.db-wal", "truncate main.db-wal", "sync main.db-wal",
		} {
			require.NotZero(t, reached[call], call)
		}

		for k, kind := range kinds {
			failed := map[string]int{}
			for n := 1; n <= len(calls); n++ {
				if (n+i+k)%every != 0 && n > 2 && n+1 < len(calls) && calls[n-1] == calls[n-3] && calls[n-1] == calls[n+1] {
					continue
				}
				db, before := open()
				require.Equal(t, old, before)
				*fs = kind
				fs.on, fs.failAt = true, n
				step, err := vacuumAndCheckpoint(db)
				fs.on = false
				what := []any{"%s, call %d (%s), sticky %v, torn %v: %v", step, n, calls[n-1], kind.sticky, kind.torn, err}
				require.Equal(t, calls[:n], fs.calls[:n], what...)
				failed[step]++
				if err != nil {
					require.ErrorIs(t, err, errInjectedFault, what...)
					require.NotErrorIs(t, err, ErrCorrupt, what...)
				} else {
					require.True(t, fs.silent, what...)
				}
				now := old
				if step == "" || step == "checkpoint" {
					now = done
				}
				require.Equal(t, now, versionOf(t, db), what...)
				requireNow(t, db, want)
				require.Empty(t, fileNames(t, temps), what...)

				again, end := reopened(t, db, opts)
				found := versionOf(t, again)
				if step == "commit" && calls[n-1] == "sync main.db-wal" && found == done {
					failed["commit, and it is there"]++
				} else {
					require.Equal(t, now, found, what...)
				}
				requireNow(t, again, want)
				end()

				rows := lastRows(45, 3000)[5:]
				putRows(t, db, "a", rows...)
				later := want.with("a", rows...)
				requireReopened(t, db, opts, later)
				step, err = vacuumAndCheckpoint(db)
				require.NoError(t, err, step)
				requireNow(t, db, later)
				require.NoError(t, db.Close())
			}
			t.Logf("failed steps: %v", failed)
			for _, step := range []string{"vacuum", "commit", "commit, and it is there", "checkpoint"} {
				require.NotZero(t, failed[step], step)
			}
		}
		ResetVFS()
	}
}

// The close of the temporary file, or the removal of a name that could not be
// removed while it was open, fails: a vacuum that copied back is a good one, and
// one that failed returns its own error. The file is closed inside the gate, so
// that a Close of the database waits for it.
func TestVacuum_TempCloseError(t *testing.T) {
	tempFilesIn(t)
	for _, fault := range []string{"close", "removal"} {
		t.Run(fault, func(t *testing.T) {
			db, want := holedFile(t, Options{CacheSize: 20}, 600)
			closed := 0
			SetVFS(VFS{
				OpenFile: func(name string, flag int, perm os.FileMode) (File, error) {
					f, err := os.OpenFile(name, flag, perm)
					if err != nil || !strings.HasPrefix(filepath.Base(name), tempFilePrefix) {
						return f, err
					}
					temp := &tempCloseFile{closingFile{File: f, name: name}, func() {
						closed++
						require.NotZero(t, db.pager.wgate.n.Load()&^writerGateClosed)
					}}
					if fault == "close" {
						temp.err = errInjectedTemp
					}
					return temp, nil
				},
				Remove: func(name string) error {
					if fault == "removal" && strings.HasPrefix(filepath.Base(name), tempFilePrefix) {
						return errInjectedTemp
					}
					return os.Remove(name)
				},
			})
			defer ResetVFS()

			tx := beginWrite(t, db)
			require.NoError(t, tx.Vacuum(context.Background(), nil))
			require.Equal(t, 1, closed)
			require.NoError(t, tx.Commit())
			requireNow(t, db, want)

			tx = beginWrite(t, db)
			require.Equal(t, errStop, vacuumPolled(tx, func(n int) error {
				if n == 1 {
					return nil
				}
				return errStop
			}))
			require.Equal(t, 2, closed)
			require.Equal(t, errStop, tx.Commit())
			requireNow(t, db, want)

			tx = beginWrite(t, db)
			ended := make(chan int, 1)
			err := vacuumPolled(tx, func(n int) error {
				if n == 1 {
					go func() {
						_ = db.Close()
						ended <- closed
					}()
					require.Eventually(t, db.closing.Load, 10*time.Second, 100*time.Microsecond)
				}
				return nil
			})
			require.Equal(t, ErrClosed, err)
			require.Equal(t, 3, <-ended)
		})
	}
}

type tempCloseFile struct {
	closingFile
	closes func()
}

func (f *tempCloseFile) Close() error {
	f.closes()
	return f.closingFile.Close()
}
