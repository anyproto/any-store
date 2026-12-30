//go:build unix || windows

package anystore

// The lock file of a copy's lock on Unix and Windows (copylock.go), and the
// lock of an open database that a copy tries on its staging file.

import (
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-store/v2/internal/btree"
)

// The lock file has content while it is held and goes with its holder; a
// lock file nobody holds, as a killed process leaves it, empty or not, is
// taken over and goes with its new holder.
func TestCopyLock_LockFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "copy.db.copy-lock")
	release, err := acquireCopyLock(path)
	require.NoError(t, err)
	fi, err := os.Stat(path)
	require.NoError(t, err)
	assert.Equal(t, int64(1), fi.Size())
	release()
	assert.Empty(t, dirNames(t, dir))

	for _, left := range []string{"", "left by a killed copy"} {
		require.NoError(t, os.WriteFile(path, []byte(left), 0o644))
		release, err = acquireCopyLock(path)
		require.NoError(t, err)
		release()
		assert.Empty(t, dirNames(t, dir))
	}
}

// B opens the lock file A holds and stops before locking it; A leaves,
// removing the file, and C locks a new file at the path; then B locks the
// file it opened, which nobody holds and the path no longer names. That
// lock excludes nobody: B must find that the path names another file, open
// it again and be refused by C's lock. (On Windows A's removal fails while
// B has the file open, so C locks A's file, and B's lock is refused at
// once.)
//
// The second case models a volume that gives every empty file one
// identity, as macOS msdos does: there the check tells A's file from C's
// only because a holder gives its lock file content before comparing.
func TestCopyLock_OpenedBeforeItsRemoval(t *testing.T) {
	for _, tc := range []struct {
		name     string
		sameFile func(a, b os.FileInfo) bool
	}{
		{"file identities", os.SameFile},
		{"empty files share one identity", func(a, b os.FileInfo) bool {
			if a.Size() == 0 && b.Size() == 0 {
				return true
			}
			return os.SameFile(a, b)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			prevSameFile := copyLockSameFile
			copyLockSameFile = tc.sameFile
			defer func() { copyLockSameFile = prevSameFile }()
			dir := t.TempDir()
			path := filepath.Join(dir, "copy.db.copy-lock")

			releaseA, err := acquireCopyLock(path)
			require.NoError(t, err)
			// The first open after A's is B's: it stops there. C's open and
			// B's next ones go on.
			var opens atomic.Int32
			opened, resume := make(chan struct{}), make(chan struct{})
			testHookCopyLockOpened = func() {
				if opens.Add(1) == 1 {
					close(opened)
					<-resume
				}
			}
			defer func() { testHookCopyLockOpened = nil }()
			type result struct {
				release func()
				err     error
			}
			b := make(chan result, 1)
			go func() {
				release, err := acquireCopyLock(path)
				b <- result{release, err}
			}()
			<-opened
			releaseA()
			releaseC, err := acquireCopyLock(path)
			require.NoError(t, err)
			close(resume)

			var r result
			select {
			case r = <-b:
			case <-time.After(time.Minute):
				t.Fatal("B waits")
			}
			if r.err == nil {
				r.release()
			}
			assert.ErrorIs(t, r.err, ErrBusy, "B holds the lock while C does")
			if runtime.GOOS != "windows" {
				// B's lock of the removed file was granted, and the check
				// sent B back to the path.
				assert.Equal(t, int32(3), opens.Load())
			}
			releaseC()
			assert.Empty(t, dirNames(t, dir))
		})
	}
}

// A lock file's name that holds what a copy does not leave there, a
// directory, a symbolic link or, where the link count is known, a file with
// two links, is refused with errReservedNameAlias: it is neither opened,
// written nor removed. Each can be another name of a file something has
// open, and the byte an empty lock file gets would go to that file.
func TestCopyLock_RefusesAlias(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "target")
	require.NoError(t, os.WriteFile(target, nil, 0o644))
	sub := filepath.Join(dir, "dir.copy-lock")
	require.NoError(t, os.Mkdir(sub, 0o755))
	refused := []string{sub}
	if link := filepath.Join(dir, "symlink.copy-lock"); os.Symlink(target, link) == nil {
		refused = append(refused, link)
	} else {
		t.Log("no symbolic link")
	}
	hard := filepath.Join(dir, "hardlink.copy-lock")
	require.NoError(t, os.Link(target, hard))
	if fi, err := os.Lstat(hard); err == nil {
		if _, ok := linkCount(fi); ok {
			refused = append(refused, hard)
		}
	}
	before := dirNames(t, dir)
	for _, name := range refused {
		release, err := acquireCopyLock(name)
		if err == nil {
			release()
		}
		assert.ErrorIs(t, err, errReservedNameAlias, name)
		assert.ErrorContains(t, err, "the lock file "+name)
	}
	assert.Equal(t, before, dirNames(t, dir), "nothing is removed")
	fi, err := os.Stat(target)
	require.NoError(t, err)
	assert.Zero(t, fi.Size(), "nothing is written through a link")
}

// A lock file that another copy creates, removes or replaces with a lock
// file of its own between the Lstat and the open, as a copy coming or
// leaving does, is looked at again, and the lock is taken: what was opened
// is a regular file with one link, and a change of the name is no reason to
// fail. (On Windows os.Lstat reads a regular file's identity only when it is
// compared, by its path, so a file replaced before the open passes for the
// one the Lstat saw, and is locked at once.)
func TestCopyLock_NameChangesUnderTheOpen(t *testing.T) {
	for _, change := range []string{"created", "removed", "replaced"} {
		t.Run(change, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "copy.db.copy-lock")
			if change != "created" {
				require.NoError(t, os.WriteFile(path, []byte("left"), 0o644))
			}
			lstats := 0
			testHookReservedLstat = func(p string) {
				if lstats++; lstats != 1 {
					return
				}
				switch change {
				case "created":
					require.NoError(t, os.WriteFile(p, []byte("other"), 0o644))
				case "removed":
					require.NoError(t, os.Remove(p))
				default:
					// Made while the original still exists, so it cannot
					// get the original's identity, as a file created after
					// the original's removal can on a filesystem that
					// reuses the freed inode at once.
					require.NoError(t, os.WriteFile(p+".new", []byte("other"), 0o644))
					require.NoError(t, os.Rename(p+".new", p))
				}
			}
			defer func() { testHookReservedLstat = nil }()

			release, err := acquireCopyLock(path)
			require.NoError(t, err)
			if change != "replaced" || runtime.GOOS != "windows" {
				assert.Equal(t, 2, lstats, "the name is looked at again")
			}
			release()
			assert.Empty(t, dirNames(t, dir))
		})
	}
}

// An attempt that is denied the access is made again where a holder that
// leaves can be the reason, which is on Windows. Denied at every attempt, as a
// read-only lock file denies it for good, the call returns that error and not
// ErrBusy; denied for a while, it takes the lock; denied at some attempts
// and not at others, it is ErrBusy, which only a holder can make of it. On
// Unix nothing but a missing permission denies the access, and the first
// attempt is the last.
func TestCopyLock_Denied(t *testing.T) {
	readOnly := func(t *testing.T, path string) {
		require.NoError(t, os.WriteFile(path, []byte("left"), 0o400))
	}
	for _, tc := range []struct {
		name  string
		retry bool // as on Windows
		looks int
		look  func(t *testing.T, n int, path string)
		want  error // nil for the lock
	}{
		{"for good", true, copyLockAttempts, nil, fs.ErrPermission},
		{"for good, no retry", false, 1, nil, fs.ErrPermission},
		{"for a while", true, 3, func(t *testing.T, n int, path string) {
			if n == 3 {
				require.NoError(t, os.Chmod(path, 0o600))
			}
		}, nil},
		{"now and then", true, copyLockAttempts, func(t *testing.T, n int, path string) {
			switch n {
			case 1:
				require.NoError(t, os.Remove(path))
			case 2:
				readOnly(t, path)
			}
		}, ErrBusy},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "copy.db.copy-lock")
			readOnly(t, path)
			if f, err := os.OpenFile(path, os.O_RDWR, 0); err == nil {
				_ = f.Close()
				t.Skip("a read-only file opens for writing here, as for root")
			}
			prevErrs, prevPause := copyLockLeavingErrs, copyLockPause
			copyLockLeavingErrs, copyLockPause = nil, time.Microsecond
			if tc.retry {
				copyLockLeavingErrs = []error{fs.ErrPermission}
			}
			looks := 0
			testHookReservedLstat = func(p string) {
				if looks++; tc.look != nil {
					tc.look(t, looks, p)
				}
			}
			defer func() {
				copyLockLeavingErrs, copyLockPause = prevErrs, prevPause
				testHookReservedLstat = nil
			}()

			release, err := acquireCopyLock(path)
			assert.Equal(t, tc.looks, looks)
			if tc.want == nil {
				require.NoError(t, err)
				release()
				assert.Empty(t, dirNames(t, dir))
				return
			}
			require.ErrorIs(t, err, tc.want)
			if tc.want != ErrBusy {
				assert.NotErrorIs(t, err, ErrBusy)
			}
			assert.Equal(t, []string{"copy.db.copy-lock"}, dirNames(t, dir), "the file is not removed")
		})
	}
}

// stagingOpenAsDatabase finds the lock of an open database in both modes of
// the database file lock: shared between processes, a shared flock (Windows
// has no such mode and opens it kept in the process), and kept in the
// process, an exclusive lock. A closed database and a missing name are
// free. A directory, a symbolic link and, where the link count is known, a
// file with two links are refused with errReservedNameAlias, unopened: each
// can be another name of a file something has open.
func TestStagingOpenAsDatabase(t *testing.T) {
	dir := t.TempDir()
	for _, inProcess := range []bool{false, true} {
		path := filepath.Join(dir, fmt.Sprintf("inprocess-%v.db", inProcess))
		d, err := btree.Open(path, btree.Options{InProcess: inProcess})
		require.NoError(t, err)
		open, err := stagingOpenAsDatabase(path)
		require.NoError(t, err)
		assert.True(t, open, "open, InProcess=%v", inProcess)
		require.NoError(t, d.Close())
		open, err = stagingOpenAsDatabase(path)
		require.NoError(t, err)
		assert.False(t, open, "closed, InProcess=%v", inProcess)
	}
	open, err := stagingOpenAsDatabase(filepath.Join(dir, "missing"))
	require.NoError(t, err)
	assert.False(t, open)

	target := filepath.Join(dir, "target")
	require.NoError(t, os.WriteFile(target, []byte("target"), 0o644))
	refused := []string{dir}
	if link := filepath.Join(dir, "symlink"); os.Symlink(target, link) == nil {
		refused = append(refused, link)
	} else {
		t.Log("no symbolic link")
	}
	hard := filepath.Join(dir, "hardlink")
	require.NoError(t, os.Link(target, hard))
	if fi, err := os.Lstat(hard); err == nil {
		if _, ok := linkCount(fi); ok {
			refused = append(refused, hard)
		} else {
			open, err = stagingOpenAsDatabase(hard)
			require.NoError(t, err, "no link count on %s", runtime.GOOS)
			assert.False(t, open)
		}
	}
	for _, name := range refused {
		_, err = stagingOpenAsDatabase(name)
		assert.ErrorIs(t, err, errReservedNameAlias, name)
		assert.ErrorContains(t, err, "the staging file "+name)
	}
}

// A database open under the staging name, which is not the source, is no
// killed copy's leftover: the copy tries the lock an open database holds on
// its file before it removes anything there, and fails with ErrBusy,
// removing nothing; the database keeps its files and its commits. Once it
// is closed, it is a file under a reserved name like any other, and the
// next copy removes it.
func TestCopyToLatestFormat_StagingOpenAsDatabase(t *testing.T) {
	src, _ := openSource(t, nil)
	coll, err := src.CreateCollection(ctx, "docs")
	require.NoError(t, err)
	insertJSON(t, coll, `{"id":1}`)
	dir := t.TempDir()
	dstPath := filepath.Join(dir, "x")
	stage := dstPath + ".copy-staging"
	// The commits stay in the log, which the copy would remove too.
	conf := &Config{DisableAutoCheckpoint: true}
	other, err := Open(ctx, stage, conf)
	require.NoError(t, err)
	closed := false
	defer func() {
		if !closed {
			_ = other.Close()
		}
	}()
	oc, err := other.CreateCollection(ctx, "other")
	require.NoError(t, err)
	insertJSON(t, oc, `{"id":1}`, `{"id":2}`)
	before := dirNames(t, dir)

	report, err := CopyToLatestFormat(ctx, src, dstPath, nil)
	require.ErrorIs(t, err, ErrBusy)
	assert.ErrorContains(t, err, "the staging file "+stage+" is open as a database")
	assert.Zero(t, report)
	assert.Equal(t, before, dirNames(t, dir), "the copy touches nothing")

	insertJSON(t, oc, `{"id":3}`)
	closed = true
	require.NoError(t, other.Close())
	reopened, err := Open(ctx, stage, conf)
	require.NoError(t, err)
	rc, err := reopened.OpenCollection(ctx, "other")
	require.NoError(t, err)
	n, err := rc.Count(ctx)
	require.NoError(t, err)
	assert.Equal(t, 3, n)
	require.NoError(t, reopened.Close())

	_, err = CopyToLatestFormat(ctx, src, dstPath, nil)
	require.NoError(t, err)
	assert.Equal(t, []string{"x"}, dirNames(t, dir))
	assertSameDatabase(t, src, openCopy(t, dstPath, nil))
}
