//go:build unix || wasip1

package btree

import (
	"errors"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"syscall"
)

// dirSync is SQLite's UNIXFILE_DIRSYNC flag for one open file: unixOpen sets
// it on a descriptor it opens with the create flag as a main journal, a super
// journal or a WAL (isNewJrnl, os_unix.c:6569-6573; os_unix.c:6777), and the
// descriptor's first unixSync consumes it by syncing the directory after the
// file (os_unix.c:3936-3954). The flag is the descriptor's, not the file's:
// every descriptor so opened syncs the directory once, whether or not its open
// created the file, so a name that some other descriptor created and never
// synced is durable before anything synced through this one is relied on.
type dirSync struct {
	pending atomic.Bool
	mu      sync.Mutex
	// dir is the directory to sync: the one of the name the file was
	// opened by (databaseDir).
	dir string
}

// set marks the file, opened as path, as opened with the create flag. The
// directory to sync is taken from path, as unixSync takes it from the name
// the file was opened by (osOpenDirectory(pFile->zPath, &dirfd),
// os_unix.c:3945): a pager opens its journal and its WAL by names built from
// the database's full name (FullPathname).
func (d *dirSync) set(path string) {
	d.dir = databaseDir(path)
	d.pending.Store(true)
}

// sync is unixSync for f: f is synced, and then, on the first sync since
// set, its directory. A failed sync of f returns before the directory and
// leaves the flag set, as unixSync returns early (os_unix.c:3930-3935).
// Callers that race to the first sync all wait for the directory sync: none
// returns before it is done.
func (d *dirSync) sync(f fileHandle) error {
	if err := fdatasync(f); err != nil {
		return err
	}
	if d.pending.Load() {
		d.mu.Lock()
		if d.pending.Load() {
			_, _ = syncDir(d.dir, false)
			d.pending.Store(false)
		}
		d.mu.Unlock()
	}
	return nil
}

// dirSyncs says that the sync of a directory can be relied on here. Not on wasip1,
// where the host may have none and answer as if a file were closed. A variable for the
// tests.
var dirSyncs = runtime.GOOS != "wasip1"

// removed syncs the directory after the file's name was removed: the dirSync of
// unixDelete (os_unix.c:6853-6866). As there a sync that fails is an error, and a
// directory that does not open is none. Nor is one that cannot be synced (noDirSync).
//
// On Darwin the sync is a full one, because a plain fsync of a directory does nothing on
// APFS and HFS+. Where the directory cannot have it, f does, an open file in there: on
// these two that made the names durable as well. No file system that refuses the
// directory's was tried.
// DRIFT: F_FULLFSYNC on Darwin, where unixDelete has a plain fsync; no error where a directory cannot be synced, but one where no descriptor is left to open it. See docs/btree/NOTES.md#drift-2026-11-21-7-creation-journal
func (d *dirSync) removed(f fileHandle) error {
	synced, err := syncDir(d.dir, true)
	if !synced && err == nil && (runtime.GOOS == "darwin" || runtime.GOOS == "ios") {
		return fdatasync(f)
	}
	return err
}

// noDirSync reports whether err, which the sync of a directory gave, says that there is
// no such sync. Any other error says that it failed.
//   - EINVAL: a kind of file that cannot be synced (fsync(2) of Linux and Darwin).
//   - ENOTTY, ENOTSUP and EINVAL are what Darwin's kernel takes for "the underlying
//     filesystem doesn't support it" when a file system refuses F_BARRIERFSYNC, which
//     it is asked in the same way as F_FULLFSYNC (sys_fcntl_nocancel in xnu).
//   - EOPNOTSUPP and ENOSYS are, with ENOTSUP, Go's errors.ErrUnsupported.
//
// EBADF is a failure: Darwin gives it once the volume is gone.
// EROFS is a failure, though fsync(2) of Linux has it beside EINVAL: a name was removed
// just before, so the file system has become read-only since, as after an error.
func noDirSync(err error) bool {
	switch err {
	case syscall.EINVAL, syscall.ENOTTY, syscall.ENOTSUP, syscall.ENOSYS:
		return true
	}
	return err == syscall.EOPNOTSUPP // on most platforms ENOTSUP
}

// syncDir fsyncs the directory dir, which makes the names created and removed
// in it so far durable. It returns false for a directory that does not open, which is no
// error (osOpenDirectory's SQLITE_CANTOPEN becomes SQLITE_OK, os_unix.c:3949-3951)
// unless the descriptors have run out, and for one that cannot be synced (noDirSync).
// unixSync looks at no error of the fsync ("Many systems (examples: AIX) are unable to
// fsync a directory, so ignore errors on the fsync", os_unix.c:3937-3939), nor does
// dirSync.sync. The sync is a plain fsync, F_FULLFSYNC not even on Darwin, as
// full_fsync with fullSync 0 is (os_unix.c:3947), unless full is set. SQLite's
// unix VFS serves its WASI builds too and keeps the directory sync there
// (os_unix.c:326-330); whether a WASI host makes a directory's fd_sync durable
// is the host's.
func syncDir(dir string, full bool) (synced bool, err error) {
	d, err := os.Open(dir)
	if errors.Is(err, syscall.EMFILE) || errors.Is(err, syscall.ENFILE) {
		return false, err
	}
	if err != nil {
		return false, nil
	}
	defer d.Close()
	for {
		if full {
			err = fullFsync(int(d.Fd()))
		} else {
			err = syscall.Fsync(int(d.Fd()))
		}
		if err != syscall.EINTR {
			break
		}
	}
	if h := testSyncDirHook; h != nil && err == nil {
		err = h(d, full)
	}
	if noDirSync(err) {
		return false, nil
	}
	return err == nil, err
}
