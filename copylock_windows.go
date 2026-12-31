//go:build windows

package anystore

import (
	"os"

	"github.com/anyproto/any-store/v2/internal/btree"
)

// releaseCopyLock closes the lock file, which drops the lock, and then
// removes it: Windows does not delete a file that a handle without
// FILE_SHARE_DELETE has open, and os.OpenFile opens without it. For the same
// reason the removal cannot take the file from under a caller that has
// opened it meanwhile: it fails, and the file stays for that caller, who
// holds or is about to take the lock.
func releaseCopyLock(lock *btree.FileLock, path string) {
	lock.Close()
	_ = os.Remove(path)
}

// syncLockFile flushes the byte withContentStat wrote.
func syncLockFile(f *os.File) error { return f.Sync() }

// reservedOpenFlags: Windows has no flag for an open that does not follow
// a symbolic link. One put at a lock file's or the staging file's name after
// its Lstat is opened, and then refused as another file than the Lstat saw
// (openReserved and its callers), before it is locked or written; a name
// that named nothing is created exclusively, which a symbolic link put
// there fails. The open and close drop no lock of another handle: a
// LockFileEx lock belongs to the handle that took it.
const reservedOpenFlags = 0

// linkCount does not report the number of links on Windows: os.FileInfo
// does not carry it there (openReserved).
func linkCount(os.FileInfo) (uint64, bool) { return 0, false }
