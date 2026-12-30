//go:build windows

package anystore

import (
	"errors"
	"os"

	"golang.org/x/sys/windows"
)

// copyLeavingErrs are the errors a copy that removes its lock file or its
// staging files gives to the others (pastLeavingCopy). The delete opens the
// file, and no open that does not share the file for deletion, as
// os.OpenFile's does not, is granted beside that one:
// ERROR_SHARING_VIOLATION. Once the file is marked for deletion the name is
// there and can be neither opened nor looked at until the delete has closed
// the file: ERROR_ACCESS_DENIED, which stands for STATUS_DELETE_PENDING
// there.
var copyLeavingErrs = []error{
	windows.ERROR_SHARING_VIOLATION,
	windows.ERROR_ACCESS_DENIED,
}

// lockFileExclusive takes an exclusive lock on f without waiting.
// LockFileEx locks belong to the handle, so two calls in one process exclude
// each other as two processes do. The lock covers bytes 0 to 2^64-2, all that
// one call can, and so the range an open database locks, in every version
// (internal/btree/dbfile_lock_windows.go). Such a lock also keeps other
// handles from reading the file: nobody reads a lock file, and a staging file
// is let go at once.
func lockFileExclusive(f *os.File) error {
	err := windows.LockFileEx(
		windows.Handle(f.Fd()),
		windows.LOCKFILE_EXCLUSIVE_LOCK|windows.LOCKFILE_FAIL_IMMEDIATELY,
		0,
		0xFFFFFFFF, // bytesLow
		0xFFFFFFFF, // bytesHigh
		&windows.Overlapped{},
	)
	if err != nil {
		if errors.Is(err, windows.ERROR_LOCK_VIOLATION) || errors.Is(err, windows.ERROR_IO_PENDING) {
			return ErrBusy
		}
		return &os.PathError{Op: "LockFileEx", Path: f.Name(), Err: err}
	}
	return nil
}

// releaseCopyLock closes the lock file, which drops the lock, and then
// removes it: Windows does not delete a file that a handle without
// FILE_SHARE_DELETE has open, and os.OpenFile opens without it. For the same
// reason the removal cannot take the file from under a caller that has
// opened it meanwhile: it fails, and the file stays for that caller, who
// holds or is about to take the lock. A caller that comes while the removal
// is at work gets one of copyLeavingErrs, and looks again.
func releaseCopyLock(f *os.File, path string) {
	_ = f.Close()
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
