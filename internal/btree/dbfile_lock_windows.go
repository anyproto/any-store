//go:build windows

package btree

import (
	"errors"
	"fmt"

	"golang.org/x/sys/windows"
)

// platformDBLock returns the lock of Windows. mmap-backed WAL-index SHM is
// unavailable there, so any-store forces InProcess=true for file-backed databases
// (db.go via hasMmapShm=false), and only the exclusive lock is used.
func platformDBLock() dbFileLock { return handleLock{} }

// handleLock is a LockFileEx lock over the whole file. It belongs to the handle,
// and closing the handle releases it.
//
// In-process mode is single-process only (heap SHM is process-local), so on open
// it takes a non-blocking EXCLUSIVE lock. A second process opening the same
// database is rejected (mapped to ErrBusy -> ErrInProcessLocked by the caller)
// instead of silently corrupting through a separate heap SHM.
type handleLock struct{}

func (handleLock) shared(fileHandle) error { return nil }
func (handleLock) unlock(fileHandle) error { return nil }
func (handleLock) holder(fileHandle) int   { return 0 }
func (handleLock) perProcess() bool        { return false }

func (handleLock) exclusive(f fileHandle) error {
	if f == nil {
		return fmt.Errorf("btree: dbfile lock: nil fd")
	}
	// Lock the entire 64-bit file range, non-blocking + exclusive.
	err := windows.LockFileEx(
		windows.Handle(f.Fd()),
		windows.LOCKFILE_EXCLUSIVE_LOCK|windows.LOCKFILE_FAIL_IMMEDIATELY,
		0,
		0xFFFFFFFF, // bytesLow
		0xFFFFFFFF, // bytesHigh
		&windows.Overlapped{},
	)
	if err != nil {
		// Another handle (this or another process) holds an overlapping lock.
		if errors.Is(err, windows.ERROR_LOCK_VIOLATION) || errors.Is(err, windows.ERROR_IO_PENDING) {
			return ErrBusy
		}
		return fmt.Errorf("btree: LockFileEx: %w", err)
	}
	return nil
}
