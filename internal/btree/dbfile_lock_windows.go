//go:build windows

package btree

import (
	"errors"
	"fmt"
	"math"

	"golang.org/x/sys/windows"
)

// On Windows, mmap-backed WAL-index SHM is unavailable, so any-store forces
// InProcess=true for file-backed databases (db.go via hasMmapShm=false). The
// multi-process SHARED-lock protocol is therefore never exercised on Windows:
// acquireSharedDBLock / tryUpgradeDBLockExclusive / downgradeDBLockToShared /
// unlockDBFile are no-op stubs that must compile but never run.
//
// acquireExclusiveDBLock IS used: in-process mode is single-process only (heap
// SHM is process-local), so on open it takes a non-blocking EXCLUSIVE lock via
// LockFileEx, of a byte behind the data. A second process opening the same
// database is rejected (mapped to ErrBusy -> ErrInProcessLocked by the caller)
// instead of silently corrupting through a separate heap SHM. The lock is
// released when the file handle is closed (CloseHandle releases all of a
// handle's locks).

// dbLockOffset is where the locked byte is: behind the last page of the largest
// database there can be, 2^32-1 pages (page numbers are uint32) of 64 KiB. A lock
// on Windows is mandatory: no other handle can read or write a locked byte, and with
// data in the range no backup program could read an open database.
//
// Up to v2.7.0 the lock covered bytes 0 to 2^64-2. This byte is one of them, so such
// a version and this one still keep each other out. And it is below 2^63, as a file
// server can keep the offset of a lock as a signed number.
//
// DRIFT: SQLite locks 512 bytes at 1 GiB and keeps no data in their page (os.h:143-166); here that page holds data, so the lock lies behind all of it. See docs/btree/NOTES.md#drift-2026-12-30-1-windows-locks-a-byte-behind-the-data
const dbLockOffset = (1 << 32) * MaxPageSize

func acquireSharedDBLock(_ fileHandle) error               { return nil }
func tryUpgradeDBLockExclusive(_ fileHandle) (bool, error) { return true, nil }
func downgradeDBLockToShared(_ fileHandle) error           { return nil }
func unlockDBFile(_ fileHandle) error                      { return nil }

func acquireExclusiveDBLock(fd fileHandle) error {
	if fd == nil {
		return fmt.Errorf("btree: dbfile lock: nil fd")
	}
	err := windows.LockFileEx(
		windows.Handle(fd.Fd()),
		windows.LOCKFILE_EXCLUSIVE_LOCK|windows.LOCKFILE_FAIL_IMMEDIATELY,
		0,
		1, // bytesLow
		0, // bytesHigh
		&windows.Overlapped{Offset: dbLockOffset & math.MaxUint32, OffsetHigh: dbLockOffset >> 32},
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
