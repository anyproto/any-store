//go:build unix

package btree

import (
	"errors"
	"fmt"
	"runtime"
	"syscall"
)

// platformDBLock is the one place that chooses the kind of DB-file lock: a record
// lock on Android, a flock everywhere else.
//
// On some Android devices a flock outlives the close of the file, or the process,
// and the next open finds the database busy with nobody left to release it. A flock
// belongs to the open file description (flock(2)) and goes with the last reference
// to it. A record lock belongs to the process (fcntl_locking(2)) and goes with the
// process, killed or not, whoever still refers to the open file. SQLite takes record
// locks on every Unix (os_unix.c). Qt's QLockFile makes the same exception as here,
// because "Some versions of Android have known issues where flock does not function
// correctly" (qlockfile_unix.cpp, commit 3b8e8bd081c3). A plausible cause, read in
// published kernel sources and not confirmed on a device: while an app starts, the
// kernel takes references of its own to the files it reads (cgroup_workingset.c,
// workingset_pagecache_record).
//
// The other systems keep the flock. A process of an earlier release can have the
// database open there, and would not see a record lock (dbLock). On Android the
// processes that open an app's databases are the app's own, of one release.
//
// To end the exception for Android, return flockLock{} for it too. Links and the
// price of a record lock are in
// docs/btree/NOTES.md#drift-2026-12-30-1-the-db-file-lock-is-a-flock-and-on-android-a-record-lock
func platformDBLock() dbFileLock {
	if runtime.GOOS == "android" {
		return recordLock{}
	}
	return flockLock{}
}

// UseRecordLockForTest makes the databases of this process take record locks, as
// on Android, or flocks, until restore. Tests only: no database may be open.
func UseRecordLockForTest(on bool) (restore func()) {
	was := dbLock
	if on {
		dbLock = recordLock{}
	} else {
		dbLock = flockLock{}
	}
	return func() { dbLock = was }
}

var errNoLockFile = errors.New("btree: dbfile lock: nil fd")

// flockLock is a BSD flock. It belongs to the open file description: two
// descriptors opened apart exclude each other in one process too.
type flockLock struct{}

func (flockLock) shared(f fileHandle) error    { return flockNB(f, syscall.LOCK_SH) }
func (flockLock) exclusive(f fileHandle) error { return flockNB(f, syscall.LOCK_EX) }
func (flockLock) unlock(f fileHandle) error    { return flockNB(f, syscall.LOCK_UN) }
func (flockLock) holder(fileHandle) int        { return 0 }
func (flockLock) perProcess() bool             { return false }

// flockNB maps EWOULDBLOCK to ErrBusy so callers share the same BUSY handling they
// use for shm fcntl locks, and asks again after EINTR.
// ~ robust_flock (os_unix.c:2615-2619)
func flockNB(f fileHandle, how int) error {
	if f == nil {
		return errNoLockFile
	}
	for {
		err := syscall.Flock(int(f.Fd()), how|syscall.LOCK_NB)
		switch {
		case err == nil:
			return nil
		case errors.Is(err, syscall.EINTR):
			continue
		case errors.Is(err, syscall.EWOULDBLOCK):
			return ErrBusy
		default:
			return fmt.Errorf("btree: flock(%d): %w", how, err)
		}
	}
}

// recordLock is a POSIX record lock over the whole file. It belongs to the process
// and the file. A conversion is atomic, and a refused one keeps the lock held before.
type recordLock struct{}

func (recordLock) shared(f fileHandle) error    { return setRecordLock(f, syscall.F_RDLCK) }
func (recordLock) exclusive(f fileHandle) error { return setRecordLock(f, syscall.F_WRLCK) }
func (recordLock) unlock(f fileHandle) error    { return setRecordLock(f, syscall.F_UNLCK) }
func (recordLock) perProcess() bool             { return true }

func (recordLock) holder(f fileHandle) int {
	if f == nil {
		return 0
	}
	l := syscall.Flock_t{Type: syscall.F_WRLCK}
	if err := syscall.FcntlFlock(f.Fd(), syscall.F_GETLK, &l); err != nil || l.Type == syscall.F_UNLCK || l.Pid <= 0 {
		return 0 // -1 for a lock of an open file description (F_OFD_SETLK)
	}
	return int(l.Pid)
}

// setRecordLock sets this process's lock on f to typ. The zero start and length
// are the whole file, however long it gets.
func setRecordLock(f fileHandle, typ int16) error {
	if f == nil {
		return errNoLockFile
	}
	for {
		err := syscall.FcntlFlock(f.Fd(), syscall.F_SETLK, &syscall.Flock_t{Type: typ})
		switch {
		case err == nil:
			return nil
		case errors.Is(err, syscall.EINTR):
			continue
		case errors.Is(err, syscall.EACCES), errors.Is(err, syscall.EAGAIN):
			return ErrBusy
		default:
			return fmt.Errorf("btree: fcntl(F_SETLK, %d): %w", typ, err)
		}
	}
}
