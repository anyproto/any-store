package btree

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
)

// DB-file lock protocol
// =====================
//
// SQLite's WAL-mode close protocol (wal.c:2487-2551 sqlite3WalClose) acquires
// an EXCLUSIVE lock on the database file before unlinking the shm. New openers
// take SHARED on the DB file first, which blocks against the closer's
// EXCLUSIVE — serializing "last-client-unlink" vs. "new-opener-attach" at the
// DB-file lock level.
//
// any-store used to handle this via SHM dead-man-switch (DMS) alone, which
// left a narrow orphan-inode window (see docs/btree/NOTES.md §SHM open/close protocol
// drift). The pager takes SQLite's approach, with a lock over the whole file
// instead of SQLite's byte ranges.
//
// Simplified state machine (vs. SQLite's 5-state NO/SHARED/RESERVED/PENDING/
// EXCLUSIVE): WAL mode only needs NO / SHARED / EXCLUSIVE. RESERVED and
// PENDING exist in SQLite to support rollback-journal mode and don't apply
// here.

// dbFileLock is a kind of lock on a whole database file. No call waits.
type dbFileLock interface {
	// shared and exclusive take the lock, or convert the one f holds, and
	// return ErrBusy if another holder is in the way.
	shared(f fileHandle) error
	exclusive(f fileHandle) error
	// unlock drops the lock f holds, if any.
	unlock(f fileHandle) error
	// holder returns the ID of a process whose lock is in the way of an
	// exclusive one, or 0 if there is none or the system does not tell.
	holder(f fileHandle) int
	// perProcess reports whether the lock belongs to the process and not to
	// the open file. This process then never meets its own lock, and closing
	// any descriptor of the file drops it: see closeSecond.
	perProcess() bool
}

// dbLock is the kind of lock in use. platformDBLock is the one place that
// chooses it. It is not an option of a database: all processes that have a file
// open must use the same kind, because on Linux a flock and a record lock do not
// see each other, and with two kinds each process would take itself for the last
// client of a database the other one still writes to. A variable for tests only
// (UseRecordLockForTest).
var dbLock = platformDBLock()

// upgradeDBLock asks for the exclusive lock in place of the shared one f holds.
// It returns true if the caller is the only holder now, so that it is safe to
// unlink the shm and to truncate the WAL, and false if another holder is in the
// way. A flock can be lost in a refused conversion (flock(2)), a record lock is not.
func upgradeDBLock(f fileHandle) (bool, error) {
	err := dbLock.exclusive(f)
	if errors.Is(err, ErrBusy) {
		return false, nil
	}
	return err == nil, err
}

// lockHolder names, for an error message, the process that has the lock on f, if
// the system tells.
func lockHolder(f fileHandle) string {
	if pid := dbLock.holder(f); pid != 0 {
		return fmt.Sprintf(", held by process %d", pid)
	}
	return ""
}

// openDBsMu makes the close of a second descriptor (closeSecond) one step with
// the look whether its file is open: an entry is added and removed under it, and
// a handle has its entry before it takes its lock.
var openDBsMu sync.Mutex

// enterOpenDBs adds p to openDBs under key, unless another handle is there.
func enterOpenDBs(key string, p *pager) bool {
	openDBsMu.Lock()
	defer openDBsMu.Unlock()
	_, loaded := openDBs.LoadOrStore(key, p)
	return !loaded
}

// closeSecond closes f, a descriptor of a database file which holds no lock and
// is not the one an open handle uses: that of a look at the header, or of an open
// that was refused. If this process has the database open and its lock is
// perProcess, the close would drop that lock. f then goes to the handle, which
// closes it with its own (leaveOpenDBs).
//
// Everything that opens a file that can be a database, and is not the pager's
// own descriptor, closes it here.
// ~ unixClose, setPendingFd (os_unix.c:2356-2364, 2101-2109)
func closeSecond(f fileHandle) error {
	if !dbLock.perProcess() {
		return f.Close()
	}
	openDBsMu.Lock()
	defer openDBsMu.Unlock()
	if info, err := f.Stat(); err == nil {
		if key, ok := fileIdentityKey(info); ok {
			if owner, ok := openDBs.Load(key); ok {
				p := owner.(*pager)
				p.secondFiles = append(p.secondFiles, f)
				return nil
			}
		}
	}
	return f.Close()
}

// closeFile unlocks the database file and closes it.
//
// It is unlocked first, as in unixClose (os_unix.c:2348): a flock goes only with
// the last reference to the open file, and that need not be this descriptor. A
// child process between its fork and its exec has one too, and some Android
// kernels keep one for a while (recordLock).
//
// A file whose open was refused, because this process has it open, has no entry
// in openDBs and no lock here: its close leaves the other handle's lock alone.
func (p *pager) closeFile() error {
	f := p.file
	if f == nil {
		return nil
	}
	p.file = nil
	if p.registryKey == "" {
		return closeSecond(f)
	}
	_ = dbLock.unlock(f)
	return f.Close()
}

// leaveOpenDBs removes the handle's entry from openDBs, after closeFile. Only its
// own entry goes: after ResetOpenRegistry a newer handle may hold the same key.
// The descriptors closeSecond left to the handle are closed before that, while no
// other handle of this process can have a lock on the file.
// ~ closePendingFds (os_unix.c:1471-1483)
func (p *pager) leaveOpenDBs() {
	if p.registryKey == "" {
		return
	}
	openDBsMu.Lock()
	defer openDBsMu.Unlock()
	for _, f := range p.secondFiles {
		_ = f.Close()
	}
	p.secondFiles = nil
	openDBs.CompareAndDelete(p.registryKey, p)
	p.registryKey = ""
}

// enterProbe enters p in openDBs with the file it has open, as an open does. It is
// for a look at a file under its lock by a pager that is no handle: with a perProcess
// lock the look would else change, and then drop, the lock of a handle of this
// process. It returns ErrDatabaseOpen if there is one.
func (p *pager) enterProbe() error {
	abs, err := filepath.Abs(p.path)
	if err != nil {
		return fmt.Errorf("btree: cannot resolve path: %w", err)
	}
	fi, err := p.file.Stat()
	if err != nil {
		return err
	}
	p.unstableVolume = emptyFileInodeUnstable(p.file)
	key := registryKey(fi, abs, p.unstableVolume)
	if !enterOpenDBs(key, p) {
		return ErrDatabaseOpen
	}
	p.registryKey = key
	return nil
}

// openInThisProcess reports whether this process has the database at path open, or is
// opening it, so that pager.open would refuse it. It opens nothing. On a volume where
// an open waits for the one before it (unstableOpenMu) it reports false: that one can
// fail, and pager.open tells after the wait.
func openInThisProcess(path string) bool {
	key, err := openRegistryKey(path)
	if err != nil {
		return false
	}
	owner, ok := openDBs.Load(key)
	return ok && !owner.(*pager).unstableVolume
}

// OpenAsDatabase reports whether this process or another one has the file open as
// a database, and closes f, a descriptor of it that is open for writing. An open
// database has an entry in openDBs, and a lock on its file from before it reads it
// until it closes it.
func OpenAsDatabase(f *os.File) (bool, error) {
	p := &pager{path: f.Name(), file: f}
	defer func() {
		_ = p.closeFile()
		p.leaveOpenDBs()
	}()
	err := p.enterProbe()
	if err == nil {
		err = dbLock.exclusive(f)
	}
	if errors.Is(err, ErrDatabaseOpen) || errors.Is(err, ErrBusy) {
		return true, nil
	}
	return false, err
}
