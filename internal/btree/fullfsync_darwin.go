//go:build darwin

package btree

import "golang.org/x/sys/unix"

// fullFsync is full_fsync with fullSync set (os_unix.c:3817) without the plain fsync after
// an error (os_unix.c:3829), which can succeed for a directory and do nothing.
// os.File.Sync has one too, after ENOTSUP.
// DRIFT: no plain fsync after an error of F_FULLFSYNC. See docs/btree/NOTES.md#drift-2026-11-21-7-creation-journal
func fullFsync(fd int) error {
	_, err := unix.FcntlInt(uintptr(fd), unix.F_FULLFSYNC, 0)
	return err
}
