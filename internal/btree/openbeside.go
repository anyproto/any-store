package btree

import "os"

// openBeside opens a file that has its name from the database: the creation journal,
// the log or the log's index. A symbolic link at the name is refused, where the system
// can do that. Through a link the content would go beside another database, which would
// take it for its own.
// DRIFT: the database file itself is opened without O_NOFOLLOW, because its name is not resolved before. See docs/btree/NOTES.md#drift-2026-11-23-1-full-pathname-follows-no-symbolic-link
// ~ the openFlags of unixOpen (os_unix.c:6669) and unixOpenSharedMemory (os_unix.c:5033)
func openBeside(name string, flag int, perm os.FileMode) (fileHandle, error) {
	return osOpenFile(name, flag|noFollow, perm)
}
