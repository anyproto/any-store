//go:build unix

package anystore

import (
	"os"
	"path/filepath"
)

// syncDir makes the creation, removal or rename of the file at path durable: it
// syncs the directory that holds path, as SQLite's unix VFS does after it
// deletes a file with dirSync set (unixDelete, os_unix.c:6853-6866 at
// version-3.52.0). Unlike there a directory that does not open is an error: the
// caller has to know that the name may not survive a power loss.
//
// On Darwin it is F_FULLFSYNC, by os.File.Sync, where SQLite has a plain fsync
// (os_unix.c:6858). That makes no name durable on APFS and HFS+: a power loss undoes
// a rename until the file system writes it out by itself, which took up to 30 s where
// it was measured (macOS 27).
func syncDir(path string) error {
	dir, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}
