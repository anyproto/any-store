//go:build !windows && !(js && wasm)

package btree

import "os"

// tempInMemory: the temporary database has a file (tempfile_js.go).
const tempInMemory = false

// tempFileFlags are added to the flags a temporary file is opened with.
const tempFileFlags = 0

// systemTempDirs are the directories a temporary file is looked for a place
// in before the database's own: azTempDirs without SQLite's own settings
// (os_unix.c:6262-6290).
func systemTempDirs() []string {
	dirs := []string{"/var/tmp", "/usr/tmp", "/tmp"}
	if dir := os.Getenv("TMPDIR"); dir != "" {
		dirs = append([]string{dir}, dirs...)
	}
	return dirs
}
