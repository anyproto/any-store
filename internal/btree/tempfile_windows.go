//go:build windows

package btree

import "os"

// tempInMemory: the temporary database has a file (tempfile_js.go).
const tempInMemory = false

// tempFileFlags are added to the flags a temporary file is opened with:
// FILE_FLAG_DELETE_ON_CLOSE, as winOpen gives a file to be deleted
// (os_win.c:5425-5432), because Windows does not remove an open one. The os
// package passes the file flags in the open flags on to CreateFile, but no
// attributes: FILE_ATTRIBUTE_TEMPORARY and _HIDDEN are missing.
// DRIFT: these two attributes. See docs/btree/NOTES.md#drift-2026-12-25-1-vacuum-temporary-file
const tempFileFlags = 0x04000000

// systemTempDirs are the directories a temporary file is looked for a place
// in before the database's own: GetTempPath's, as in winGetTempname
// (os_win.c:5036-5234).
func systemTempDirs() []string {
	return []string{os.TempDir()}
}
