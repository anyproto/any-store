//go:build js && wasm

package btree

// tempInMemory: the temporary database has no file, SQLITE_TEMP_STORE=3. The
// file systems under a js/wasm build cannot remove a file that is open.
const tempInMemory = true

const tempFileFlags = 0

func systemTempDirs() []string { return nil }
