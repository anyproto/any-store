//go:build js && wasm

package btree

// tempInMemory: the temporary database has no file, SQLITE_TEMP_STORE=3. The
// file systems under a js/wasm build cannot remove a file that is open.
// DRIFT: not a setting, and only on this platform. See docs/btree/NOTES.md#drift-2026-12-25-1-vacuum-temporary-file
const tempInMemory = true

const tempFileFlags = 0

func systemTempDirs() []string { return nil }
