package anystore

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/windows"
)

// What a holder that removes its lock file gives to the others, held still:
// the open handle of the delete, which refuses their open, and then the mark
// for deletion, which denies even a look at the name. Once the holder is
// through the lock is taken; a file that somebody keeps open for deletion ends
// the call with ErrBusy.
func TestCopyLock_HolderLeaving(t *testing.T) {
	// deleting opens the file as DeleteFile does and, with marked, marks it.
	deleting := func(t *testing.T, path string, marked bool) (h windows.Handle) {
		require.NoError(t, os.WriteFile(path, []byte("left"), 0o644))
		name, err := windows.UTF16PtrFromString(path)
		require.NoError(t, err)
		h, err = windows.CreateFile(name, windows.DELETE,
			windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE,
			nil, windows.OPEN_EXISTING, windows.FILE_ATTRIBUTE_NORMAL, 0)
		require.NoError(t, err)
		if marked {
			yes := byte(1) // FILE_DISPOSITION_INFO.DeleteFile
			require.NoError(t, windows.SetFileInformationByHandle(h, windows.FileDispositionInfo, &yes, 1))
		}
		return h
	}
	for _, tc := range []struct {
		name   string
		marked bool
		err    error
	}{
		{"open for deletion", false, windows.ERROR_SHARING_VIOLATION},
		{"marked for deletion", true, windows.ERROR_ACCESS_DENIED},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "copy.db.copy-lock")
			h := deleting(t, path, tc.marked)
			_, again, err := tryCopyLock(path)
			assert.ErrorIs(t, err, tc.err)
			assert.True(t, again)

			closed := make(chan error, 1)
			time.AfterFunc(5*copyLockPause, func() { closed <- windows.CloseHandle(h) })
			release, err := acquireCopyLock(path)
			require.NoError(t, <-closed)
			require.NoError(t, err)
			release()
			assert.Empty(t, dirNames(t, dir))
		})
	}

	t.Run("kept open for deletion", func(t *testing.T) {
		prev := copyLockPause
		copyLockPause = time.Microsecond
		defer func() { copyLockPause = prev }()
		path := filepath.Join(t.TempDir(), "copy.db.copy-lock")
		h := deleting(t, path, false)
		defer func() { _ = windows.CloseHandle(h) }()
		_, err := acquireCopyLock(path)
		require.ErrorIs(t, err, ErrBusy)
	})
}
