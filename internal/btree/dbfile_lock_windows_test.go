package btree

import (
	"io"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/windows"
)

// The file of an open database can be read through any handle. The lock of another process
// is refused beside it, that of a version up to v2.7.0 included, whose lock covered bytes 0
// to 2^64-2, and the open is refused beside either.
func TestDBFileLock_BehindTheData(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.db")
	db, err := testOpen(t, path, DefaultOptions())
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	other, err := os.OpenFile(path, os.O_RDWR, 0)
	require.NoError(t, err)
	t.Cleanup(func() { _ = other.Close() })
	oldLock := func() error {
		return windows.LockFileEx(windows.Handle(other.Fd()),
			windows.LOCKFILE_EXCLUSIVE_LOCK|windows.LOCKFILE_FAIL_IMMEDIATELY,
			0, math.MaxUint32, math.MaxUint32, new(windows.Overlapped))
	}

	data, err := io.ReadAll(other)
	require.NoError(t, err)
	require.Equal(t, referenceEmptyPage1(t, DefaultOptions()), data)
	require.ErrorIs(t, acquireExclusiveDBLock(other), ErrBusy)
	require.Error(t, oldLock())

	require.NoError(t, db.Close())
	require.NoError(t, oldLock())
	_, err = testOpen(t, path, DefaultOptions())
	require.ErrorIs(t, err, ErrInProcessLocked)
	require.NoError(t, other.Close())

	db, err = testOpen(t, path, DefaultOptions())
	require.NoError(t, err)
	require.NoError(t, db.IntegrityCheck())
}
