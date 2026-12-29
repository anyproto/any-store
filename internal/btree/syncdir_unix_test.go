//go:build unix

package btree

import (
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"
)

// The directory a WAL's first sync syncs is the one the database was opened
// in. A database opened by a relative path, and a working directory that
// changes before the first commit: the commit syncs the database's
// directory, not the new working directory.
func TestDirSync_DirectoryIsTheOneResolvedAtOpen(t *testing.T) {
	home, elsewhere := t.TempDir(), t.TempDir()
	homeInfo, err := os.Stat(home)
	require.NoError(t, err)
	var synced []os.FileInfo
	testSyncDirHook = func(d *os.File, _ bool) error {
		info, err := d.Stat()
		require.NoError(t, err)
		synced = append(synced, info)
		return nil
	}
	t.Cleanup(func() { testSyncDirHook = nil })

	t.Chdir(home)
	opts := DefaultOptions()
	opts.NoCommitSync = false
	db, err := testOpen(t, "test.db", opts)
	require.NoError(t, err)
	defer func() { _ = db.Close() }()
	require.Len(t, synced, 1, "setup: the creation journal's directory sync")

	t.Chdir(elsewhere)
	createPutRow(t, db, "one")
	require.Len(t, synced, 2, "the WAL's first sync syncs its directory")
	for _, info := range synced {
		require.True(t, os.SameFile(homeInfo, info), "a directory other than the database's was synced")
	}
	require.FileExists(t, filepath.Join(home, "test.db-wal"))
}

// The database, its creation journal and its WAL are opened by the full name
// resolved once. A working directory that changes after the resolution and
// before the database file is opened: every file is in the directory the
// name was resolved against, that directory is the one synced, and the new
// working directory gets nothing.
func TestOpen_ChdirBeforeTheFilesOpenKeepsThemInTheResolvedDirectory(t *testing.T) {
	home, elsewhere := t.TempDir(), t.TempDir()
	homeInfo, err := os.Stat(home)
	require.NoError(t, err)
	var synced []os.FileInfo
	testSyncDirHook = func(d *os.File, _ bool) error {
		info, err := d.Stat()
		require.NoError(t, err)
		synced = append(synced, info)
		return nil
	}
	t.Cleanup(func() { testSyncDirHook = nil })

	t.Chdir(home)
	var journalAtHome, journalElsewhere bool
	testOpenStageHook = func(_ *pager, stage string) {
		switch stage {
		case "before-lock":
			require.NoError(t, os.Chdir(elsewhere))
		case "journal-opened":
			_, err := os.Stat(filepath.Join(home, "test.db"+creationJournalSuffix))
			journalAtHome = err == nil
			_, err = os.Stat(filepath.Join(elsewhere, "test.db"+creationJournalSuffix))
			journalElsewhere = err == nil
		}
	}
	t.Cleanup(func() { testOpenStageHook = nil })
	opts := DefaultOptions()
	opts.NoCommitSync = false
	db, err := testOpen(t, "test.db", opts)
	testOpenStageHook = nil
	require.NoError(t, err)
	defer func() { _ = db.Close() }()
	require.True(t, journalAtHome, "the creation journal was not created in the database's directory")
	require.False(t, journalElsewhere, "the creation journal was created in the working directory changed to")
	createPutRow(t, db, "one")

	require.FileExists(t, filepath.Join(home, "test.db"))
	require.FileExists(t, filepath.Join(home, "test.db-wal"))
	entries, err := os.ReadDir(elsewhere)
	require.NoError(t, err)
	require.Empty(t, entries, "a file was opened in the working directory changed to")
	require.Len(t, synced, 2, "the creation journal's directory sync and the WAL's")
	for _, info := range synced {
		require.True(t, os.SameFile(homeInfo, info), "a directory other than the database's was synced")
	}

	files, err := db.OpenFiles()
	require.NoError(t, err)
	fi, err := os.Stat(files.Path)
	require.NoError(t, err)
	require.True(t, os.SameFile(fi, files.DB), "OpenFiles.Path does not name the open database file")
}

// A file system that has no sync for a directory says so, which is no error. On Darwin
// /dev refuses the full sync alone: the plain one succeeds and does nothing.
func TestSyncDir_FileSystemHasNone(t *testing.T) {
	dir := map[string]string{"darwin": "/dev", "linux": "/proc"}[runtime.GOOS]
	if dir == "" {
		t.Skip("no such directory is known here")
	}
	synced, err := syncDir(dir, true)
	require.NoError(t, err)
	require.False(t, synced)
}

// Only the errors that say that there is no such sync are none.
func TestSyncDir_Errors(t *testing.T) {
	var synced *os.File
	var result syscall.Errno
	testSyncDirHook = func(d *os.File, _ bool) error {
		synced = d
		return result
	}
	defer func() { testSyncDirHook = nil }()
	none := []syscall.Errno{syscall.EINVAL, syscall.ENOTTY, syscall.ENOTSUP, syscall.EOPNOTSUPP, syscall.ENOSYS}
	dir := t.TempDir()
	for result = 1; result < 150; result++ {
		ok, err := syncDir(dir, false)
		require.False(t, ok, result)
		if slices.Contains(none, result) {
			require.NoError(t, err)
		} else {
			require.ErrorIs(t, err, result)
		}
		require.ErrorIs(t, synced.Close(), os.ErrClosed)
	}
}

// A process with no descriptor left has not synced the directory.
func TestSyncDir_NoDescriptorLeft(t *testing.T) {
	dir := t.TempDir()
	var limit syscall.Rlimit
	require.NoError(t, syscall.Getrlimit(syscall.RLIMIT_NOFILE, &limit))
	low := limit
	low.Cur = 0
	require.NoError(t, syscall.Setrlimit(syscall.RLIMIT_NOFILE, &low))
	defer func() { require.NoError(t, syscall.Setrlimit(syscall.RLIMIT_NOFILE, &limit)) }()
	_, err := syncDir(dir, true)
	require.ErrorIs(t, err, syscall.EMFILE)
}
