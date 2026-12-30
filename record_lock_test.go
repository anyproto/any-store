//go:build unix

package anystore

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-store/v2/internal/btree"
)

// recordLockEnv=1 (make test-record-lock) runs the suite, and the processes it
// starts, with the DB-file lock of Android.
const recordLockEnv = "ANYSTORE_TEST_RECORD_LOCK"

func init() {
	if os.Getenv(recordLockEnv) == "1" {
		btree.UseRecordLockForTest(true)
	}
}

const dbFileLockPeerEnv = "ANYSTORE_TEST_DB_FILE_LOCK_PEER"

// dbFileLock is the lock another process finds on the database file at path,
// "exclusive", "shared" or "none", and whether it takes the file for one that a
// database has open.
func dbFileLock(t testing.TB, path string) (lock string, open bool) {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestDBFileLock_Child$", "-test.timeout=60s")
	cmd.Env = append(os.Environ(), dbFileLockPeerEnv+"="+path)
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "%s", out)
	_, err = fmt.Sscanf(string(out), "lock %s open %t", &lock, &open)
	require.NoError(t, err, "%s", out)
	return lock, open
}

func TestDBFileLock_Child(t *testing.T) {
	path := os.Getenv(dbFileLockPeerEnv)
	if path == "" {
		t.Skip("run by dbFileLock")
	}
	open, err := stagingOpenAsDatabase(path)
	require.NoError(t, err)
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	require.NoError(t, err)
	defer f.Close()
	try := func(how int, typ int16) bool {
		if os.Getenv(recordLockEnv) == "1" {
			err = syscall.FcntlFlock(f.Fd(), syscall.F_SETLK, &syscall.Flock_t{Type: typ})
		} else {
			err = syscall.Flock(int(f.Fd()), how|syscall.LOCK_NB)
		}
		return err == nil
	}
	lock := "exclusive"
	if try(syscall.LOCK_EX, syscall.F_WRLCK) {
		lock = "none"
	} else if try(syscall.LOCK_SH, syscall.F_RDLCK) {
		lock = "shared"
	}
	fmt.Println("lock", lock, "open", open)
}

// A record lock goes with the close of any descriptor of its file in the process.
// So no call may close one of a database that is open: after each, another process
// still finds the lock. TestDBFileOpensAreKnown (internal/btree) finds a new place
// that opens files.
func TestRecordLock_KeptByEveryCall(t *testing.T) {
	was := os.Getenv(recordLockEnv) == "1"
	btree.UseRecordLockForTest(true)
	t.Cleanup(func() { btree.UseRecordLockForTest(was) })
	t.Setenv(recordLockEnv, "1")

	ctx := context.Background()
	dir := t.TempDir()
	path := filepath.Join(dir, "test.db")
	d, err := Open(ctx, path, nil)
	require.NoError(t, err)
	defer func() { _ = d.Close() }()
	coll, err := d.CreateCollection(ctx, "c")
	require.NoError(t, err)
	for i := range 100 {
		require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(fmt.Sprintf(`{"id":%d,"s":%q}`, i, strings.Repeat("x", 500)))))
	}
	lock, open := dbFileLock(t, path)
	require.NotEqual(t, "none", lock)
	require.True(t, open)
	want := lock // exclusive where a database is not shared between processes

	other := filepath.Join(dir, "other.db")
	staging := other + copyStagingSuffix
	for _, call := range []struct {
		name string
		call func(t *testing.T) error
		want error
	}{
		{"Open", func(*testing.T) error { _, err := Open(ctx, path, nil); return err }, ErrDBAlreadyOpen},
		{"Stats", func(*testing.T) error { _, err := d.Stats(ctx); return err }, nil},
		{"QuickCheck", func(*testing.T) error { return d.QuickCheck(ctx) }, nil},
		{"IntegrityCheck", func(*testing.T) error { return d.IntegrityCheck(ctx) }, nil},
		{"VerifyIntegrity", func(*testing.T) error { _, err := d.VerifyIntegrity(ctx); return err }, nil},
		{"Flush", func(*testing.T) error { return d.Flush(ctx, 0, FlushModeCheckpointTruncate) }, nil},
		{"Vacuum", func(*testing.T) error { return d.Vacuum(ctx) }, nil},
		{"VacuumInto", func(t *testing.T) error { return d.VacuumInto(ctx, filepath.Join(t.TempDir(), "v.db")) }, nil},
		{"VacuumInto itself", func(*testing.T) error { return d.VacuumInto(ctx, path) }, ErrDestinationExists},
		{"Backup", func(t *testing.T) error { return d.Backup(ctx, filepath.Join(t.TempDir(), "b.db")) }, nil},
		{"Backup to itself", func(*testing.T) error { return d.Backup(ctx, path) }, ErrDBAlreadyOpen},
		{"CopyToLatestFormat", func(t *testing.T) error {
			_, err := CopyToLatestFormat(ctx, d, filepath.Join(t.TempDir(), "c.db"), nil)
			return err
		}, nil},
		{"CopyToLatestFormat to itself", func(*testing.T) error { _, err := CopyToLatestFormat(ctx, d, path, nil); return err }, ErrDestinationExists},
	} {
		t.Run(call.name, func(t *testing.T) {
			require.ErrorIs(t, call.call(t), call.want)
			lock, open := dbFileLock(t, path)
			require.Equal(t, want, lock, "the database has lost its lock")
			require.True(t, open)
		})
	}

	// A database that is open under the staging name of a copy is another one.
	s, err := Open(ctx, staging, nil)
	require.NoError(t, err)
	defer func() { _ = s.Close() }()
	_, err = CopyToLatestFormat(ctx, d, other, nil)
	require.ErrorIs(t, err, ErrBusy)
	lock, _ = dbFileLock(t, staging)
	require.Equal(t, want, lock, "the copy has dropped the lock of the database at its staging name")

	require.NoError(t, s.Close())
	require.NoError(t, d.Close())
	for _, p := range []string{path, staging} {
		lock, open = dbFileLock(t, p)
		require.Equal(t, "none", lock)
		require.False(t, open)
	}
}
