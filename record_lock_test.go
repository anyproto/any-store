//go:build unix

package anystore

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-store/v2/internal/btree"
)

func init() {
	if env := os.Getenv(recordLockEnv); env != "" {
		btree.UseRecordLockForTest(env == "1")
	}
}

// eachDBFileLock runs test with each kind of DB-file lock, whatever the platform's is.
func eachDBFileLock(t *testing.T, test func(t *testing.T, record bool)) {
	for name, env := range map[string]string{"flock": "0", "record lock": "1"} {
		t.Run(name, func(t *testing.T) {
			t.Cleanup(btree.UseRecordLockForTest(env == "1"))
			t.Setenv(recordLockEnv, env) // for the processes of the test
			test(t, env == "1")
		})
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
		if recordLocks() {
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
	t.Cleanup(btree.UseRecordLockForTest(true))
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

const dbFilePeerEnv = "ANYSTORE_TEST_DB_FILE_PEER"

// openInPeer opens the database at path in another process until stop.
func openInPeer(t testing.TB, path string) (stop func()) {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestDBFilePeer_Child$", "-test.timeout=60s")
	cmd.Env = append(os.Environ(), dbFilePeerEnv+"="+path)
	cmd.Stderr = os.Stderr
	in, err := cmd.StdinPipe()
	require.NoError(t, err)
	out, err := cmd.StdoutPipe()
	require.NoError(t, err)
	require.NoError(t, cmd.Start())
	stop = sync.OnceFunc(func() {
		_ = in.Close()
		_ = cmd.Wait()
	})
	t.Cleanup(stop)
	line, err := bufio.NewReader(out).ReadString('\n')
	require.NoError(t, err)
	require.Equal(t, "open\n", line)
	return stop
}

func TestDBFilePeer_Child(t *testing.T) {
	path := os.Getenv(dbFilePeerEnv)
	if path == "" {
		t.Skip("run by openInPeer")
	}
	d, err := Open(context.Background(), path, nil)
	require.NoError(t, err)
	fmt.Println("open")
	_, _ = io.Copy(io.Discard, os.Stdin)
	require.NoError(t, d.Close())
}

// openFiles counts the descriptors of this process.
func openFiles(t testing.TB) int {
	t.Helper()
	fds, err := os.ReadDir("/dev/fd")
	require.NoError(t, err)
	return len(fds)
}

// A database that is open under a name a copy keeps for itself, the lock file's or
// the staging file's, in this process or another, keeps its files and its lock. The
// copy is refused, and leaves no descriptor behind.
func TestCopyToLatestFormat_NameOpenAsDatabase(t *testing.T) {
	eachDBFileLock(t, func(t *testing.T, record bool) {
		ctx := context.Background()
		src, _ := openSource(t, nil)
		for _, suffix := range []string{copyLockSuffix, copyStagingSuffix} {
			for _, peer := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/other process=%v", suffix, peer), func(t *testing.T) {
					dst := filepath.Join(t.TempDir(), "copy.db")
					name := dst + suffix
					var closeOther func()
					if peer {
						closeOther = openInPeer(t, name)
					} else {
						d, err := Open(ctx, name, nil)
						require.NoError(t, err)
						closeOther = func() { require.NoError(t, d.Close()) }
						defer func() { _ = d.Close() }()
					}
					before := dirNames(t, filepath.Dir(dst))
					files := openFiles(t)
					for range 20 {
						_, err := CopyToLatestFormat(ctx, src, dst, nil)
						require.ErrorIs(t, err, ErrBusy)
					}
					require.Equal(t, files, openFiles(t), "the refused copies leave descriptors open")
					require.Equal(t, before, dirNames(t, filepath.Dir(dst)))
					lock, _ := dbFileLock(t, name)
					require.NotEqual(t, "none", lock, "the database has lost its lock")

					closeOther()
					_, err := CopyToLatestFormat(ctx, src, dst, nil)
					require.NoError(t, err)
				})
			}
		}
	})
}

// The database of a file that is moved to one of the copy's names after the Lstat
// keeps its lock: the copy opens the file, and closes it again.
func TestCopyLock_KeepsLockOfAFileMovedThere(t *testing.T) {
	eachDBFileLock(t, func(t *testing.T, record bool) {
		for _, links := range []int{1, 2} {
			for name, open := range map[string]func(path string) error{
				"lock file":    func(path string) error { _, err := acquireCopyLock(path); return err },
				"staging file": func(path string) error { _, err := stagingOpenAsDatabase(path); return err },
			} {
				t.Run(fmt.Sprintf("%s/links=%d", name, links), func(t *testing.T) {
					dir := t.TempDir()
					path, reserved := filepath.Join(dir, "test.db"), filepath.Join(dir, "reserved")
					d, err := Open(context.Background(), path, nil)
					require.NoError(t, err)
					defer func() { _ = d.Close() }()
					want, _ := dbFileLock(t, path)
					require.NotEqual(t, "none", want)
					require.NoError(t, os.WriteFile(reserved, []byte("left"), 0o644))
					testHookReservedLstat = func(string) {
						testHookReservedLstat = nil
						require.NoError(t, os.Remove(reserved))
						if links == 1 {
							require.NoError(t, os.Rename(path, reserved))
						} else {
							linkOrSkip(t, path, reserved)
						}
					}
					defer func() { testHookReservedLstat = nil }()

					require.Error(t, open(reserved))
					if links == 2 {
						require.NoError(t, os.Remove(path)) // dbFileLock looks at a file with one link
					}
					lock, _ := dbFileLock(t, reserved)
					require.Equal(t, want, lock, "the database has lost its lock")
				})
			}
		}
	})
}

// A copy that is refused by one of this process leaves no descriptor open, nor drops
// the other one's lock.
func TestCopyLock_RefusedInOneProcess(t *testing.T) {
	eachDBFileLock(t, func(t *testing.T, record bool) {
		path := filepath.Join(t.TempDir(), "copy.db.copy-lock")
		release, err := acquireCopyLock(path)
		require.NoError(t, err)
		files := openFiles(t)
		for range 20 {
			_, err := acquireCopyLock(path)
			require.ErrorIs(t, err, ErrBusy)
		}
		require.Equal(t, files, openFiles(t))
		lock, _ := dbFileLock(t, path)
		require.Equal(t, "exclusive", lock)
		release()
		require.NoFileExists(t, path)
		release, err = acquireCopyLock(path)
		require.NoError(t, err)
		release()
	})
}

// linkOrSkip makes a hard link. Android lets no app and no shell do that.
func linkOrSkip(t testing.TB, path, link string) {
	err := os.Link(path, link)
	if errors.Is(err, os.ErrPermission) {
		t.Skip(err)
	}
	require.NoError(t, err)
}
