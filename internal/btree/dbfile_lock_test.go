//go:build unix

package btree

import (
	"errors"
	"fmt"
	"math/rand"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// recordLockEnv is the DB-file lock of the suite, and of the processes it starts:
// 1 the record lock of Android (make test-record-lock), 0 a flock, else the
// platform's.
const recordLockEnv = "ANYSTORE_TEST_RECORD_LOCK"

func init() {
	if env := os.Getenv(recordLockEnv); env != "" {
		UseRecordLockForTest(env == "1")
	}
}

// eachDBLock runs test with each kind of DB-file lock, whatever the platform's is.
func eachDBLock(t *testing.T, test func(t *testing.T)) {
	for name, env := range map[string]string{"flock": "0", "record lock": "1"} {
		t.Run(name, func(t *testing.T) {
			t.Cleanup(UseRecordLockForTest(env == "1"))
			t.Setenv(recordLockEnv, env) // for the processes of the test
			test(t)
		})
	}
}

// eachDBLockAndMode is eachDBLock for a database shared between processes and for
// one that is not.
func eachDBLockAndMode(t *testing.T, test func(t *testing.T, opts Options)) {
	eachDBLock(t, func(t *testing.T) {
		for _, inProcess := range []bool{false, true} {
			if !inProcess && !hasMmapShm {
				continue
			}
			t.Run(fmt.Sprintf("inProcess=%v", inProcess), func(t *testing.T) {
				opts := DefaultOptions()
				opts.InProcess = inProcess
				test(t, opts)
			})
		}
	})
}

// linkOrSkip makes a hard link. Android lets no app and no shell do that.
func linkOrSkip(t *testing.T, path, link string) {
	err := os.Link(path, link)
	if errors.Is(err, os.ErrPermission) {
		t.Skip(err)
	}
	require.NoError(t, err)
}

// The lock between two processes, and the conversions the pager makes of it.
func TestDBLock_BetweenProcesses(t *testing.T) {
	eachDBLock(t, func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "db")
		f, err := os.Create(path)
		require.NoError(t, err)
		defer f.Close()
		peer := startLockPeer(t, path)

		require.NoError(t, dbLock.shared(f))
		require.NoError(t, peer.shared(), "shared beside shared")
		ok, err := upgradeDBLock(f)
		require.NoError(t, err)
		require.False(t, ok, "exclusive beside shared")
		if _, record := dbLock.(recordLock); record {
			// A flock can be lost here (flock(2)): lockDBForCreate and close, which
			// ask, do not rely on it.
			require.Equal(t, peer.pid, dbLock.holder(f))
			require.ErrorIs(t, peer.exclusive(), ErrBusy, "the refused request dropped the shared lock")
		} else {
			require.Zero(t, dbLock.holder(f))
			require.NoError(t, dbLock.shared(f))
		}

		peer.unlock()
		ok, err = upgradeDBLock(f)
		require.NoError(t, err)
		require.True(t, ok)
		require.Zero(t, dbLock.holder(f))
		require.ErrorIs(t, peer.shared(), ErrBusy)
		require.NoError(t, dbLock.shared(f)) // a downgrade
		require.NoError(t, peer.shared())
		require.NoError(t, dbLock.unlock(f))
		require.NoError(t, peer.exclusive())
		require.ErrorIs(t, dbLock.shared(f), ErrBusy)
		peer.stop()
		require.NoError(t, dbLock.exclusive(f))
	})
}

// Whatever this process does with the file of a database it has open, another one
// does not get the lock before the database is closed, and does then.
func TestDBLock_KeptByAnOpenDatabase(t *testing.T) {
	eachDBLockAndMode(t, func(t *testing.T, opts Options) {
		path := filepath.Join(t.TempDir(), "test.db")
		db, err := testOpen(t, path, opts)
		require.NoError(t, err)
		defer func() { _ = db.Close() }()
		createPutRow(t, db, "ns")
		require.NoError(t, db.Checkpoint(CheckpointTruncate))
		peer := startLockPeer(t, path)

		for name, look := range map[string]func(t *testing.T, path string){
			"open": func(t *testing.T, path string) {
				kept := len(db.pager.secondFiles)
				_, err := Open(path, opts)
				require.ErrorIs(t, err, ErrDatabaseOpen)
				require.Len(t, db.pager.secondFiles, kept, "refused opens pile up descriptors")
			},
			"open past the first check": func(t *testing.T, path string) {
				// As when another open of the process comes between the two.
				p := newPager(path, DefaultPageSize, 10, true)
				p.inProcess = opts.InProcess
				require.ErrorIs(t, p.open(), ErrDatabaseOpen)
			},
			"vacuum into": func(t *testing.T, path string) {
				tx, err := db.BeginRead()
				require.NoError(t, err)
				defer func() { _ = tx.Rollback() }()
				require.ErrorIs(t, tx.VacuumInto(t.Context(), path, nil), ErrDatabaseExists)
			},
			"look at the header": func(t *testing.T, path string) {
				h, err := readInitialHeader(path)
				require.NoError(t, err)
				require.EqualValues(t, DefaultPageSize, h.PageSize)
			},
			"look at an unwritable file": func(t *testing.T, path string) {
				require.NoError(t, newPager(path, DefaultPageSize, 10, true).headerErrorOfUnwritableFile())
			},
			"OpenAsDatabase": func(t *testing.T, path string) {
				f, err := os.OpenFile(path, os.O_RDWR, 0)
				require.NoError(t, err)
				open, err := OpenAsDatabase(f)
				require.NoError(t, err)
				require.True(t, open)
			},
		} {
			for _, alias := range []string{"", ".symlink", ".link"} {
				if alias != "" && name == "vacuum into" {
					continue // refused as an alias, not opened
				}
				t.Run(name+alias, func(t *testing.T) {
					switch alias {
					case ".symlink":
						require.NoError(t, os.Symlink(path, path+alias))
					case ".link":
						linkOrSkip(t, path, path+alias)
					}
					look(t, path+alias)
					if alias != "" {
						require.NoError(t, os.Remove(path+alias))
					}
					require.ErrorIs(t, peer.exclusive(), ErrBusy, "the database has lost its lock")
				})
			}
		}

		files := len(db.pager.secondFiles)
		require.NoError(t, db.Close())
		require.NoError(t, peer.exclusive(), "the close kept the lock")
		if dbLock.perProcess() {
			require.Positive(t, files)
		} else {
			require.Zero(t, files, "a flock needs no descriptor kept")
		}
		require.Empty(t, db.pager.secondFiles)
	})
}

// Of the opens of one file that come at once, one gets it, and the others take
// neither its lock nor, when it is closed, that of the next.
func TestDBLock_ConcurrentOpens(t *testing.T) {
	eachDBLockAndMode(t, func(t *testing.T, opts Options) {
		path := filepath.Join(t.TempDir(), "test.db")
		db, err := testOpen(t, path, opts)
		require.NoError(t, err)
		require.NoError(t, db.Close())
		peer := startLockPeer(t, path)
		rounds := 200
		if testing.Short() {
			rounds = 20
		}
		for range rounds {
			var wg sync.WaitGroup
			got := make(chan *DB, 8)
			for range cap(got) {
				wg.Go(func() {
					db, err := Open(path, opts)
					if err == nil {
						got <- db
					} else if !errors.Is(err, ErrDatabaseOpen) {
						t.Error(err)
					}
				})
			}
			wg.Wait()
			require.Len(t, got, 1)
			require.ErrorIs(t, peer.exclusive(), ErrBusy, "the open database has lost its lock")
			require.NoError(t, (<-got).Close())
		}
		require.NoError(t, peer.exclusive())
	})
}

// closeSecond asks whether the file is open and then closes the descriptor. No handle
// gets its entry, and then its lock, between the two: both hold openDBsMu.
func TestDBLock_EntryOrCloseSecond(t *testing.T) {
	defer UseRecordLockForTest(true)()
	f, err := os.Create(filepath.Join(t.TempDir(), "file"))
	require.NoError(t, err)
	p := &pager{registryKey: f.Name()}
	for name, step := range map[string]func(){
		"entry":       func() { enterOpenDBs(p.registryKey, p) },
		"closeSecond": func() { _ = closeSecond(f) },
	} {
		done := make(chan struct{})
		openDBsMu.Lock()
		go func() {
			defer close(done)
			step()
		}()
		select {
		case <-done:
			t.Errorf("%s does not wait", name)
		case <-time.After(50 * time.Millisecond):
		}
		openDBsMu.Unlock()
		<-done
	}
	p.leaveOpenDBs()
}

// Opens of a file that this process may only read look at its header at once, each
// for the error of its format: a look is not an open database to another one.
func TestDBLock_ConcurrentLooks(t *testing.T) {
	eachDBLock(t, func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "v1.db")
		require.NoError(t, os.WriteFile(path, append([]byte(sqliteMagic), make([]byte, DefaultPageSize)...), 0o444))
		looks := map[string]func() error{
			"look": func() error { return newPager(path, DefaultPageSize, 10, true).headerErrorOfUnwritableFile() },
		}
		if os.Geteuid() != 0 { // root may write to it
			looks["Open"] = func() error { _, err := Open(path, DefaultOptions()); return err }
		}
		for name, look := range looks {
			t.Run(name, func(t *testing.T) {
				var wg sync.WaitGroup
				for range 16 {
					wg.Go(func() {
						for range 50 {
							if err := look(); !errors.Is(err, ErrSQLiteFormat) {
								t.Error(err)
								return
							}
						}
					})
				}
				wg.Wait()
			})
		}
	})
}

// An open that comes while the process looks whether the file is open as a database
// waits for the look, and two looks do not take each other for one.
func TestDBLock_OpenDuringLooks(t *testing.T) {
	eachDBLockAndMode(t, func(t *testing.T, opts Options) {
		if !dbLock.perProcess() && opts.InProcess {
			t.Skip("a flock refuses the open, as that of another process")
		}
		path := filepath.Join(t.TempDir(), "test.db")
		look := func() bool {
			f, err := os.OpenFile(path, os.O_RDWR, 0)
			if err != nil {
				t.Error(err)
				return true
			}
			open, err := OpenAsDatabase(f)
			if err != nil {
				t.Error(err)
			}
			return open
		}
		db, err := testOpen(t, path, opts)
		require.NoError(t, err)
		require.NoError(t, db.Close())
		if dbLock.perProcess() { // one flock is in the way of the other
			var wg sync.WaitGroup
			for range 8 {
				wg.Go(func() {
					for range 50 {
						if look() {
							t.Error("a look has found another one")
							return
						}
					}
				})
			}
			wg.Wait()
		}
		done := make(chan struct{})
		var wg sync.WaitGroup
		for range 2 {
			wg.Go(func() {
				for {
					select {
					case <-done:
						return
					default:
						look()
					}
				}
			})
		}
		defer wg.Wait()
		defer close(done)
		for range 50 {
			db, err := Open(path, opts)
			require.NoError(t, err)
			require.True(t, look())
			require.NoError(t, db.Close())
		}
	})
}

// A FileLock excludes another one, a database, and what other processes have.
func TestFileLock(t *testing.T) {
	eachDBLock(t, func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "lock")
		require.NoError(t, os.WriteFile(path, nil, 0o666))
		lock := func() (*FileLock, *os.File, error) {
			f, err := os.OpenFile(path, os.O_RDWR, 0)
			require.NoError(t, err)
			l, err := LockFile(f)
			return l, f, err
		}
		inUse := func() bool {
			fi, err := os.Stat(path)
			require.NoError(t, err)
			return FileInUse(fi)
		}
		peer := startLockPeer(t, path)
		require.False(t, inUse())

		l, f, err := lock()
		require.NoError(t, err)
		require.Equal(t, dbLock.perProcess(), inUse())
		_, _, err = lock()
		require.ErrorIs(t, err, ErrBusy, "two of one process")
		require.ErrorIs(t, peer.shared(), ErrBusy, "the refused one has dropped the lock")
		referDuring(t, f)
		l.Close()
		require.False(t, inUse())
		require.NoError(t, peer.shared(), "the close kept the lock")
		_, _, err = lock()
		require.ErrorIs(t, err, ErrBusy, "beside another process")
		peer.stop()

		db, err := Open(path, DefaultOptions())
		require.NoError(t, err)
		_, _, err = lock()
		require.ErrorIs(t, err, ErrBusy, "beside a database")
		require.NoError(t, db.Close())
		l, _, err = lock()
		require.NoError(t, err)
		l.Close()
	})
}

// A journal that is found beside a database is read, whatever it is: here the file
// of another database, which keeps its lock.
func TestDBLock_KeptByAJournalsReader(t *testing.T) {
	eachDBLockAndMode(t, func(t *testing.T, opts Options) {
		path := filepath.Join(t.TempDir(), "test.db")
		db, err := testOpen(t, path, opts)
		require.NoError(t, err)
		require.NoError(t, db.Close())
		other, err := testOpen(t, path+creationJournalSuffix, opts)
		require.NoError(t, err)
		defer func() { _ = other.Close() }()
		createPutRow(t, other, "ns")
		require.NoError(t, other.Checkpoint(CheckpointTruncate)) // it has a header to read

		db, err = testOpen(t, path, opts)
		require.NoError(t, err)
		require.NoError(t, db.Close())
		peer := startLockPeer(t, path+creationJournalSuffix)
		require.ErrorIs(t, peer.exclusive(), ErrBusy)
		require.NoError(t, other.Close())
		require.NoError(t, peer.exclusive())
	})
}

// A handle whose entry in openDBs is another one's leaves that one's lock alone: the
// move of its entry was refused (rekeyRegistry), or its entry was dropped
// (ResetOpenRegistry).
func TestDBLock_KeptByAHandleWithoutEntry(t *testing.T) {
	eachDBLock(t, func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "test.db")
		db, err := testOpen(t, path, DefaultOptions())
		require.NoError(t, err)
		defer func() { _ = db.Close() }()
		createPutRow(t, db, "ns")
		require.NoError(t, db.Checkpoint(CheckpointTruncate))
		peer := startLockPeer(t, path)
		handle := func(key string) *pager {
			f, err := osOpenFile(path, os.O_RDWR, 0)
			require.NoError(t, err)
			second, err := osOpenFile(path, os.O_RDONLY, 0)
			require.NoError(t, err)
			return &pager{path: path, file: f, registryKey: key, registryPath: path, secondFiles: []fileHandle{second}}
		}

		p := handle(path)
		p.unstableVolume = true
		require.True(t, enterOpenDBs(path, p))
		require.ErrorIs(t, p.rekeyRegistry(), ErrDatabaseOpen)
		_, entered := openDBs.Load(path)
		require.False(t, entered)
		require.NoError(t, p.closeFile())
		p.leaveOpenDBs()
		require.ErrorIs(t, peer.exclusive(), ErrBusy)

		p = handle(db.pager.registryKey)
		require.NoError(t, p.closeFile())
		p.leaveOpenDBs()
		require.ErrorIs(t, peer.exclusive(), ErrBusy)

		require.NoError(t, db.Close())
		require.NoError(t, peer.exclusive())
	})
}

// The busy errors of an open name the holder where there is one to name. Without, the
// error of an in-process open is ErrInProcessLocked itself (TestDBLock_LiveOwner).
func TestDBLock_HolderInErrors(t *testing.T) {
	eachDBLock(t, func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "test.db")
		f, err := os.Create(path)
		require.NoError(t, err)
		defer f.Close()
		peer := startLockPeer(t, path)
		require.NoError(t, peer.shared())
		holder := ""
		if dbLock.perProcess() {
			holder = fmt.Sprintf(", held by process %d", peer.pid)
		}
		p := newPager(path, DefaultPageSize, 10, true)
		_, err = p.lockDBForCreate(f, nil)
		require.ErrorIs(t, err, ErrBusy)
		require.ErrorContains(t, err, "is locked by another process"+holder)
		require.NoError(t, peer.exclusive())
		err = p.lockDBShared(f, nil)
		require.ErrorIs(t, err, ErrBusy)
		require.ErrorContains(t, err, "in in-process mode"+holder+")")
	})
}

// A lock of an open file description (F_OFD_SETLK) is in the way of a record lock, and
// has no process to name: the system says -1.
func TestRecordLock_HolderWithoutProcess(t *testing.T) {
	if runtime.GOOS != "linux" && runtime.GOOS != "android" {
		t.Skip("a lock of Linux")
	}
	const ofdSetlk = 37 // F_OFD_SETLK
	path := filepath.Join(t.TempDir(), "file")
	f, err := os.Create(path)
	require.NoError(t, err)
	defer f.Close()
	other, err := os.OpenFile(path, os.O_RDWR, 0)
	require.NoError(t, err)
	defer other.Close()
	require.NoError(t, syscall.FcntlFlock(other.Fd(), ofdSetlk, &syscall.Flock_t{Type: syscall.F_WRLCK}))
	require.ErrorIs(t, recordLock{}.shared(f), ErrBusy)
	require.Zero(t, recordLock{}.holder(f))
}

// refer makes a process that has nothing to do with the database refer to the open
// file of f for some seconds, as a kernel does that keeps a reference of its own.
func refer(t testing.TB, f fileHandle, seconds int) *exec.Cmd {
	c := exec.Command("sleep", strconv.Itoa(seconds))
	c.ExtraFiles = []*os.File{any(f).(*os.File)}
	require.NoError(t, c.Start())
	return c
}

func referDuring(t *testing.T, f fileHandle) {
	c := refer(t, f, 60)
	t.Cleanup(func() {
		_ = c.Process.Kill()
		_ = c.Wait()
	})
}

// requireOpensAtOnce opens the database another handle or process has left at path,
// writes to it and is its last client: nothing is left of the other's lock.
func requireOpensAtOnce(t *testing.T, path string, opts Options, row string) {
	t.Helper()
	start := time.Now()
	db, err := testOpen(t, path, opts)
	require.NoError(t, err, "after %v", time.Since(start))
	defer func() { _ = db.Close() }()
	require.Less(t, time.Since(start), BusyTimeout/2)
	if row != "" {
		createRequireRow(t, db, row)
	}
	createPutRow(t, db, "next")
	require.NoError(t, db.IntegrityCheck())
	require.NoError(t, db.Close())
	wal, err := os.Stat(path + "-wal")
	require.NoError(t, err)
	require.Zero(t, wal.Size(), "the close was not the last client's")
}

// The close of a database, and of the file a vacuum has written, releases the lock
// while something else still refers to the open file.
func TestDBLock_ReleasedByCloseOfAFileReferredTo(t *testing.T) {
	eachDBLockAndMode(t, func(t *testing.T, opts Options) {
		path := filepath.Join(t.TempDir(), "test.db")
		db, err := testOpen(t, path, opts)
		require.NoError(t, err)
		defer func() { _ = db.Close() }()
		referDuring(t, db.pager.file)
		createPutRow(t, db, "row")

		into := path + ".into"
		testOpenStageHook = func(p *pager, stage string) {
			if stage == "filled" {
				referDuring(t, p.file)
			}
		}
		t.Cleanup(func() { testOpenStageHook = nil })
		tx, err := db.BeginRead()
		require.NoError(t, err)
		require.NoError(t, tx.VacuumInto(t.Context(), into, nil))
		require.NoError(t, tx.Rollback())
		testOpenStageHook = nil
		requireOpensAtOnce(t, into, opts, "row")

		require.NoError(t, db.Close())
		requireOpensAtOnce(t, path, opts, "row")
	})
}

const (
	lockOwnerRoleEnv = "TEST_DBLOCK_OWNER_ROLE"
	lockOwnerPathEnv = "TEST_DBLOCK_OWNER_PATH"
	lockOwnerModeEnv = "TEST_DBLOCK_OWNER_INPROCESS"
	lockOwnerHeldEnv = "TEST_DBLOCK_OWNER_REFERRED"
)

func lockOwner(role, path string, opts Options, referred bool) *exec.Cmd {
	c := exec.Command(os.Args[0], "-test.run=^TestDBLockOwner_Child$", "-test.timeout=120s")
	c.Env = append(os.Environ(), lockOwnerRoleEnv+"="+role, lockOwnerPathEnv+"="+path,
		fmt.Sprintf("%s=%v", lockOwnerModeEnv, opts.InProcess), fmt.Sprintf("%s=%v", lockOwnerHeldEnv, referred))
	c.Stderr = os.Stderr
	return c
}

// killed reports whether a process ended with SIGKILL.
func killed(state *os.ProcessState) bool {
	ws, ok := state.Sys().(syscall.WaitStatus)
	return ok && ws.Signaled() && ws.Signal() == syscall.SIGKILL
}

// TestDBLockOwner_Child is a process that has a database open and is killed, or
// that opens and closes one again and again.
func TestDBLockOwner_Child(t *testing.T) {
	role, path := os.Getenv(lockOwnerRoleEnv), os.Getenv(lockOwnerPathEnv)
	if role == "" {
		t.Skip("run by lockOwner")
	}
	opts := DefaultOptions()
	opts.InProcess = os.Getenv(lockOwnerModeEnv) == "true"
	referred := os.Getenv(lockOwnerHeldEnv) == "true"
	die := func() {
		_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
		select {}
	}
	reference := func(f fileHandle, seconds int) {
		if referred {
			refer(t, f, seconds)
		}
	}
	if role == "race" || role == "race killed" {
		if role == "race killed" {
			time.AfterFunc(time.Duration(5+rand.Intn(200))*time.Millisecond, die)
		}
		for n, start := 0, time.Now(); time.Since(start) < lockRaceTime; n++ {
			db, err := testOpen(t, path, opts)
			require.NoError(t, err)
			if n%4 == 0 {
				reference(db.pager.file, 1)
			}
			row := fmt.Sprintf("%d-%d", os.Getpid(), n)
			createPutRow(t, db, row)
			fmt.Println("COMMITTED", row)
			require.NoError(t, db.Close())
		}
		return
	}
	if role == "file lock" {
		f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o666)
		require.NoError(t, err)
		_, err = LockFile(f)
		require.NoError(t, err)
		reference(f, 20)
		die()
	}
	testOpenStageHook = func(p *pager, stage string) {
		if role == "in creation" && stage == "after-page1-sync" {
			reference(p.file, 20)
			die()
		}
	}
	db, err := testOpen(t, path, opts)
	require.NoError(t, err)
	reference(db.pager.file, 20)
	createPutRow(t, db, "row")
	switch role {
	case "idle":
		die()
	case "in close": // the log is truncated, the lock exclusive
		_, _ = db.CloseCheckpointed(die)
	case "live":
		fmt.Println("OPEN")
		select {}
	}
	t.Fatal("not killed")
}

// A process can be killed at any moment, and then closes nothing. The next one has
// the database at once, also while something still refers to the dead one's file.
func TestDBLock_ReleasedByKill(t *testing.T) {
	eachDBLockAndMode(t, func(t *testing.T, opts Options) {
		for _, role := range []string{"idle", "in close", "in creation", "file lock"} {
			for _, referred := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/referred=%v", role, referred), func(t *testing.T) {
					if referred && !dbLock.perProcess() {
						t.Skip("a flock is released with the last reference to the open file, here another process's: what recordLock is for")
					}
					path := filepath.Join(t.TempDir(), "test.db")
					c := lockOwner(role, path, opts, referred)
					_ = c.Run()
					require.True(t, killed(c.ProcessState), "%v", c.ProcessState)
					row := "row"
					switch role {
					case "in creation":
						row = ""
					case "file lock":
						f, err := os.OpenFile(path, os.O_RDWR, 0)
						require.NoError(t, err)
						l, err := LockFile(f)
						require.NoError(t, err)
						l.Close()
						return
					}
					requireOpensAtOnce(t, path, opts, row)
				})
			}
		}
	})
}

// A live process keeps an in-process open out. The error of a record lock names
// the process, and the open waits for one that is about to end.
func TestDBLock_LiveOwner(t *testing.T) {
	eachDBLock(t, func(t *testing.T) {
		opts := inProcessOpts()
		path := filepath.Join(t.TempDir(), "test.db")
		c := lockOwner("live", path, opts, false)
		out, err := c.StdoutPipe()
		require.NoError(t, err)
		require.NoError(t, c.Start())
		defer func() { _ = c.Wait() }()
		defer func() { _ = c.Process.Kill() }()
		_, err = out.Read(make([]byte, 4))
		require.NoError(t, err)

		_, err = testOpen(t, path, opts)
		require.ErrorIs(t, err, ErrInProcessLocked)
		if !dbLock.perProcess() {
			require.Same(t, ErrInProcessLocked, err)
			return
		}
		require.ErrorContains(t, err, fmt.Sprintf("held by process %d", c.Process.Pid))
		time.AfterFunc(BusyTimeout/10, func() { _ = c.Process.Kill() })
		requireOpensAtOnce(t, path, opts, "row")
	})
}

// lockRaceTime is how long the processes of TestDBLock_Race go on.
const lockRaceTime = time.Second

// Processes open, write to and close one database at once. Some are killed, and
// files stay referred to. Every commit is there at the end.
func TestDBLock_Race(t *testing.T) {
	if !hasMmapShm {
		t.Skip("one process at a time")
	}
	if testing.Short() {
		t.Skip("runs for seconds")
	}
	eachDBLock(t, func(t *testing.T) {
		for _, role := range []string{"race", "race killed"} {
			for _, referred := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/referred=%v", role, referred), func(t *testing.T) {
					if referred && role == "race killed" && !dbLock.perProcess() {
						t.Skip("a flock outlives a killed process here, see TestDBLock_ReleasedByKill")
					}
					path := filepath.Join(t.TempDir(), "test.db")
					db, err := testOpen(t, path, DefaultOptions())
					require.NoError(t, err)
					require.NoError(t, db.Close())
					var mu sync.Mutex
					var committed []string
					var wg sync.WaitGroup
					for range 3 {
						wg.Go(func() {
							for start := time.Now(); time.Since(start) < lockRaceTime; {
								out, err := lockOwner(role, path, DefaultOptions(), referred).Output()
								mu.Lock()
								for line := range strings.Lines(string(out)) {
									// A killed process can leave a part of a line.
									if row, ok := strings.CutPrefix(line, "COMMITTED "); ok && strings.HasSuffix(row, "\n") {
										committed = append(committed, strings.TrimSpace(row))
									}
								}
								mu.Unlock()
								if role == "race" {
									if err != nil {
										t.Errorf("%v: %s", err, out)
									}
									return
								}
								if exit, ok := errors.AsType[*exec.ExitError](err); !ok || !killed(exit.ProcessState) {
									t.Errorf("not killed: %v: %s", err, out)
									return
								}
							}
						})
					}
					wg.Wait()
					db, err = testOpen(t, path, DefaultOptions())
					require.NoError(t, err)
					defer func() { _ = db.Close() }()
					require.NoError(t, db.IntegrityCheck())
					require.NotEmpty(t, committed)
					for _, row := range committed {
						createRequireRow(t, db, row)
					}
					t.Logf("%d commits", len(committed))
				})
			}
		}
	})
}
