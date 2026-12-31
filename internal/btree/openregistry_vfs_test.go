//go:build vfs && unix

package btree

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// emptyFileFakeIno reports one fixed, wrong inode for every zero-size file,
// the way macOS msdos volumes do (SQLite ticket #3260), and another inode than
// before for one that was emptied and has content again. Tests that use it
// also call modelUnstableEmptyInode, as the real detection is fstatfs.
type emptyFileFakeIno struct{ *os.File }

var fakeInoEmptied sync.Map // of a real inode, how many times the file was emptied

func (f emptyFileFakeIno) Truncate(size int64) error {
	info, err := f.File.Stat()
	if err != nil {
		return err
	}
	if size == 0 && info.Size() != 0 {
		n, _ := fakeInoEmptied.LoadOrStore(info.Sys().(*syscall.Stat_t).Ino, new(atomic.Uint64))
		n.(*atomic.Uint64).Add(1)
	}
	return f.File.Truncate(size)
}

const fakeEmptyIno = 999999999

type fakeInoInfo struct {
	os.FileInfo
	sys *syscall.Stat_t
}

func (i fakeInoInfo) Sys() any { return i.sys }

func (f emptyFileFakeIno) Stat() (os.FileInfo, error) {
	info, err := f.File.Stat()
	if err != nil {
		return info, err
	}
	st := *info.Sys().(*syscall.Stat_t)
	if info.Size() == 0 {
		st.Ino = fakeEmptyIno
	} else if n, ok := fakeInoEmptied.Load(st.Ino); ok {
		st.Ino += n.(*atomic.Uint64).Load() << 40
	}
	return fakeInoInfo{FileInfo: info, sys: &st}, nil
}

func modelUnstableEmptyInode(t *testing.T) {
	prev := emptyFileInodeUnstable
	emptyFileInodeUnstable = func(fileHandle) bool { return true }
	t.Cleanup(func() { emptyFileInodeUnstable = prev })
}

// stallingFile runs onStat after each Stat returns (the caller then holds
// that FileInfo; on an unstable volume the first stat of an empty file is
// unlocked and the second runs under unstableOpenMu) and onFirstWrite
// before its first WriteAt (a creator, holding the mutex, about to write
// page 1). onClose runs before the file is closed.
type stallingFile struct {
	emptyFileFakeIno
	onStat       func(n int32)
	onFirstWrite func()
	onClose      func()
	statN        atomic.Int32
	writeN       atomic.Int32
}

func (s *stallingFile) Stat() (os.FileInfo, error) {
	info, err := s.emptyFileFakeIno.Stat()
	if n := s.statN.Add(1); s.onStat != nil {
		s.onStat(n)
	}
	return info, err
}

func (s *stallingFile) WriteAt(b []byte, off int64) (int, error) {
	if s.writeN.Add(1) == 1 && s.onFirstWrite != nil {
		s.onFirstWrite()
	}
	return s.emptyFileFakeIno.WriteAt(b, off)
}

func (s *stallingFile) Close() error {
	if s.onClose != nil {
		s.onClose()
	}
	return s.emptyFileFakeIno.Close()
}

// fakeVolume installs a VFS where every .db file reports the shared
// empty-file inode; the first read-write handle of the file named stall
// is wrapped for the test's hooks, and fsync, when set, replaces fdatasync.
func fakeVolume(t *testing.T, stall string, wrap func(*stallingFile), fsync ...func(File) error) {
	var stalled atomic.Int32
	var fsyncHook func(File) error
	if len(fsync) > 0 {
		fsyncHook = fsync[0]
	}
	SetVFS(VFS{Fdatasync: fsyncHook, OpenFile: func(name string, flag int, perm os.FileMode) (File, error) {
		f, err := os.OpenFile(name, flag, perm)
		if err != nil {
			return nil, err
		}
		if !strings.HasSuffix(name, ".db") {
			return f, nil
		}
		if wrap != nil && strings.HasSuffix(name, stall) && flag&os.O_RDWR != 0 && stalled.Add(1) == 1 {
			s := &stallingFile{emptyFileFakeIno: emptyFileFakeIno{f}}
			wrap(s)
			return s, nil
		}
		return emptyFileFakeIno{f}, nil
	}})
	t.Cleanup(ResetVFS)
	modelUnstableEmptyInode(t)
	freshPageBufferPool(t)
}

func closeIfOpen(t *testing.T, db *DB) {
	if db != nil {
		t.Cleanup(func() { _ = db.Close() })
	}
}

// A zero-size file may report an inode that changes once its first page is
// written. The registry entry follows the file: a second open of the
// database just created is refused, and another new database on the same
// volume is not mistaken for it.
func TestOpen_RegistryFollowsInodeOfNewFile(t *testing.T) {
	dir := t.TempDir()
	fakeVolume(t, "", nil)

	a, err := Open(filepath.Join(dir, "a.db"), Options{})
	require.NoError(t, err)
	closeIfOpen(t, a)
	keyA := a.pager.registryKey
	require.NotContains(t, keyA, "999999999", "the entry still carries the empty-file inode")

	_, err = Open(filepath.Join(dir, "a.db"), Options{})
	require.ErrorIs(t, err, ErrDatabaseOpen)

	b, err := Open(filepath.Join(dir, "b.db"), Options{})
	require.NoError(t, err, "a second new database collided with the first one's empty-file inode")
	require.NoError(t, b.Close())

	require.NoError(t, a.Close())
	_, held := openDBs.Load(keyA)
	require.False(t, held, "the entry outlived its handle")
}

// A creation that is rolled back gives the file another inode, and the entry
// follows it. While that goes on, a second open of the database, by its name or
// through a symbolic link, waits and is refused, in in-process mode with the same
// error, and another new database on the volume can be opened.
func TestOpen_RegistryFollowsInodeOfRolledBackFile(t *testing.T) {
	for _, inProcess := range []bool{false, true} {
		for _, stage := range []string{"journal-playback", "journal-opened", "before-page1-sync", "after-page1-sync"} {
			t.Run(fmt.Sprintf("in-process %v, %s", inProcess, stage), func(t *testing.T) {
				dir := t.TempDir()
				path, link := filepath.Join(dir, "a.db"), filepath.Join(dir, "s.db")
				require.NoError(t, os.WriteFile(path, make([]byte, 40960), 0o600))
				require.NoError(t, os.WriteFile(path+creationJournalSuffix, creationJournalHdr(4096), 0o600))
				require.NoError(t, os.Symlink(path, link))
				fakeVolume(t, "", nil)
				opts := Options{InProcess: inProcess}
				var wg sync.WaitGroup
				var errs [3]error
				started := false
				testOpenStageHook = func(p *pager, s string) {
					if s != stage || p.path != path || started {
						return
					}
					started = true
					for i, name := range []string{path, link, filepath.Join(dir, "b.db")} {
						wg.Go(func() {
							db, err := Open(name, opts)
							if errs[i] = err; err == nil {
								errs[i] = db.Close()
							}
						})
					}
					time.Sleep(20 * time.Millisecond) // the opens above wait
				}
				t.Cleanup(func() { testOpenStageHook = nil })

				db, err := Open(path, opts)
				closeIfOpen(t, db)
				wg.Wait()
				testOpenStageHook = nil

				require.NoError(t, err)
				require.ErrorIs(t, errs[0], ErrDatabaseOpen)
				require.ErrorIs(t, errs[1], ErrDatabaseOpen)
				require.NoError(t, errs[2])
				_, err = Open(path, opts)
				require.ErrorIs(t, err, ErrDatabaseOpen)
				require.NoError(t, db.Close())
				openDBs.Range(func(key, p any) bool {
					require.NotSame(t, db.pager, p, "the entry %v outlived its handle", key)
					return true
				})
			})
		}
	}
}

// changingIno reports another inode with every stat of an empty file.
type changingIno struct {
	emptyFileFakeIno
	stats *atomic.Uint64
}

func (f changingIno) Stat() (os.FileInfo, error) {
	info, err := f.emptyFileFakeIno.Stat()
	if fake, ok := info.(fakeInoInfo); ok && info.Size() == 0 {
		fake.sys.Ino += f.stats.Add(1)
	}
	return info, err
}

// The inode of an empty file on such a volume does not say whether the file is still
// the one at the path: a database is created in it.
func TestOpen_CreatesWhereAnEmptyFilesInodeChanges(t *testing.T) {
	var stats atomic.Uint64
	SetVFS(VFS{OpenFile: func(name string, flag int, perm os.FileMode) (File, error) {
		f, err := os.OpenFile(name, flag, perm)
		if err != nil {
			return nil, err
		}
		return changingIno{emptyFileFakeIno{f}, &stats}, nil
	}})
	t.Cleanup(ResetVFS)
	modelUnstableEmptyInode(t)
	db, err := testOpen(t, filepath.Join(t.TempDir(), "a.db"), Options{})
	require.NoError(t, err)
	require.NoError(t, db.Close())
	require.Greater(t, stats.Load(), uint64(1))
}

// On such a volume an open that has an empty file, and finds a database at the path
// when it has the lock, does not take that database's log and journal for its own.
func TestOpen_EmptyFileReplacedWhereItsInodeSaysNothing(t *testing.T) {
	path := filepath.Join(t.TempDir(), "a.db")
	want := map[string]string{"a.db": string(referenceEmptyPage1(t, DefaultOptions())), "a.db-wal": "its log"}
	replaced := false
	SetVFS(VFS{OpenFile: func(name string, flag int, perm os.FileMode) (File, error) {
		f, err := os.OpenFile(name, flag, perm)
		if err != nil {
			return nil, err
		}
		if name == path && flag&os.O_CREATE != 0 && !replaced {
			replaced = true
			require.NoError(t, os.Remove(path))
			for name, content := range want {
				require.NoError(t, os.WriteFile(filepath.Join(filepath.Dir(path), name), []byte(content), 0o644))
			}
		}
		return emptyFileFakeIno{f}, nil
	}})
	t.Cleanup(ResetVFS)
	modelUnstableEmptyInode(t)
	_, err := testOpen(t, path, DefaultOptions())
	require.ErrorIs(t, err, ErrDatabaseMoved)
	require.True(t, replaced)
	require.Equal(t, want, filesOf(t, filepath.Dir(path)))
	db, err := testOpen(t, path, DefaultOptions())
	require.NoError(t, err)
	require.NoError(t, db.Close())
}

// The file is renamed, and another database is at the path, when an open is about to
// open the log and the wal-index by name. They are that one's: the open fails, and with
// ErrDatabaseMoved where that log does not fit its own file.
func TestOpen_FileMovedBeforeItsLogOpens(t *testing.T) {
	forEachLockMode(t, func(t *testing.T, inProcess bool) {
		for _, pageSize := range []uint32{DefaultPageSize, 2 * DefaultPageSize} {
			path, other := filepath.Join(t.TempDir(), "a.db"), filepath.Join(t.TempDir(), "other.db")
			opts := DefaultOptions()
			opts.InProcess = inProcess
			otherOpts := opts
			otherOpts.PageSize = pageSize
			require.NoError(t, os.WriteFile(path, referenceEmptyPage1(t, opts), 0o644))
			freshPageBufferPool(t)
			db, err := testOpen(t, other, otherOpts)
			require.NoError(t, err)
			createPutRow(t, db, "other")
			files := map[string][]byte{} // as a killed process leaves them
			for _, suffix := range []string{"", "-wal"} {
				files[suffix], err = os.ReadFile(other + suffix)
				require.NoError(t, err)
				require.NotEmpty(t, files[suffix])
			}
			require.NoError(t, db.Close())

			freshPageBufferPool(t)
			moved := false
			SetVFS(VFS{OpenFile: func(name string, flag int, perm os.FileMode) (File, error) {
				if name == path+"-wal" && !moved {
					moved = true
					require.NoError(t, os.Rename(path, path+".moved"))
					for suffix, content := range files {
						require.NoError(t, os.WriteFile(path+suffix, content, 0o644))
					}
				}
				return os.OpenFile(name, flag, perm)
			}})
			t.Cleanup(ResetVFS)
			_, err = testOpen(t, path, opts)
			require.ErrorIs(t, err, ErrDatabaseMoved)
			require.NotErrorIs(t, err, ErrCorrupt)
			require.True(t, moved)
			freshPageBufferPool(t)
			db, err = testOpen(t, path, otherOpts)
			require.NoError(t, err)
			createRequireRow(t, db, "other")
			require.NoError(t, db.Close())
		}
	})
}

// Nor does it take something that is not a file for its own.
func TestOpen_EmptyFileReplacedByADevice(t *testing.T) {
	dir := t.TempDir()
	link := filepath.Join(dir, "a.db")
	require.NoError(t, os.Symlink(os.DevNull, link))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "empty"), nil, 0o600))
	info, err := os.Stat(filepath.Join(dir, "empty"))
	require.NoError(t, err)
	p := &pager{path: link, unstableVolume: true}
	require.ErrorIs(t, p.unmovedAtCreate(info), ErrDatabaseMoved)
	p.path = filepath.Join(dir, "empty")
	require.NoError(t, p.unmovedAtCreate(info))
}

// Opens on such a volume serialize on the creator: while it holds the mutex
// before writing page 1, a second open of its path, an open through a
// symlink to it and an open of a different new database, each on its own
// goroutine, wait; then the first two are refused by inode and the third
// succeeds. Without the mutex the symlink spelling would create the file
// too and the loser's page 1 would land in the winner's file.
func TestOpen_OpensOnUnstableVolumeSerializeOnCreate(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "a.db")
	link := filepath.Join(dir, "s.db")
	require.NoError(t, os.Symlink(path, link)) // dangling until created
	var same, viaLink, other *DB
	var sameErr, linkErr, otherErr error
	var wg sync.WaitGroup
	fakeVolume(t, "a.db", func(s *stallingFile) {
		s.onFirstWrite = func() {
			wg.Add(3)
			go func() { defer wg.Done(); same, sameErr = Open(path, Options{}) }()
			go func() { defer wg.Done(); viaLink, linkErr = Open(link, Options{}) }()
			go func() { defer wg.Done(); other, otherErr = Open(filepath.Join(dir, "b.db"), Options{}) }()
			time.Sleep(20 * time.Millisecond) // the opens above reach the mutex
		}
	})

	a, err := Open(path, Options{})
	closeIfOpen(t, a)
	wg.Wait()
	closeIfOpen(t, same)
	closeIfOpen(t, viaLink)
	closeIfOpen(t, other)
	require.NoError(t, err, "the creator lost its own file")
	require.ErrorIs(t, sameErr, ErrDatabaseOpen)
	require.ErrorIs(t, linkErr, ErrDatabaseOpen, "another spelling of the file being created got through")
	require.NoError(t, otherErr, "a different new database was refused while another was being created")
	createNS(t, a, "ns")
	putN(t, a, "ns", 10, 16)
}

// A handle keyed by path (its stats saw the file empty) whose file has
// content by its create/existing decision — another process created it —
// joins the file by inode there: a later same-path open is refused.
func TestOpen_PathKeyedOpenJoinsContentByInode(t *testing.T) {
	dir := t.TempDir()
	freshPageBufferPool(t)
	tmpl, err := Open(filepath.Join(dir, "tmpl.db"), Options{})
	require.NoError(t, err)
	require.NoError(t, tmpl.Close())
	page1, err := os.ReadFile(filepath.Join(dir, "tmpl.db"))
	require.NoError(t, err)

	path := filepath.Join(dir, "a.db")
	fakeVolume(t, "a.db", func(s *stallingFile) {
		s.onStat = func(n int32) {
			if n != 1 { // after the key stat, before the create/existing decision
				return
			}
			w, err := os.OpenFile(path, os.O_WRONLY, 0)
			require.NoError(t, err)
			_, err = w.WriteAt(page1, 0)
			require.NoError(t, err)
			require.NoError(t, w.Close())
		}
	})

	x, err := Open(path, Options{})
	require.NoError(t, err)
	closeIfOpen(t, x)
	abs, err := filepath.Abs(path)
	require.NoError(t, err)
	require.NotEqual(t, abs, x.pager.registryKey, "the handle kept its path key on a file with content")

	d, err := Open(path, Options{})
	closeIfOpen(t, d)
	require.ErrorIs(t, err, ErrDatabaseOpen, "a same-path second open got past the registry")
}

// Two spellings of one crash-stale empty file: the first opener holds the
// mutex before writing page 1; the second, through a symlink, waits, then
// finds the inode held and is refused before it opens a WAL: one handle,
// one WAL, next to the surviving spelling.
func TestOpen_TwoSpellingsSettleBeforeWAL(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "a.db")
	link := filepath.Join(dir, "s.db")
	require.NoError(t, os.WriteFile(path, nil, 0o644))
	require.NoError(t, os.Symlink(path, link))

	var c *DB
	var cErr error
	done := make(chan struct{})
	fakeVolume(t, "a.db", func(s *stallingFile) {
		s.onFirstWrite = func() {
			go func() {
				defer close(done)
				c, cErr = Open(link, Options{}) // the other spelling, waiting on the mutex
			}()
			time.Sleep(20 * time.Millisecond)
		}
	})

	x, xErr := Open(path, Options{})
	closeIfOpen(t, x)
	<-done
	closeIfOpen(t, c)
	require.NoError(t, xErr)
	require.ErrorIs(t, cErr, ErrDatabaseOpen, "both spellings of one file ended up open")
	createNS(t, x, "ns")
	_, err := os.Stat(path + "-wal")
	require.NoError(t, err, "the surviving handle's WAL sits next to its spelling")
	_, err = os.Stat(link + "-wal")
	require.True(t, os.IsNotExist(err), "the refused spelling opened a WAL")
}

// On such a volume every open waits for one that creates. A VACUUM INTO writes for as
// long as its database is large, and lets them go on as soon as its file has an
// inode: another database is opened meanwhile, and its own path is refused. So it is
// where a killed one has left a part of its copy.
func TestVacuumInto_UnstableVolume(t *testing.T) {
	db, want := holedFile(t, Options{Checksum: true, CacheSize: 20}, 160)
	tx := beginRead(t, db)
	dir := t.TempDir()
	path, link := filepath.Join(dir, "a.db"), filepath.Join(dir, "s.db")
	require.NoError(t, os.Symlink(path, link))
	fakeVolume(t, "", nil)
	defer func() { testOpenStageHook = nil }()
	for i, fails := range []bool{true, false, true, false} {
		if i >= 2 {
			require.NoError(t, os.WriteFile(path, make([]byte, 40960), 0o600))
			require.NoError(t, os.WriteFile(path+creationJournalSuffix, creationJournalHdr(4096), 0o600))
		}
		reached := false
		ending, cancel := context.WithCancel(context.Background())
		defer cancel()
		meanwhile := func() {
			reached = true
			done := make(chan struct{})
			go func() {
				defer close(done)
				other, err := Open(filepath.Join(dir, "b.db"), Options{})
				if err == nil {
					err = other.Close()
				}
				assert.NoError(t, err)
				for _, p := range []string{path, link} {
					_, err := Open(p, Options{})
					assert.ErrorIs(t, err, ErrDatabaseOpen, p)
				}
			}()
			select {
			case <-done:
			case <-time.After(10 * time.Second):
				assert.Fail(t, "the opens wait")
			}
			if fails {
				cancel()
			}
		}
		err := vacuumInto(tx, path, nil, func(n int) error {
			if n == 1 {
				meanwhile()
			}
			return ending.Err()
		})
		require.True(t, reached)
		if fails {
			require.ErrorIs(t, err, context.Canceled)
			require.Zero(t, fileSize(t, path))
			continue
		}
		require.NoError(t, err)
		require.NoFileExists(t, path+creationJournalSuffix)
		out, err := Open(path, db.BackupDestinationOptions())
		require.NoError(t, err)
		requireNow(t, out, want)
		require.NoError(t, out.Close())
	}
}

// The file of a copy is renamed at its end, and another creation has begun at the path:
// its file is still empty, and has no inode of its own. The copy that fails empties its
// file, which has none then either, and leaves the journal of the other one.
func TestVacuumInto_UnstableVolumeNextJournal(t *testing.T) {
	db, _ := holedFile(t, Options{InMemory: true}, 10)
	for _, at := range []string{"filled", "journal-deleted"} {
		t.Run(at, func(t *testing.T) {
			path, moved := filepath.Join(t.TempDir(), "a.db"), filepath.Join(t.TempDir(), "moved.db")
			fakeVolume(t, "", nil)
			testOpenStageHook = func(_ *pager, stage string) {
				if stage == at {
					require.NoError(t, os.Rename(path, moved))
					require.NoError(t, os.WriteFile(path, nil, 0o600))
					require.NoError(t, os.WriteFile(path+creationJournalSuffix+".new", creationJournalHdr(4096), 0o600))
					require.NoError(t, os.Rename(path+creationJournalSuffix+".new", path+creationJournalSuffix))
				}
			}
			testSyncDirHook = failedFullSync
			defer func() { testOpenStageHook, testSyncDirHook = nil, nil }()
			require.Error(t, vacuumInto(beginRead(t, db), path, nil, nil))
			require.Zero(t, fileSize(t, moved))
			require.Equal(t, map[string]string{"a.db": "", "a.db-journal": string(creationJournalHdr(4096))}, filesOf(t, filepath.Dir(path)))
		})
	}
}

// A copy that fails empties its file, which loses its inode with that. An open of the
// path meanwhile waits until the file is closed and its entry is gone, and makes a
// database there, also if the file of the copy has been renamed.
func TestVacuumInto_UnstableVolumeOpenDuringTheRollback(t *testing.T) {
	db, _ := holedFile(t, Options{InMemory: true}, 10)
	for _, inProcess := range []bool{false, true} {
		for _, renamed := range []bool{false, true} {
			t.Run(fmt.Sprintf("in-process %v, renamed %v", inProcess, renamed), func(t *testing.T) {
				path := filepath.Join(t.TempDir(), "a.db")
				opts := Options{InProcess: inProcess}
				var other *DB
				var openErr error
				var done chan struct{}
				defer func() { // before the VFS goes, also when a check ends the test
					if done != nil {
						<-done
					}
					if other != nil {
						_ = other.Close()
					}
				}()
				failing := false
				fakeVolume(t, "a.db", func(s *stallingFile) {
					s.onClose = func() { time.Sleep(20 * time.Millisecond) }
				}, func(f File) error {
					if info, err := f.Stat(); failing && done == nil && err == nil && info.Size() == 0 {
						done = make(chan struct{})
						go func() {
							defer close(done)
							other, openErr = Open(path, opts)
						}()
						time.Sleep(20 * time.Millisecond)
					}
					return nil
				})
				err := vacuumInto(beginRead(t, db), path, nil, func(int) error {
					failing = true
					if renamed {
						require.NoError(t, os.Rename(path, path+".moved"))
					}
					return errInjectedFault
				})
				require.ErrorIs(t, err, errInjectedFault)
				require.NotNil(t, done)
				<-done
				require.NoError(t, openErr)
				require.NoError(t, other.Close())
			})
		}
	}
}

// The first look of an open finds a database, and lets go of the mutex. By the time it
// has its lock the file is what a dead creator left. It empties the file, which gets
// another inode, and an open that comes before it is registered by that one waits.
func TestOpen_JournalFoundAfterTheFirstLook(t *testing.T) {
	for _, inProcess := range []bool{false, true} {
		for _, at := range []string{"journal-playback", "before-page1-sync", "after-page1-sync"} {
			t.Run(fmt.Sprintf("in-process %v, %s", inProcess, at), func(t *testing.T) {
				path := filepath.Join(t.TempDir(), "a.db")
				require.NoError(t, os.WriteFile(path, make([]byte, 40960), 0o600))
				fakeVolume(t, "", nil)
				looks, open := 0, osOpenFile
				osOpenFile = func(name string, flag int, perm os.FileMode) (File, error) {
					f, err := open(name, flag, perm)
					if name == path+creationJournalSuffix && flag&os.O_RDWR == 0 {
						if looks++; looks == 1 {
							require.ErrorIs(t, err, os.ErrNotExist)
							require.NoError(t, os.WriteFile(name, creationJournalHdr(4096), 0o600))
						}
					}
					return f, err
				}
				var second error
				var wg sync.WaitGroup
				defer wg.Wait()
				testOpenStageHook = func(_ *pager, stage string) {
					if stage != at {
						return
					}
					testOpenStageHook = nil
					wg.Go(func() { _, second = Open(path, Options{InProcess: inProcess}) })
					time.Sleep(20 * time.Millisecond)
				}
				t.Cleanup(func() { testOpenStageHook = nil })
				db, err := Open(path, Options{InProcess: inProcess})
				wg.Wait()
				require.NoError(t, err)
				require.NoError(t, db.Close())
				require.ErrorIs(t, second, ErrDatabaseOpen)
			})
		}
	}
}

// An open that fails keeps the mutex until its file is closed and its entry is gone.
// One that comes while it ends would find the file locked, by this process and not by
// another one, as its error says in in-process mode.
func TestOpen_FailedCreationKeepsTheMutexToItsEnd(t *testing.T) {
	for _, inProcess := range []bool{false, true} {
		t.Run(fmt.Sprintf("in-process %v", inProcess), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "a.db")
			opts := Options{InProcess: inProcess}
			failed := errors.New("injected: input/output error")
			var second *DB
			var secondErr error
			done := make(chan struct{})
			free := false
			fakeVolume(t, "a.db", func(s *stallingFile) {
				s.onClose = func() {
					if free = unstableOpenMu.TryLock(); free {
						unstableOpenMu.Unlock()
					}
					go func() {
						defer close(done)
						second, secondErr = Open(path, opts)
					}()
					select {
					case <-done:
					case <-time.After(20 * time.Millisecond): // it waits
					}
				}
			}, func(f File) error {
				if _, first := f.(*stallingFile); first { // page 1 is written, the entry has the path yet
					return failed
				}
				return f.Sync()
			})

			_, err := Open(path, opts)
			<-done
			closeIfOpen(t, second)

			require.ErrorIs(t, err, failed)
			require.NoError(t, secondErr)
			require.False(t, free, "the mutex is free, the file is open")
			createPutRow(t, second, "x")
		})
	}
}

// The open that takes the mutex again has the lock on the file, and the one that has
// the mutex waits for that lock, because another process had emptied the file when it
// came. Its busy handler ends that wait, and the first one creates the database.
func TestOpen_MutexIsHeldByAnOpenThatWaitsForTheFile(t *testing.T) {
	if dbLock.perProcess() {
		t.Skip("a flock keeps the two opens of this process apart; such a volume is one of macOS, which has no other lock")
	}
	path := filepath.Join(t.TempDir(), "a.db")
	require.NoError(t, os.WriteFile(path, make([]byte, 40960), 0o600))
	var second error
	var wg sync.WaitGroup
	defer wg.Wait()
	waits := make(chan struct{})
	var once sync.Once
	fakeVolume(t, "a.db", func(s *stallingFile) {
		s.onStat = func(n int32) {
			switch n {
			case 2: // the first look, which lets go of the mutex
				require.NoError(t, os.Truncate(path, 0))
			case 4: // the look under the exclusive lock
				wg.Go(func() { _, second = Open(path, Options{}) })
				<-waits
			}
		}
	})
	testOpenStageHook = func(_ *pager, stage string) {
		if stage == "db-lock-busy" {
			once.Do(func() { close(waits) })
		}
	}
	t.Cleanup(func() { testOpenStageHook = nil })
	db, err := Open(path, Options{})
	wg.Wait()
	require.NoError(t, err)
	require.ErrorIs(t, second, ErrBusy)
	createPutRow(t, db, "x")
	require.NoError(t, db.Close())
}

// The journal a playback has open is looked for where the VFS keeps it, and an error of
// that look does not say that the file was renamed.
func TestOpen_PlaybackLooksForItsJournalThroughTheVFS(t *testing.T) {
	for _, fails := range []bool{false, true} {
		t.Run(fmt.Sprintf("the look fails %v", fails), func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "known to the VFS", "a.db")
			require.NoError(t, os.WriteFile(filepath.Join(dir, "a.db"), make([]byte, 40960), 0o600))
			require.NoError(t, os.WriteFile(filepath.Join(dir, "a.db"+creationJournalSuffix), creationJournalHdr(4096), 0o600))
			fakeVolume(t, "", nil)
			open, looks := osOpenFile, 0
			osOpenFile = func(name string, flag int, perm os.FileMode) (File, error) {
				if name == path+creationJournalSuffix && calledFrom(".hasName") {
					if looks++; fails {
						return nil, errInjectedFault
					}
				}
				return open(filepath.Join(dir, filepath.Base(name)), flag, perm)
			}
			remove := osRemove
			osRemove = func(name string) error { return remove(filepath.Join(dir, filepath.Base(name))) }

			db, err := Open(path, Options{InProcess: true})
			closeIfOpen(t, db)

			require.Equal(t, 1, looks)
			if fails {
				require.ErrorIs(t, err, errInjectedFault)
				require.NotErrorIs(t, err, ErrDatabaseMoved)
				return
			}
			require.NoError(t, err)
			createPutRow(t, db, "x")
		})
	}
}

// A playback empties the file, and while it syncs that, the file is renamed and another
// creation begins at the path. Two empty files cannot be told apart on such a volume,
// but the journals can: that of the other creation stays.
func TestOpen_FileReplacedDuringAPlaybackWhereItsInodeSaysNothing(t *testing.T) {
	path := filepath.Join(t.TempDir(), "a.db")
	journal := path + creationJournalSuffix
	require.NoError(t, os.WriteFile(path, make([]byte, 40960), 0o600))
	require.NoError(t, os.WriteFile(journal, creationJournalHdr(4096), 0o600))
	replaced := false
	fakeVolume(t, "", nil, func(f File) error {
		if !replaced {
			replaced = true
			info, err := os.Stat(path)
			require.NoError(t, err)
			require.Zero(t, info.Size())
			require.NoError(t, os.Rename(path, path+".moved"))
			require.NoError(t, os.WriteFile(path, nil, 0o600))
			require.NoError(t, os.Remove(journal))
			require.NoError(t, os.WriteFile(journal, creationJournalHdr(512), 0o600))
		}
		return f.Sync()
	})

	_, err := Open(path, Options{})

	require.ErrorIs(t, err, ErrDatabaseMoved)
	require.True(t, replaced)
	require.Equal(t, map[string]string{
		"a.db": "", "a.db.moved": "", "a.db" + creationJournalSuffix: string(creationJournalHdr(512)),
	}, filesOf(t, filepath.Dir(path)))
}

func forEachLockMode(t *testing.T, f func(t *testing.T, inProcess bool)) {
	for _, inProcess := range []bool{false, true} {
		t.Run(map[bool]string{false: "multiprocess", true: "inprocess"}[inProcess], func(t *testing.T) {
			f(t, inProcess)
		})
	}
}
