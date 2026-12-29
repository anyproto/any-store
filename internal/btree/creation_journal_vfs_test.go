//go:build vfs && (linux || darwin) && (amd64 || arm64)

package btree

import (
	"bytes"
	"errors"
	"io"
	"maps"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

// powerLossFS is a VFS over the real file system that keeps what a power
// loss would leave of the files opened through it, on a file system that
// makes nothing durable before it is synced:
//
//   - a file's content is durable as of its last sync (Fdatasync);
//   - a name is durable as of the last sync of its directory (syncDir): a
//     name created since then is lost, and a name removed since then comes
//     back, naming the file it named, with that file's last synced content.
//
// image writes that state out. Files that were in the directory before the
// test adopted it are durable as they were.
//
// trace, when set, gets every event on the database file and its journal
// (create, write, truncate, sync, remove), the WAL's creates, syncs and
// removes, and the directory syncs. It runs with mu held.
//
// wrote, when set, runs after every write and truncate of a file and before and
// after every sync, without mu. randomImage then writes out what else a power loss
// there could leave: any part of what is not synced yet.
type powerLossFS struct {
	mu       sync.Mutex
	dir      os.FileInfo // the directory the files are in
	nextIno  int
	names    map[string]int // the names that exist now, and the file each names
	synced   map[int][]byte // each file's content at its last sync
	durable  map[string]int // the names as the last directory sync left them
	failSync func(name string) error
	trace    func(event string)
	wrote    func(event string)
	lie      func(name string) bool // of a sync that makes nothing durable
	unsynced map[int][]lossyWrite   // of each file, kept when wrote is set
	// lazyDirs is how APFS and HFS+ are: a plain fsync of a directory makes nothing
	// durable, and the sync of any file, or a full one of the directory, all names.
	lazyDirs bool
}

// lossyWrite is a write that no sync has made durable, or a truncate, with no
// data, to off.
type lossyWrite struct {
	off  int64
	data []byte
}

type powerLossFile struct {
	*os.File
	ino int
	fs  *powerLossFS
}

func (f powerLossFile) WriteAt(b []byte, off int64) (int, error) {
	n, err := f.File.WriteAt(b, off)
	f.fs.keep("write", f, lossyWrite{off, b[:n]})
	if err == nil && !strings.HasSuffix(f.Name(), "-wal") {
		f.fs.mu.Lock()
		f.fs.record("write", f.Name())
		f.fs.mu.Unlock()
	}
	return n, err
}

func (f powerLossFile) Truncate(size int64) error {
	err := f.File.Truncate(size)
	if err == nil {
		f.fs.keep("truncate", f, lossyWrite{off: size})
	}
	if err == nil && !strings.HasSuffix(f.Name(), "-wal") {
		f.fs.mu.Lock()
		f.fs.record("truncate", f.Name())
		f.fs.mu.Unlock()
	}
	return err
}

// keep records a write for randomImage.
func (fs *powerLossFS) keep(event string, f powerLossFile, w lossyWrite) {
	if fs.wrote == nil || strings.HasSuffix(f.Name(), "-shm") {
		return
	}
	w.data = bytes.Clone(w.data)
	fs.mu.Lock()
	fs.unsynced[f.ino] = append(fs.unsynced[f.ino], w)
	fs.mu.Unlock()
	fs.wrote(event + " " + filepath.Base(f.Name()))
}

// newPowerLossFS installs a powerLossFS over dir for the rest of the test.
func newPowerLossFS(t *testing.T, dir string) *powerLossFS {
	t.Helper()
	fs := &powerLossFS{names: map[string]int{}, synced: map[int][]byte{}, durable: map[string]int{}}
	var err error
	fs.dir, err = os.Stat(dir)
	require.NoError(t, err)
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	for _, e := range entries {
		name := filepath.Join(dir, e.Name())
		content, err := os.ReadFile(name)
		require.NoError(t, err)
		fs.nextIno++
		fs.names[name], fs.durable[name], fs.synced[fs.nextIno] = fs.nextIno, fs.nextIno, content
	}
	SetVFS(fs.vfs())
	testSyncDirHook = fs.dirSynced
	t.Cleanup(func() {
		testSyncDirHook = nil
		ResetVFS()
	})
	return fs
}

func (fs *powerLossFS) record(event, name string) {
	if fs.trace != nil && !strings.HasSuffix(name, "-shm") {
		fs.trace(event + " " + filepath.Base(name))
	}
}

func (fs *powerLossFS) vfs() VFS {
	return VFS{
		OpenFile: func(name string, flag int, perm os.FileMode) (File, error) {
			_, statErr := os.Lstat(name)
			f, err := os.OpenFile(name, flag, perm)
			if err != nil {
				return nil, err
			}
			fs.mu.Lock()
			defer fs.mu.Unlock()
			ino, ok := fs.names[name]
			if !ok {
				fs.nextIno++
				ino = fs.nextIno
				fs.names[name], fs.synced[ino] = ino, nil
				if statErr == nil {
					// Made outside this file system: durable as it is.
					content, err := os.ReadFile(name)
					if err != nil {
						_ = f.Close()
						return nil, err
					}
					fs.durable[name], fs.synced[ino] = ino, content
				} else {
					fs.record("create", name)
				}
			}
			return powerLossFile{File: f, ino: ino, fs: fs}, nil
		},
		Remove: func(name string) error {
			err := os.Remove(name)
			if err == nil {
				fs.mu.Lock()
				delete(fs.names, name)
				fs.record("remove", name)
				fs.mu.Unlock()
			}
			return err
		},
		Fdatasync: func(f File) error {
			pf := f.(powerLossFile)
			if fs.failSync != nil {
				if err := fs.failSync(pf.Name()); err != nil {
					return err
				}
			}
			if fs.lie != nil && fs.lie(pf.Name()) {
				return nil
			}
			info, err := pf.Stat()
			if err != nil {
				return err
			}
			content := make([]byte, info.Size())
			if n, err := pf.ReadAt(content, 0); err != nil && !errors.Is(err, io.EOF) {
				return err
			} else {
				content = content[:n]
			}
			if fs.wrote != nil {
				fs.wrote("before the sync of " + filepath.Base(pf.Name()))
			}
			fs.mu.Lock()
			fs.synced[pf.ino] = content
			if fs.lazyDirs {
				fs.namesDurable()
			}
			delete(fs.unsynced, pf.ino)
			fs.record("sync", pf.Name())
			fs.mu.Unlock()
			if fs.wrote != nil {
				fs.wrote("sync " + filepath.Base(pf.Name()))
			}
			return nil
		},
	}
}

// dirSynced is testSyncDirHook. d is the descriptor that was synced: when it
// is the files' directory, the names in it are durable as they are now.
func (fs *powerLossFS) dirSynced(d *os.File, full bool) error {
	info, err := d.Stat()
	fs.mu.Lock()
	defer fs.mu.Unlock()
	if err != nil || !os.SameFile(info, fs.dir) {
		if fs.trace != nil {
			fs.trace("sync-dir of another directory: " + d.Name())
		}
		return nil
	}
	if full || !fs.lazyDirs {
		fs.namesDurable()
	}
	if fs.trace != nil {
		fs.trace("sync-dir")
	}
	return nil
}

// namesDurable makes the names durable as they are now. The caller holds mu.
func (fs *powerLossFS) namesDurable() {
	clear(fs.durable)
	for name, ino := range fs.names {
		fs.durable[name] = ino
	}
}

// durableFile returns what a power loss now would leave under name: whether
// the name is there, and the content.
func (fs *powerLossFS) durableFile(name string) (content []byte, ok bool) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	ino, ok := fs.durable[name]
	return fs.synced[ino], ok
}

// image writes what a power loss now would leave of the files into toDir. The wal-index is not among them: it does not outlive a reboot.
func (fs *powerLossFS) image(t *testing.T, toDir string) {
	t.Helper()
	fs.mu.Lock()
	defer fs.mu.Unlock()
	for name, ino := range fs.durable {
		if strings.HasSuffix(name, "-shm") {
			continue
		}
		require.NoError(t, os.WriteFile(filepath.Join(toDir, filepath.Base(name)), fs.synced[ino], 0o644))
	}
}

// randomImage writes one more state a power loss now could leave into toDir:
// each file as of its last sync, with a part of the writes since, some of them
// cut at a sector, and under the names of the last sync of the directory or those
// it has now.
func (fs *powerLossFS) randomImage(t *testing.T, toDir string, rnd *rand.Rand) {
	t.Helper()
	fs.mu.Lock()
	defer fs.mu.Unlock()
	names := fs.durable
	if rnd.Intn(2) == 0 {
		names = fs.names
	}
	for _, name := range slices.Sorted(maps.Keys(names)) { // the same with the same rnd
		ino := names[name]
		if strings.HasSuffix(name, "-shm") {
			continue
		}
		content := bytes.Clone(fs.synced[ino])
		grow := func(size int64) {
			if n := size - int64(len(content)); n > 0 {
				content = append(content, make([]byte, n)...)
			}
		}
		kept := []int{0, 50, 90, 100}[rnd.Intn(4)] // percent
		for _, w := range fs.unsynced[ino] {
			if rnd.Intn(100) >= kept {
				continue
			}
			if w.data == nil {
				grow(w.off)
				content = content[:w.off]
				continue
			}
			data := w.data
			if kept < 100 && rnd.Intn(10) == 0 {
				data = data[:min(len(data), 512*rnd.Intn(len(data)/512+1))]
			}
			grow(w.off + int64(len(data)))
			copy(content[w.off:], data)
		}
		require.NoError(t, os.WriteFile(filepath.Join(toDir, filepath.Base(name)), content, 0o644))
	}
}

// powerLossOpts are the options of the power-loss tests: every commit synced,
// no checkpoint unless the test asks for one.
func powerLossOpts(inProcess bool) Options {
	opts := DefaultOptions()
	opts.InProcess = inProcess
	opts.DisableAutoCheckpoint = true
	opts.NoCommitSync = false
	return opts
}

func forEachLockMode(t *testing.T, f func(t *testing.T, inProcess bool)) {
	for _, inProcess := range []bool{false, true} {
		t.Run(map[bool]string{false: "multiprocess", true: "inprocess"}[inProcess], func(t *testing.T) {
			f(t, inProcess)
		})
	}
}

// reopenAfterPowerLoss takes the image of dir while live is open, closes
// live, and opens the database of the image.
func reopenAfterPowerLoss(t *testing.T, fs *powerLossFS, dir string, opts Options, live *DB) *DB {
	t.Helper()
	after := t.TempDir()
	fs.image(t, after)
	require.NoError(t, live.Close())
	ResetVFS()
	testSyncDirHook = nil
	db, err := testOpen(t, filepath.Join(after, "test.db"), opts)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

var errCreatorDied = errors.New("the creator dies before its page 1 is synced")

// TestCreation_CommitOverADeadCreatorsPage1SurvivesPowerLoss: a creator
// writes page 1 and dies before the page is synced. Another process opens the
// path, commits a row with a synced commit, and the power goes. The row was
// acknowledged as durable: the open after the power loss must find it.
//
// The second process must therefore not build on the dead creator's page 1,
// which the power loss takes away: the database file comes back empty, and a
// WAL beside an empty database file is deleted, the acknowledged commit with
// it.
func TestCreation_CommitOverADeadCreatorsPage1SurvivesPowerLoss(t *testing.T) {
	forEachLockMode(t, func(t *testing.T, inProcess bool) {
		dir := t.TempDir()
		path := filepath.Join(dir, "test.db")
		opts := powerLossOpts(inProcess)
		fs := newPowerLossFS(t, dir)

		// The creator: its sync of the database file never happens.
		fs.failSync = func(name string) error {
			if name == path {
				return errCreatorDied
			}
			return nil
		}
		_, err := testOpen(t, path, opts)
		require.ErrorIs(t, err, errCreatorDied)
		fs.failSync = nil
		info, err := os.Stat(path)
		require.NoError(t, err)
		require.Equal(t, int64(opts.PageSize), info.Size(), "setup: the dead creator's page 1 is in the file")

		// The second process, and its acknowledged commit.
		db, err := testOpen(t, path, opts)
		require.NoError(t, err)
		createPutRow(t, db, "acknowledged")

		db = reopenAfterPowerLoss(t, fs, dir, opts, db)
		createRequireRow(t, db, "acknowledged")
		require.NoError(t, db.IntegrityCheck())
	})
}

// TestCreation_FirstCommitToANewWALSurvivesPowerLoss: a new database, one
// synced commit, and the power goes. The commit is in a WAL whose name was
// created after the last directory sync; the WAL's first sync syncs the
// directory too, so the name, and the commit with it, is still there.
func TestCreation_FirstCommitToANewWALSurvivesPowerLoss(t *testing.T) {
	forEachLockMode(t, func(t *testing.T, inProcess bool) {
		dir := t.TempDir()
		opts := powerLossOpts(inProcess)
		fs := newPowerLossFS(t, dir)

		db, err := testOpen(t, filepath.Join(dir, "test.db"), opts)
		require.NoError(t, err)
		createPutRow(t, db, "acknowledged")

		db = reopenAfterPowerLoss(t, fs, dir, opts, db)
		createRequireRow(t, db, "acknowledged")
		require.NoError(t, db.IntegrityCheck())
	})
}

// TestCreation_CommitToAWALAnotherHandleCreatedSurvivesPowerLoss: one handle
// creates the database and its WAL and closes without syncing the WAL; the
// next handle opens the WAL that is already there and commits. The WAL's name
// was never made durable by its creator, so the second handle's first sync
// of it syncs the directory too, as every SQLite WAL descriptor opened with
// the create flag does, whether or not its open created the file.
func TestCreation_CommitToAWALAnotherHandleCreatedSurvivesPowerLoss(t *testing.T) {
	forEachLockMode(t, func(t *testing.T, inProcess bool) {
		dir := t.TempDir()
		path := filepath.Join(dir, "test.db")
		opts := powerLossOpts(inProcess)
		fs := newPowerLossFS(t, dir)

		db, err := testOpen(t, path, opts)
		require.NoError(t, err)
		require.NoError(t, db.Close())
		require.FileExists(t, path+"-wal", "setup: the first handle's WAL")
		_, durable := fs.durableFile(path + "-wal")
		require.False(t, durable, "setup: the first handle made the WAL's name durable")

		db, err = testOpen(t, path, opts)
		require.NoError(t, err)
		createPutRow(t, db, "acknowledged")

		db = reopenAfterPowerLoss(t, fs, dir, opts, db)
		createRequireRow(t, db, "acknowledged")
		require.NoError(t, db.IntegrityCheck())
	})
}

// TestCreation_CommitAfterTheCreationsLastJournalStepSurvivesPowerLoss: the
// creation's last step, its journal's delete, is not durable when another
// open commits a row with a synced commit, and the power goes. The journal
// must not come back hot beside the database the row was committed to: a hot
// journal there truncates the database, and the WAL beside the empty file is
// deleted with the row.
func TestCreation_CommitAfterTheCreationsLastJournalStepSurvivesPowerLoss(t *testing.T) {
	forEachLockMode(t, func(t *testing.T, inProcess bool) {
		dir := t.TempDir()
		path := filepath.Join(dir, "test.db")
		opts := powerLossOpts(inProcess)
		fs := newPowerLossFS(t, dir)

		db, err := testOpen(t, path, opts)
		require.NoError(t, err)
		require.NoError(t, db.Close())
		require.NoFileExists(t, path+creationJournalSuffix)
		left, durable := fs.durableFile(path + creationJournalSuffix)
		require.True(t, durable, "setup: the journal's delete is durable")
		require.Equal(t, creationJournalHdr(opts.PageSize), left, "setup: the journal that would come back is not hot")

		db, err = testOpen(t, path, opts)
		require.NoError(t, err)
		createPutRow(t, db, "acknowledged")

		db = reopenAfterPowerLoss(t, fs, dir, opts, db)
		createRequireRow(t, db, "acknowledged")
		require.NoError(t, db.IntegrityCheck())
	})
}

// TestCreation_PowerLossAfterAKilledPlayback: a playback is killed after its
// truncation of the database file and before the sync, so the disk still
// holds the dead creator's page 1, marked by the hot journal. The next open
// finds an empty file beside that journal, replaces the journal with its own
// and dies before the new journal is synced; the directory reaches the disk
// with the old journal's name gone and the new one not there yet. The disk
// must not then hold the dead creator's page 1 with no hot journal beside it:
// the open after the power loss would take it for a database.
func TestCreation_PowerLossAfterAKilledPlayback(t *testing.T) {
	forEachLockMode(t, func(t *testing.T, inProcess bool) {
		dir := t.TempDir()
		path := filepath.Join(dir, "test.db")
		journal := path + creationJournalSuffix
		opts := powerLossOpts(inProcess)
		require.NoError(t, os.WriteFile(path, referenceEmptyPage1(t, opts), 0o644))
		require.NoError(t, os.WriteFile(journal, creationJournalHdr(opts.PageSize), 0o644))
		fs := newPowerLossFS(t, dir)

		// The playback that is killed before its sync.
		fs.failSync = func(name string) error {
			if name == path {
				return errCreatorDied
			}
			return nil
		}
		_, err := testOpen(t, path, opts)
		require.ErrorIs(t, err, errCreatorDied)
		info, err := os.Stat(path)
		require.NoError(t, err)
		require.Zero(t, info.Size(), "setup: the playback truncated the file")
		left, _ := fs.durableFile(path)
		require.NotEmpty(t, left, "setup: the truncation is durable")

		// The open that dies between the delete of the journal it found and
		// the sync of its own.
		fs.failSync = func(name string) error {
			if name == journal {
				return errCreatorDied
			}
			return nil
		}
		removed := false
		fs.trace = func(event string) {
			if event == "remove "+filepath.Base(journal) {
				removed = true
				fs.namesDurable()
			}
		}
		_, err = testOpen(t, path, opts)
		require.ErrorIs(t, err, errCreatorDied)
		require.True(t, removed, "setup: the journal found beside the empty file was not deleted")
		fs.failSync, fs.trace = nil, nil

		after := t.TempDir()
		fs.image(t, after)
		ResetVFS()
		testSyncDirHook = nil
		p := &pager{path: filepath.Join(after, "test.db")}
		hot, err := p.hasHotCreationJournal()
		require.NoError(t, err)
		if !hot {
			info, err := os.Stat(p.path)
			require.NoError(t, err)
			require.Zero(t, info.Size(), "the dead creator's page 1 is on disk with no hot journal beside it")
		}
		assertValidEmptyDB(t, p.path, opts)
	})
}

// TestCreationJournal_JournalFoundIsDeletedAfterTheDatabaseFilesSync: a
// journal found beside the database file is not written to. A hot one is
// played back in pager_playback's order, the truncation, the sync of the
// database file and then the journal's delete; one beside an empty file is
// deleted after a sync of that file. The creation then opens its own.
func TestCreationJournal_JournalFoundIsDeletedAfterTheDatabaseFilesSync(t *testing.T) {
	for _, hot := range []bool{true, false} {
		t.Run(map[bool]string{true: "hot", false: "beside an empty file"}[hot], func(t *testing.T) {
			forEachLockMode(t, func(t *testing.T, inProcess bool) {
				dir := t.TempDir()
				path := filepath.Join(dir, "test.db")
				opts := powerLossOpts(inProcess)
				var content []byte
				want := []string{"sync test.db", "remove test.db-journal", "create test.db-journal", "write test.db-journal"}
				if hot {
					content = referenceEmptyPage1(t, opts)
					want = append([]string{"truncate test.db"}, want...)
				}
				require.NoError(t, os.WriteFile(path, content, 0o644))
				require.NoError(t, os.WriteFile(path+creationJournalSuffix, creationJournalHdr(opts.PageSize), 0o644))
				fs := newPowerLossFS(t, dir)
				var events []string
				fs.trace = func(event string) { events = append(events, event) }

				db, err := testOpen(t, path, opts)
				require.NoError(t, err)
				defer func() { _ = db.Close() }()
				require.GreaterOrEqual(t, len(events), len(want))
				require.Equal(t, want, events[:len(want)])
			})
		})
	}
}

// TestCreation_PowerLossBeforeAnyCommitCreatesTheDatabaseAgain: a creation
// is committed by its journal's delete, which syncs no directory, as SQLite's
// delete of a journal in journal_mode=DELETE syncs none (pager.c:2109). With
// nothing committed to the database since, a power loss can bring the
// journal back, hot, beside the committed page 1. The next open rolls the
// creation back and creates the database again: nothing is lost.
func TestCreation_PowerLossBeforeAnyCommitCreatesTheDatabaseAgain(t *testing.T) {
	forEachLockMode(t, func(t *testing.T, inProcess bool) {
		dir := t.TempDir()
		path := filepath.Join(dir, "test.db")
		opts := powerLossOpts(inProcess)
		fs := newPowerLossFS(t, dir)

		db, err := testOpen(t, path, opts)
		require.NoError(t, err)
		require.NoError(t, db.Close())
		require.NoFileExists(t, path+creationJournalSuffix)

		after := t.TempDir()
		fs.image(t, after)
		ResetVFS()
		testSyncDirHook = nil
		require.FileExists(t, filepath.Join(after, "test.db"+creationJournalSuffix), "setup: the journal came back")

		seen, stop := creationStagesSeen(t)
		db, err = testOpen(t, filepath.Join(after, "test.db"), opts)
		stop()
		require.NoError(t, err)
		defer func() { _ = db.Close() }()
		require.Contains(t, *seen, "journal-playback")
		require.Contains(t, *seen, "journal-deleted")
		createPutRow(t, db, "after")
		require.NoError(t, db.IntegrityCheck())
	})
}

// TestCreationJournal_OrderOfTheSyncs records the syncs a creation and the
// commits after it make, as the file system sees them. The journal and its
// directory are synced before page 1 is written, the stale WAL's removal
// before that directory sync; page 1 is synced before the journal's delete.
// The writes are the file system's, and the directory sync is the one of the
// files' directory, told by the descriptor that was synced. The directory is
// synced once at the first sync of each descriptor opened
// with the create flag (the journal's, the WAL's of each open) and at no
// other sync.
func TestCreationJournal_OrderOfTheSyncs(t *testing.T) {
	forEachLockMode(t, func(t *testing.T, inProcess bool) {
		dir := t.TempDir()
		path := filepath.Join(dir, "test.db")
		require.NoError(t, os.WriteFile(path+"-wal", []byte("the log of a database that is gone"), 0o644))
		opts := powerLossOpts(inProcess)
		fs := newPowerLossFS(t, dir)
		var events []string
		fs.trace = func(event string) { events = append(events, event) }
		testOpenStageHook = func(_ *pager, stage string) { events = append(events, "stage "+stage) }
		t.Cleanup(func() { testOpenStageHook = nil })
		take := func() []string {
			got := events
			events = nil
			return got
		}
		// noDirSync fails on a directory sync among got, of the files'
		// directory or of another.
		noDirSync := func(got []string) {
			t.Helper()
			for _, e := range got {
				require.False(t, strings.HasPrefix(e, "sync-dir"), "a directory sync where none is due: %q", e)
			}
		}

		db, err := testOpen(t, path, opts)
		require.NoError(t, err)
		require.Equal(t, []string{
			"stage before-lock",
			"create test.db",
			"remove test.db-wal",
			"create test.db-journal",
			"stage journal-opened",
			"write test.db-journal",
			"stage before-journal-sync",
			"sync test.db-journal",
			"sync-dir",
			"stage before-page1-write",
			"write test.db",
			"stage before-page1-sync",
			"sync test.db",
			"stage before-journal-delete",
			"remove test.db-journal",
			"stage journal-deleted",
			"stage after-page1-sync",
			"create test.db-wal",
		}, take())

		createPutRow(t, db, "one")
		require.Equal(t, []string{"sync test.db-wal", "sync-dir", "sync test.db-wal"}, take(),
			"the WAL's header sync is its first, and syncs the directory")
		createPutRow(t, db, "two")
		require.Equal(t, []string{"sync test.db-wal"}, take())
		require.NoError(t, db.Checkpoint(CheckpointTruncate))
		require.Equal(t, []string{"sync test.db-wal", "write test.db", "truncate test.db", "sync test.db"}, slices.Compact(take()))
		createPutRow(t, db, "three")
		noDirSync(take())
		require.NoError(t, db.Close())
		take()

		// A second open of the same files: its WAL descriptor is opened
		// with the create flag too, and its first sync syncs the directory.
		db, err = testOpen(t, path, opts)
		require.NoError(t, err)
		defer func() { _ = db.Close() }()
		noDirSync(take())
		createPutRow(t, db, "four")
		got := take()
		require.Equal(t, []string{"sync test.db-wal", "sync-dir"}, got[:2])
		noDirSync(got[2:])
	})
}

// raceProbeFile is the file of Open's first, unlocked look at the header,
// with another process's work done around its read.
type raceProbeFile struct {
	*os.File
	beforeRead, afterRead func()
}

func (f *raceProbeFile) ReadAt(b []byte, off int64) (int, error) {
	if f.beforeRead != nil {
		f.beforeRead()
		f.beforeRead = nil
	}
	n, err := f.File.ReadAt(b, off)
	if f.afterRead != nil {
		f.afterRead()
		f.afterRead = nil
	}
	return n, err
}

// TestOpen_FirstLookRacingARecoveryDoesNotFail: Open's first look at a file
// stats a dead creator's page 1, another process plays the creation back
// (truncates the file) before the look reads it, and then creates the
// database and deletes the journal. The look read a file shorter than a
// header; the database is healthy by the time this open holds the lock, and
// the open must not fail with what the look saw.
func TestOpen_FirstLookRacingARecoveryDoesNotFail(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "test.db")
	opts := DefaultOptions()
	page1 := referenceEmptyPage1(t, opts)
	require.NoError(t, os.WriteFile(path, page1, 0o644))
	require.NoError(t, os.WriteFile(path+creationJournalSuffix, creationJournalHdr(opts.PageSize), 0o644))

	probed := false
	SetVFS(VFS{
		OpenFile: func(name string, flag int, perm os.FileMode) (File, error) {
			f, err := os.OpenFile(name, flag, perm)
			if err != nil || probed || name != path || flag != os.O_RDONLY {
				if err != nil {
					return nil, err
				}
				return f, nil
			}
			probed = true
			return &raceProbeFile{
				File: f,
				// The other process's playback.
				beforeRead: func() { require.NoError(t, os.Truncate(path, 0)) },
				// Its creation, committed.
				afterRead: func() {
					require.NoError(t, os.WriteFile(path, page1, 0o644))
					require.NoError(t, os.Remove(path+creationJournalSuffix))
				},
			}, nil
		},
	})
	t.Cleanup(ResetVFS)

	db, err := testOpen(t, path, opts)
	require.True(t, probed, "setup: the first look was not made")
	require.NoError(t, err)
	defer func() { _ = db.Close() }()
	createPutRow(t, db, "opener")
	require.NoError(t, db.IntegrityCheck())
}

// changedFile is a journal whose creator writes the header right after the first
// look at it.
type changedFile struct {
	File
	write func()
}

func (f *changedFile) Stat() (os.FileInfo, error) {
	defer f.write()
	return f.File.Stat()
}

func (f *changedFile) ReadAt(b []byte, off int64) (int, error) {
	defer f.write()
	return f.File.ReadAt(b, off)
}

// A look without the lock can meet a journal whose header a live creator is about to
// write: it is not hot, which is no error.
func TestCreationJournal_HeaderWrittenDuringTheLook(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.db")
	journal := path + creationJournalSuffix
	require.NoError(t, os.WriteFile(journal, nil, 0o644))
	SetVFS(VFS{OpenFile: func(name string, flag int, perm os.FileMode) (File, error) {
		f, err := os.OpenFile(name, flag, perm)
		if err != nil {
			return nil, err
		}
		return &changedFile{f, sync.OnceFunc(func() {
			require.NoError(t, os.WriteFile(journal, creationJournalHdr(DefaultPageSize), 0o644))
		})}, nil
	}})
	t.Cleanup(ResetVFS)
	p := &pager{path: path}
	for _, want := range []bool{false, true} {
		hot, err := p.hasHotCreationJournal()
		require.NoError(t, err)
		require.Equal(t, want, hot)
	}
}

// Nor is a journal hot that is cut below its header during such a look.
func TestCreationJournal_HeaderCutDuringTheLook(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.db")
	journal := path + creationJournalSuffix
	for _, left := range []int64{0, 1, creationJournalHdrSize - 1, creationJournalHdrSize} {
		require.NoError(t, os.WriteFile(journal, creationJournalHdr(DefaultPageSize), 0o644))
		SetVFS(VFS{OpenFile: func(name string, flag int, perm os.FileMode) (File, error) {
			f, err := os.OpenFile(name, flag, perm)
			if err != nil {
				return nil, err
			}
			return &changedFile{f, sync.OnceFunc(func() { require.NoError(t, os.Truncate(journal, left)) })}, nil
		}})
		t.Cleanup(ResetVFS)
		hot, err := (&pager{path: path}).hasHotCreationJournal()
		require.NoError(t, err, "%d bytes left", left)
		require.Equal(t, left == creationJournalHdrSize, hot)
	}
}

// The file of a creation is renamed, and the name of its journal comes back after a
// power loss: the journal is empty, and does nothing to a database at the path.
func TestCreation_JournalOfAMovedFileSurvivesPowerLossEmpty(t *testing.T) {
	forEachLockMode(t, func(t *testing.T, inProcess bool) {
		dir, after := t.TempDir(), t.TempDir()
		path := filepath.Join(dir, "test.db")
		fs := newPowerLossFS(t, dir)
		testOpenStageHook = func(_ *pager, stage string) {
			if stage == "before-journal-delete" {
				require.NoError(t, os.Rename(path, path+".moved"))
			}
		}
		defer func() { testOpenStageHook = nil }()
		_, err := testOpen(t, path, powerLossOpts(inProcess))
		require.ErrorIs(t, err, ErrDatabaseMoved)
		require.NoFileExists(t, path+creationJournalSuffix)

		fs.image(t, after)
		journal, ok := filesOf(t, after)["test.db"+creationJournalSuffix]
		require.True(t, ok, "setup: the journal came back")
		require.Empty(t, journal)
	})
}

// Every call an open that creates makes on a file fails once, or halfway. The error is
// that of the call, and the next open has the database, or creates it.
func TestCreation_EveryCallFails(t *testing.T) {
	forEachLockMode(t, func(t *testing.T, inProcess bool) {
		for _, torn := range []bool{false, true} {
			failed := map[string]int{}
			for n := 1; ; n++ {
				path := filepath.Join(t.TempDir(), "test.db")
				opts := powerLossOpts(inProcess)
				fs := &callFS{on: true, failAt: n, torn: torn}
				fs.install(t)
				db, err := testOpen(t, path, opts)
				ResetVFS()
				if len(fs.calls) < n {
					require.NoError(t, err)
					require.NoError(t, db.Close())
					break
				}
				call := fs.calls[n-1]
				if err == nil {
					require.NoError(t, db.Close(), call)
					// The first one only looks at the header. The second is that
					// of the database, and the others ask whose file is at the path.
					require.True(t, n == 1 || call != "open test.db", "call %d", n)
				} else {
					require.ErrorIs(t, err, errInjectedFault, call)
					failed[call]++
				}
				assertValidEmptyDB(t, path, opts)
			}
			for _, call := range []string{"write test.db-journal", "sync test.db-journal", "write test.db", "sync test.db", "remove test.db-journal", "open test.db-wal", "remove test.db-wal", "remove test.db-wal-shm"} {
				require.NotZero(t, failed[call], "%s: %v", call, failed)
			}
		}
	})
}
