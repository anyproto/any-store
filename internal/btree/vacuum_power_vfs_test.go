//go:build vfs && (linux || darwin) && (amd64 || arm64)

package btree

import (
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// powerLoss takes a database through vacuums, checkpoints, a log that starts
// over and growth past the size it had, and cuts the power at every sync and
// truncate, before and after it, and at some of the writes in between. What is
// left has to be a committed state, and not one before the last that is durable.
// lost names a sync that does nothing: of the "commit", of the "log" or of the
// "file". It returns the first thing found wrong.
func powerLoss(t *testing.T, opts Options, lost string, seed int64) (wrong error) {
	t.Helper()
	rnd := rand.New(rand.NewSource(seed))
	noSync := opts.NoCommitSync
	db, _ := holedFile(t, opts, 160)
	path := db.Path()
	require.NoError(t, db.Close())

	fs := newPowerLossFS(t, filepath.Dir(path))
	opts.NoCommitSync = noSync
	db, err := testOpen(t, path, opts)
	require.NoError(t, err)
	first, err := stateOfDB(db)
	require.NoError(t, err)
	states, durable, doing := []committedState{first}, 0, ""

	// The images are read without a power loss.
	plain := VFS{Fdatasync: func(File) error { return nil }}
	dir := filepath.Join(t.TempDir(), "image")
	images, writes, found := 0, 0, map[int]int{}
	cut := func(event string) {
		if writes++; wrong != nil || strings.HasPrefix(event, "write") && writes%7 != 0 {
			return
		}
		ResetVFS()
		SetVFS(plain)
		defer SetVFS(fs.vfs())
		for range 2 {
			require.NoError(t, os.RemoveAll(dir))
			require.NoError(t, os.Mkdir(dir, 0o700))
			fs.randomImage(t, dir, rnd)
			images++
			var st committedState
			image, err := Open(filepath.Join(dir, filepath.Base(path)), Options{InProcess: true})
			if err == nil {
				st, err = stateOfDB(image)
				require.NoError(t, image.Close())
			}
			i := slices.Index(states, st)
			if err == nil && i < durable {
				err = fmt.Errorf("state %d of %d is found, %d is durable", i, len(states), durable)
			}
			if err != nil {
				wrong = fmt.Errorf("%s, %s: %w", doing, event, err)
				return
			}
			found[i]++
		}
	}
	fs.unsynced = map[int][]lossyWrite{}
	fs.wrote = cut
	fs.lie = func(name string) bool {
		if strings.HasSuffix(name, "-wal") {
			return lost == "log" || lost == "commit" && doing == "commit"
		}
		return lost == "file"
	}

	commit := func(tx *WriteTx) {
		next, err := stateOf(&tx.ReadTx)
		require.NoError(t, err)
		states = append(states, next)
		doing = "commit"
		require.NoError(t, tx.Commit())
		if !noSync {
			durable = len(states) - 1
		}
	}
	vacuum := func() {
		doing = "vacuum"
		tx := beginWrite(t, db)
		require.NoError(t, tx.Vacuum(t.Context(), nil))
		commit(tx)
	}
	put := func(from, to int) {
		doing = "put"
		tx := beginWrite(t, db)
		ns, err := tx.GetNamespace("a")
		require.NoError(t, err)
		for _, r := range lastRows(to, 2500)[from:] {
			require.NoError(t, tx.Put(ns, r.key, r.value))
		}
		commit(tx)
	}
	checkpoint := func(mode CheckpointMode) {
		doing = "checkpoint"
		require.NoError(t, db.Checkpoint(mode))
		durable = len(states) - 1
	}
	vacuum()
	checkpoint(CheckpointPassive)
	put(0, 40) // the log starts over
	vacuum()
	put(40, 300) // past the size the file had
	require.Greater(t, db.pager.dbSize.Load(), first.size)
	checkpoint(CheckpointTruncate)
	put(300, 320)
	vacuum()
	checkpoint(CheckpointPassive)
	fs.wrote = nil
	if wrong == nil {
		last, err := stateOfDB(db)
		require.NoError(t, err)
		require.Equal(t, states[len(states)-1], last)
	}
	require.NoError(t, db.Close())
	ResetVFS()
	testSyncDirHook = nil
	t.Logf("%d writes and syncs, %d images: by state %v", writes, images, found)
	if wrong == nil {
		for i := range states {
			require.NotZero(t, found[i], "state %d", i)
		}
	}
	return wrong
}

// A power loss leaves the database before a vacuum or the one after it, and with
// synced commits the one after it once the commit has returned. Without any of
// the three syncs this rests on it leaves something else.
func TestVacuum_PowerLoss(t *testing.T) {
	tempFilesIn(t)
	opts := Options{InProcess: true, DisableAutoCheckpoint: true, Checksum: true, CacheSize: 20}
	for _, noSync := range []bool{false, true} {
		for _, format := range []uint32{5, 6} {
			if testing.Short() && format == 5 {
				continue
			}
			t.Run(fmt.Sprintf("no commit sync %v, format %d", noSync, format), func(t *testing.T) {
				opts := opts
				opts.NoCommitSync, opts.SchemaFormat = noSync, format
				require.NoError(t, powerLoss(t, opts, "", int64(format)))
			})
		}
	}
	for _, lost := range []string{"commit", "log", "file"} {
		t.Run("without the sync of the "+lost, func(t *testing.T) {
			opts := opts
			opts.NoCommitSync = lost != "commit"
			wrong := powerLoss(t, opts, lost, 1)
			require.Error(t, wrong)
			what, _, _ := strings.Cut(wrong.Error(), "\n")
			t.Log(what)
		})
	}
}

// fatalFile kills the process at its n-th write, which can be half done then.
type fatalFile struct {
	File
	n    int
	half bool
	die  func()
}

func (f *fatalFile) WriteAt(b []byte, off int64) (int, error) {
	if f.n--; f.n == 0 {
		if f.half {
			_, _ = f.File.WriteAt(b[:len(b)/2], off)
		}
		f.die()
	}
	return f.File.WriteAt(b, off)
}

// The steps of TestVacuumCrash_Killed that lie inside the writing of a file.
func init() {
	crashSteps = append(crashSteps,
		crashStep{"half of the commit's frames written", "", func(db *DB, die func()) {
			testWriterFinishHook = func() {
				db.pager.wal.file = &fatalFile{File: db.pager.wal.file, n: 1, half: true, die: die}
			}
		}, false, 0, 0},
		crashStep{"half a page checkpointed", "the commit", func(db *DB, die func()) {
			db.pager.file = &fatalFile{File: db.pager.file, n: 30, half: true, die: die}
		}, false, 1, 1},
		crashStep{"file truncated and synced", "the commit", func(db *DB, die func()) {
			SetVFS(VFS{Fdatasync: func(f File) error {
				err := f.Sync()
				if f == File(db.pager.file) {
					die()
				}
				return err
			}})
		}, false, 1, 1},
	)
}

// The mapping is as short as the file also when the sync after the truncate
// fails, and the next checkpoint does both again.
func TestVacuum_MmapSyncFails(t *testing.T) {
	tempFilesIn(t)
	db, want := holedFile(t, Options{MmapSize: 64 << 20, DisableAutoCheckpoint: true, CacheSize: 20}, 600)
	require.NoError(t, db.Checkpoint(CheckpointTruncate))
	m, full := db.pager.dbMmap, fileSize(t, db.Path())
	require.NoError(t, m.remap(full))
	vacuum(t, db)
	SetVFS(VFS{Fdatasync: func(f File) error {
		if f == File(db.pager.file) {
			return errInjectedFault
		}
		return nil
	}})
	defer ResetVFS()
	require.ErrorIs(t, db.Checkpoint(CheckpointPassive), errInjectedFault)
	small := fileSize(t, db.Path())
	require.Less(t, small, full)
	require.EqualValues(t, small, len(m.region))
	requireNow(t, db, want)
	ResetVFS()
	require.NoError(t, db.Checkpoint(CheckpointPassive))
	requireNow(t, db, want)
	require.EqualValues(t, small, len(m.region))
}

// powerLossInto cuts the power at every write, truncate and sync of a VacuumInto,
// and after it. What is left at the path is no database, which the next open takes
// for a new one, or the complete copy, and that alone once the call has returned.
// lost names a sync that does nothing: the "journal"'s first, that of the "file", or
// that of the directory after the "commit". fails names a step at which the call fails,
// and then there is never a copy; if that is the sync of the "directory", there is none
// once the call has returned. With an even seed the directory is synced as on APFS,
// and from seed 2 on an empty file is there already. It returns the first thing found
// wrong.
func powerLossInto(t *testing.T, opts Options, lost, fails string, seed int64) (wrong error) {
	t.Helper()
	rnd := rand.New(rand.NewSource(seed))
	db, _ := holedFile(t, opts, 160)
	tx := beginRead(t, db)
	model := filepath.Join(t.TempDir(), "out.db")
	looks := 0
	require.NoError(t, vacuumInto(tx, model, nil, func(n int) error { looks = n; return nil }))
	stateAt := func(path string) (st committedState, err error) {
		out, err := Open(path, Options{InProcess: true, Checksum: true})
		if err != nil {
			return st, err
		}
		st, err = stateOfDB(out)
		require.NoError(t, out.Close())
		return st, err
	}
	whole, err := stateAt(model)
	require.NoError(t, err)
	none, err := stateAt(filepath.Join(t.TempDir(), "new.db"))
	require.NoError(t, err)

	path := filepath.Join(t.TempDir(), "out.db")
	if seed >= 2 {
		require.NoError(t, os.WriteFile(path, nil, 0o600))
	}
	fs := newPowerLossFS(t, filepath.Dir(path))
	plain := VFS{Fdatasync: func(File) error { return nil }}
	dir := filepath.Join(t.TempDir(), "image")
	images, found, returned := 0, map[string]int{}, false
	cut := func(event string) {
		ResetVFS()
		SetVFS(plain)
		defer SetVFS(fs.vfs())
		for range 6 {
			if wrong != nil {
				return
			}
			require.NoError(t, os.RemoveAll(dir))
			require.NoError(t, os.Mkdir(dir, 0o700))
			fs.randomImage(t, dir, rnd)
			images++
			image := filepath.Join(dir, "out.db")
			free, err := wouldCreate(image)
			require.NoError(t, err)
			st, err := stateAt(image)
			switch {
			case err != nil:
				wrong = fmt.Errorf("%s: %w", event, err)
			case st == whole && !free && (fails == "" || fails == "directory" && !returned):
				found["the copy"]++
			case st == none && free && (!returned || fails != ""):
				found["none"]++
			default:
				wrong = fmt.Errorf("%s: free %v, returned %v, %+v", event, free, returned, st)
			}
		}
	}
	fs.unsynced = map[int][]lossyWrite{}
	fs.wrote = cut
	journalSyncs := 0
	fs.lie = func(name string) bool {
		if strings.HasSuffix(name, creationJournalSuffix) {
			journalSyncs++
			return lost == "journal" && journalSyncs == 1
		}
		return lost == "file"
	}
	dirsSynced := 0
	fs.lazyDirs = seed%2 == 0
	testSyncDirHook = func(d *os.File, full bool) error {
		if info, err := d.Stat(); err != nil || !os.SameFile(info, fs.dir) {
			return nil // an image's
		}
		dirsSynced++
		if dirsSynced == 2 && fails == "directory" {
			return errInjectedFault
		}
		if dirsSynced == 1 || lost != "commit" {
			return fs.dirSynced(d, full)
		}
		return nil
	}
	testOpenStageHook = func(p *pager, stage string) {
		if p.fill == nil {
			return
		}
		if stage == fails {
			panic(errInjectedFault)
		}
		if stage == "journal-deleted" {
			for range 4 { // half of the images have the copy
				cut("the commit")
			}
		}
	}
	defer func() { testOpenStageHook = nil }()
	err = func() (err error) {
		defer func() {
			if r := recover(); r != nil {
				err = r.(error)
			}
		}()
		return vacuumInto(tx, path, nil, func(n int) error {
			if fails == "the last look" && n == looks {
				return errInjectedFault
			}
			return nil
		})
	}()
	if fails != "" {
		require.ErrorIs(t, err, errInjectedFault)
	} else {
		require.NoError(t, err)
		require.Equal(t, map[bool][2]int{true: {1, 2}, false: {2, 1}}[dirSyncs], [2]int{journalSyncs, dirsSynced})
	}
	returned = true
	for range 10 {
		cut("the return")
	}
	ResetVFS()
	testSyncDirHook = nil
	t.Logf("%d images: %v", images, found)
	if wrong == nil {
		require.NotZero(t, found["none"])
		require.Equal(t, fails == "", found["the copy"] > 60)
		require.Equal(t, fails == "" || fails == "directory", found["the copy"] != 0)
	}
	return wrong
}

// A power loss leaves the whole copy or none, and the whole one once VacuumInto has
// returned, whatever Options.NoCommitSync says. Without any of its syncs it leaves
// something else. Where the platform syncs no directory, the last one is not needed.
func TestVacuumInto_PowerLoss(t *testing.T) {
	for _, opts := range []Options{{Checksum: true, CacheSize: 20}, {Checksum: true, NoCommitSync: true}, {InMemory: true, Checksum: true, CacheSize: 20}} {
		for seed := range int64(4) {
			require.NoError(t, powerLossInto(t, opts, "", "", seed))
		}
	}
	for _, lost := range []string{"journal", "file", "commit"} {
		wrong := powerLossInto(t, Options{Checksum: true, CacheSize: 20}, lost, "", 1)
		require.Error(t, wrong, lost)
		what, _, _ := strings.Cut(wrong.Error(), "\n")
		t.Logf("without the sync of the %s: %s", lost, what)
	}
	defer func(was bool) { dirSyncs = was }(dirSyncs)
	dirSyncs = false
	for seed := range int64(4) {
		require.NoError(t, powerLossInto(t, Options{Checksum: true, CacheSize: 20}, "", "", seed))
	}
}

// The call fails with most of the copy, or all of it, in the file, and the power goes
// at some point of its rollback, or later: there is no part of a copy that the next
// open takes for a database.
func TestVacuumInto_PowerLossOfAFailedCall(t *testing.T) {
	for _, fails := range []string{"the last look", "filled", "directory"} {
		for seed := range int64(4) {
			require.NoError(t, powerLossInto(t, Options{Checksum: true, CacheSize: 20}, "", fails, seed))
		}
	}
}

// A process is killed at the commit of its VacuumInto, before the sync of the
// directory. Another one finds the copy, commits a row to it, and the power goes. The
// journal must not come back, hot, and empty the file: the copy is there with the row.
func TestVacuumInto_PowerLossAfterAKilledCommit(t *testing.T) {
	db, want := holedFile(t, Options{Checksum: true, CacheSize: 20}, 160)
	path := filepath.Join(t.TempDir(), "out.db")
	fs := newPowerLossFS(t, filepath.Dir(path))
	testOpenStageHook = func(_ *pager, stage string) {
		if stage == "journal-deleted" {
			testSyncDirHook = nil // killed
		}
	}
	defer func() { testOpenStageHook = nil }()
	require.NoError(t, vacuumInto(beginRead(t, db), path, nil, nil))
	testOpenStageHook, testSyncDirHook = nil, fs.dirSynced
	left, there := fs.durableFile(path + creationJournalSuffix)
	require.True(t, there)
	require.Equal(t, creationJournalHdr(4096), left)

	opts := Options{Checksum: true, DisableAutoCheckpoint: true}
	out, err := testOpen(t, path, opts)
	require.NoError(t, err)
	defer func() { _ = out.Close() }()
	putRows(t, out, "a", lastRows(1, 100)...)
	dir := t.TempDir()
	fs.image(t, dir)
	ResetVFS()
	testSyncDirHook = nil
	after, err := testOpen(t, filepath.Join(dir, "out.db"), opts)
	require.NoError(t, err)
	defer func() { require.NoError(t, after.Close()) }()
	requireNow(t, after, want.with("a", lastRows(1, 100)...))
}
