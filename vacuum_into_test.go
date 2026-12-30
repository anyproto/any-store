package anystore

// VacuumInto's contract: what it refuses, what lies at its path afterwards, and
// what a failure leaves.

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-store/v2/internal/btree"
)

// atOutputStage runs f once, at a stage of the open of path (btree's
// testOpenStageHook): "before-lock" is after VacuumInto's look at the path and before
// its open of it, "journal-opened" before the first page, "filled" before the commit,
// and "journal-deleted" after it.
func atOutputStage(t testing.TB, path, stage string, f func()) {
	btree.SetTestOpenStageHook(func(p, s string) {
		if filepath.Base(p) == filepath.Base(path) && s == stage && f != nil {
			do := f
			f = nil
			do()
		}
	})
	t.Cleanup(func() { btree.SetTestOpenStageHook(nil) })
}

// dirFiles reads the files of a directory.
func dirFiles(t testing.TB, dir string) map[string]string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	files := map[string]string{}
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), "._") {
			continue // of macOS, on FAT and exFAT
		}
		b, err := os.ReadFile(filepath.Join(dir, e.Name()))
		require.NoError(t, err)
		files[e.Name()] = string(b)
	}
	return files
}

// requireCopy requires the file at path to be a sound database with the
// collections of padded.
func requireCopy(t testing.TB, path string, names ...string) {
	t.Helper()
	db, err := Open(ctx, path, nil)
	require.NoError(t, err)
	defer func() { require.NoError(t, db.Close()) }()
	require.NoError(t, db.IntegrityCheck(ctx))
	for _, name := range names {
		c, err := db.OpenCollection(ctx, name)
		require.NoError(t, err)
		requireIDs(ctx, t, c, "first")
	}
}

func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}

// When it returns nil, path is the database, nothing lies beside it, and the files
// of the source have not changed.
func TestVacuumInto_FileAlone(t *testing.T) {
	skipIfInMemory(t, "the files of the source are compared")
	fx := newFixture(t)
	padded(t, fx, "a", "b")
	require.NoError(t, fx.Flush(ctx, 0, FlushModeCheckpointTruncate))
	insertID(ctx, t, must(fx.CreateCollection(ctx, "in the log")), "x")
	source := func() map[string]string {
		files := dirFiles(t, fx.tmpDir)
		maps.DeleteFunc(files, func(name, _ string) bool { return strings.HasSuffix(name, "-shm") })
		return files
	}
	before := source()
	require.Len(t, before, 2)
	dir := t.TempDir()
	path := filepath.Join(dir, "copy.db")
	require.NoError(t, fx.VacuumInto(ctx, path))
	require.Equal(t, before, source())
	require.Len(t, dirFiles(t, dir), 1)
	moved := filepath.Join(t.TempDir(), "moved.db")
	require.NoError(t, os.Rename(path, moved))
	requireCopy(t, moved, "a", "b")
}

// What it refuses before it opens path creates nothing there.
func TestVacuumInto_Refusals(t *testing.T) {
	path := filepath.Join(t.TempDir(), "copy.db")
	fx, other := newFixture(t), newFixture(t)
	for _, db := range []DB{fx, other} {
		rtx := beginRead(t, db)
		require.ErrorIs(t, fx.VacuumInto(rtx.Context(), path), ErrTxInContext)
		require.NoError(t, rtx.Commit())
		wtx, err := db.WriteTx(ctx)
		require.NoError(t, err)
		require.ErrorIs(t, fx.VacuumInto(wtx.Context(), path), ErrTxInContext)
		require.NoError(t, wtx.Rollback())
	}
	require.ErrorContains(t, fx.VacuumInto(ctx, ""), "no path")
	ended, cancel := context.WithCancel(ctx)
	cancel()
	require.ErrorIs(t, fx.VacuumInto(ended, path), context.Canceled)
	require.ErrorIs(t, fx.VacuumInto(ctx, filepath.Join(path, "of a directory that is not there")), os.ErrNotExist)
	require.NoError(t, fx.Close())
	require.ErrorIs(t, fx.VacuumInto(ctx, path), ErrDBIsClosed)
	require.Empty(t, dirFiles(t, filepath.Dir(path)))
	require.NoFileExists(t, "-journal")
}

// A file that is not empty is refused and not touched, and so is what lies beside
// it: something else, a database. An empty one is taken. A
// log or a journal that is there without a database is not taken for the output's.
func TestVacuumInto_DestinationExists(t *testing.T) {
	fx := newFixture(t)
	padded(t, fx, "a", "b")
	dir := t.TempDir()
	path := filepath.Join(dir, "copy.db")
	refused := func(path string) {
		t.Helper()
		before := dirFiles(t, filepath.Dir(path))
		err := fx.VacuumInto(ctx, path)
		require.ErrorIs(t, err, ErrDestinationExists)
		require.ErrorContains(t, err, path)
		require.Equal(t, before, dirFiles(t, filepath.Dir(path)))
	}
	require.NoError(t, os.WriteFile(path, []byte("x"), 0o600))
	require.NoError(t, os.WriteFile(path+"-wal", []byte("its log"), 0o600))
	refused(path)
	require.ErrorIs(t, fx.VacuumInto(ctx, dir), ErrDestinationExists)
	require.NoError(t, os.WriteFile(path, nil, 0o600))
	require.NoError(t, fx.VacuumInto(ctx, path))
	requireCopy(t, path, "a", "b")
	refused(path)

	// The log of another database, whose file is gone.
	old := newFixturePath(t, t.TempDir())
	c := padded(t, old, "a", "b")
	for range 50 {
		_, err := c[0].Find(nil).Update(ctx, `{"$inc":{"n":1}}`)
		require.NoError(t, err)
	}
	log, err := os.ReadFile(filepath.Join(old.tmpDir, "any-store-test.db-wal"))
	require.NoError(t, err)
	require.NotEmpty(t, log)
	path = filepath.Join(t.TempDir(), "beside a log.db")
	require.NoError(t, os.WriteFile(path+"-wal", log, 0o600))
	require.NoError(t, os.WriteFile(path+"-journal", []byte("a journal"), 0o600))
	require.NoError(t, fx.VacuumInto(ctx, path))
	require.Len(t, dirFiles(t, filepath.Dir(path)), 1)
	requireCopy(t, path, "a", "b")
}

// openX opens a database at path and puts the document "a" into its collection "c".
func openX(t testing.TB, path string, conf *Config) (DB, Collection) {
	t.Helper()
	db, err := Open(ctx, path, conf)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	c, err := db.CreateCollection(ctx, "c")
	require.NoError(t, err)
	insertID(ctx, t, c, "a")
	return db, c
}

// folderState is the size and the time of each file of dir, and the time of dir. The
// time of a wal-index in use follows its mapping, so of one it is the size alone.
func folderState(t testing.TB, dir string) map[string]string {
	t.Helper()
	info, err := os.Stat(dir)
	require.NoError(t, err)
	state := map[string]string{".": info.ModTime().String()}
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	for _, e := range entries {
		// Of an open file the folder can have an older size and time (Windows).
		info, err := os.Lstat(filepath.Join(dir, e.Name()))
		require.NoError(t, err)
		state[e.Name()] = fmt.Sprint(info.Size())
		if !strings.HasSuffix(e.Name(), "-wal-shm") {
			state[e.Name()] += " " + info.ModTime().String()
		}
	}
	return state
}

// refusedAtOnce asks for a refusal that changes nothing in the folder of path, and
// that is not the b-tree's, which has looked at the file at path by then.
func refusedAtOnce(t testing.TB, src DB, path string) {
	t.Helper()
	full := must(btree.FullPathname(path))
	before := folderState(t, filepath.Dir(full))
	err := src.VacuumInto(ctx, path)
	require.ErrorIs(t, err, ErrDestinationExists, path)
	require.NotContains(t, err.Error(), btree.ErrDatabaseExists.Error(), path)
	require.ErrorContains(t, err, full)
	require.Equal(t, before, folderState(t, filepath.Dir(full)), path)
}

// move renames the file, or the folder, of an open database.
func move(t testing.TB, from, to string) {
	t.Helper()
	if err := os.Rename(from, to); err != nil {
		t.Skipf("an open file cannot be renamed: %v", err)
	}
}

// sourcePaths are the names of a source, and paths a database at which would share a
// file with it.
var sourcePaths = []struct{ src, path string }{
	{"x", "x"}, {"x", "x-wal"}, {"x", "x-wal-shm"}, {"x", "x.lock"}, {"x", "x-journal"},
	{"x-wal", "x"}, {"x-wal-shm", "x"}, {"x.lock", "x"}, {"x-journal", "x"},
}

// A path is refused when a database there would have a file in common with the
// source, however it is spelled and whether the source's file is there now or not.
// Nothing is made or changed, and the source goes on.
func TestVacuumInto_SourceFiles(t *testing.T) {
	filesOnJS(t)
	for _, tc := range sourcePaths {
		for _, state := range []string{"there", "renamed"} {
			t.Run(tc.src+" to "+tc.path+", "+state, func(t *testing.T) {
				dir, elsewhere := t.TempDir(), t.TempDir()
				t.Chdir(dir)
				require.NoError(t, os.Mkdir("sub", 0o755))
				srcPath := filepath.Join(dir, tc.src)
				src, _ := openX(t, srcPath, nil)
				sep := string(filepath.Separator)
				paths := []string{
					filepath.Join(dir, tc.path), tc.path, "." + sep + tc.path, "sub" + sep + ".." + sep + tc.path,
					"x" + strings.ToUpper(tc.path[1:]), // on every file system, as in CopyToLatestFormat
				}
				if link := filepath.Join(elsewhere, "link"); os.Symlink(dir, link) == nil {
					paths = append(paths, filepath.Join(link, tc.path))
				}
				if link := filepath.Join(elsewhere, "to-sub"); os.Symlink(filepath.Join(dir, "sub"), link) == nil {
					up := link + sep + ".." + sep
					if _, err := os.Stat(up + "sub"); err == nil { // the link is followed first, not on Windows
						paths = append(paths, up+tc.path)
					}
				}
				if _, err := os.Stat(strings.ToUpper(tc.src)); err == nil {
					paths = append(paths, strings.ToUpper(tc.path))
				}
				if state == "renamed" {
					move(t, tc.src, filepath.Join(elsewhere, "1"))
				}
				before := folderState(t, dir)
				for _, path := range paths {
					refusedAtOnce(t, src, path)
					require.Equal(t, before, folderState(t, dir), path)
				}
			})
		}
	}
}

// Another name of a file that the source has open is refused, as the output or as a file
// beside it. An empty log looks like a file that the copy can take.
func TestVacuumInto_LinkToSourceFile(t *testing.T) {
	filesOnJS(t)
	for _, name := range []string{"x", "x-wal", "x-wal-shm"} {
		for kind, link := range map[string]func(from, to string) error{"link": os.Link, "symbolic link": os.Symlink} {
			t.Run(kind+" to "+name, func(t *testing.T) {
				dir, elsewhere := t.TempDir(), t.TempDir()
				src, c := openX(t, filepath.Join(dir, "x"), nil)
				require.NoError(t, src.Flush(ctx, 0, FlushModeCheckpointTruncate))
				if _, err := os.Stat(filepath.Join(dir, name)); err != nil {
					t.Skip("the index of the log is in memory")
				}
				for _, other := range []string{"y", "z-wal", "w-journal"} {
					if err := link(filepath.Join(dir, name), filepath.Join(elsewhere, other)); err != nil {
						t.Skipf("no such link here: %v", err)
					}
				}
				before := folderState(t, dir)
				for _, path := range []string{"y", "z", "w"} {
					refusedAtOnce(t, src, filepath.Join(elsewhere, path))
				}
				require.Equal(t, before, folderState(t, dir))
				insertID(ctx, t, c, "b")
				require.NoError(t, src.Close())
				db, err := Open(ctx, filepath.Join(dir, "x"), nil)
				require.NoError(t, err)
				requireIDs(ctx, t, must(db.OpenCollection(ctx, "c")), "a", "b")
				require.NoError(t, db.IntegrityCheck(ctx))
				require.NoError(t, db.Close())
			})
		}
	}
}

// A link is refused as one, also where it cannot be followed: to itself, or into a
// folder that may not be looked into.
func TestVacuumInto_LinkThatLeadsNowhere(t *testing.T) {
	filesOnJS(t)
	file, _ := openX(t, filepath.Join(t.TempDir(), "x"), nil)
	memory, _ := openX(t, "", &Config{InMemory: true})
	dir := t.TempDir()
	closed := filepath.Join(dir, "closed")
	require.NoError(t, os.Mkdir(closed, 0))
	t.Cleanup(func() { require.NoError(t, os.Chmod(closed, 0o700)) })
	for name, target := range map[string]string{
		"to itself": "to itself", "to nothing": "nowhere", "to a closed folder": filepath.Join(closed, "x"),
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(dir, name)
			if err := os.Symlink(target, path); err != nil {
				t.Skipf("no such link here: %v", err)
			}
			for _, src := range []DB{file, memory} {
				refusedAtOnce(t, src, path)
			}
		})
	}
}

// A source that was renamed while it is open is the source under its new name too,
// also where that is a name beside path.
func TestVacuumInto_SourceRenamed(t *testing.T) {
	filesOnJS(t)
	type rename struct {
		from, to string
		paths    []string
	}
	renames := []rename{{"d/x", "d/y", databaseFiles("d/y")}, {"d", "e", databaseFiles("e/x")}}
	for _, suffix := range sidecarSuffixes {
		renames = append(renames, rename{"d/x", "d/y" + suffix, []string{"d/y"}})
	}
	for _, tc := range renames {
		t.Run(tc.from+" to "+tc.to, func(t *testing.T) {
			t.Chdir(t.TempDir())
			require.NoError(t, os.Mkdir("d", 0o755))
			src, _ := openX(t, must(filepath.Abs("d/x")), nil)
			move(t, tc.from, tc.to)
			for _, path := range tc.paths {
				refusedAtOnce(t, src, filepath.FromSlash(path))
			}
		})
	}
}

// A name that a database keeps beside its file is refused while there is something at
// that database's name, whatever it is: an open one that is not the source, whose log
// is empty, a copy made before, a link to nowhere. So it is for a source in memory.
func TestVacuumInto_BesideAnother(t *testing.T) {
	filesOnJS(t)
	dir := t.TempDir()
	src, _ := openX(t, filepath.Join(dir, "x"), nil)
	memory, _ := openX(t, "", &Config{InMemory: true})
	other, c := openX(t, filepath.Join(dir, "b"), &Config{Durability: DurabilityConfig{Sentinel: true}})
	require.NoError(t, other.Flush(ctx, 0, FlushModeCheckpointTruncate))
	require.NoError(t, src.VacuumInto(ctx, filepath.Join(dir, "y")))
	names := []string{"b", "y"}
	if os.Symlink("nowhere", filepath.Join(dir, "link")) == nil {
		names = append(names, "link")
	}
	for _, name := range names {
		for _, suffix := range append(sidecarSuffixes[:], "-WAL", ".Lock") {
			refusedAtOnce(t, src, filepath.Join(dir, name+suffix))
			refusedAtOnce(t, memory, filepath.Join(dir, name+suffix))
		}
	}
	insertID(ctx, t, c, "b")
	require.NoError(t, other.Close())
	for name, ids := range map[string][]string{"b": {"a", "b"}, "y": {"a"}} {
		db, err := Open(ctx, filepath.Join(dir, name), nil)
		require.NoError(t, err)
		requireIDs(ctx, t, must(db.OpenCollection(ctx, "c")), ids...)
		require.NoError(t, db.Close())
	}
}

// A path that only looks like a file of the source is free.
func TestVacuumInto_NotSourceFiles(t *testing.T) {
	filesOnJS(t)
	// The names beside other/x come before it, as they are free until then.
	for name, paths := range map[string][]string{
		"x":     {"x-wal2", "x-shm", "x.lock.lock", "xx-wal", "xx.lock", "other/x-wal", "other/x.lock", "other/x"},
		"x-wal": {"x-journal", "x-wa", "xx", "other/x-wal", "other/x"},
	} {
		for _, renamed := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, renamed: %v", name, renamed), func(t *testing.T) {
				dir := t.TempDir()
				require.NoError(t, os.Mkdir(filepath.Join(dir, "other"), 0o755))
				src, _ := openX(t, filepath.Join(dir, name), nil)
				if renamed {
					move(t, filepath.Join(dir, name), filepath.Join(t.TempDir(), "x"))
				}
				for _, path := range paths {
					require.NoError(t, src.VacuumInto(ctx, filepath.Join(dir, path)), path)
				}
			})
		}
	}
	// Where case matters, "X" is another file than "x". This file system may say
	// otherwise, so it is told, and no copy is made.
	t.Run("another case", func(t *testing.T) {
		defer func() { osStat = os.Stat }()
		for _, name := range []string{"x", "x-wal"} {
			dir := t.TempDir()
			src, _ := openX(t, filepath.Join(dir, name), nil)
			osStat = func(name string) (os.FileInfo, error) {
				if strings.HasPrefix(filepath.Base(name), "X") {
					return nil, &fs.PathError{Op: "stat", Path: name, Err: fs.ErrNotExist}
				}
				return os.Stat(name)
			}
			require.NoError(t, outsideDatabases(must(src.(*db).btreeDB.OpenFiles()), filepath.Join(dir, "X")))
			osStat = os.Stat
		}
	})
}

// A relative path is taken from the working directory of the call, not from the one
// there is when a reader slot is free.
func TestVacuumInto_WorkingDirectoryChanges(t *testing.T) {
	if !filepath.IsAbs(must(btree.FullPathname("copy.db"))) {
		t.Skip("a name is used as it is given")
	}
	first, second := t.TempDir(), t.TempDir()
	src, _ := openX(t, filepath.Join(t.TempDir(), "x"), nil)
	t.Chdir(first)
	begins := &polledCtx{Context: ctx, nth: 1, at: func() { require.NoError(t, os.Chdir(second)) }}
	require.NoError(t, src.VacuumInto(begins, "copy.db"))
	require.FileExists(t, filepath.Join(first, "copy.db"))
	require.NoFileExists(t, filepath.Join(second, "copy.db"))
}

// A refusal needs no reader slot, and no call waits for a checkpoint of this process,
// which can wait for a reader itself.
func TestVacuumInto_WaitsForNoOther(t *testing.T) {
	filesOnJS(t)
	dir := t.TempDir()
	one, _ := openX(t, filepath.Join(dir, "one"), &Config{ReadConcurrency: 1})
	src, c := openX(t, filepath.Join(dir, "x"), &Config{DisableAutoCheckpoint: true})
	soon, cancel := context.WithTimeout(ctx, 3*time.Second) // a checkpoint waits for 5
	defer cancel()
	beginRead(t, one)
	require.ErrorIs(t, one.VacuumInto(soon, filepath.Join(dir, "one.lock")), ErrDestinationExists)

	rtx := beginRead(t, src)
	insertID(ctx, t, c, "b")
	flushed := make(chan error, 1)
	go func() { flushed <- src.Flush(ctx, 0, FlushModeCheckpointTruncate) }()
	require.Eventually(t, func() bool {
		unlock, err := src.(*db).btreeDB.TestSeam().Lock("write")
		if err == nil {
			unlock()
		}
		return err != nil
	}, 2*time.Second, time.Millisecond, "the checkpoint has the write lock")
	require.ErrorIs(t, src.VacuumInto(soon, filepath.Join(dir, "x.lock")), ErrDestinationExists)
	require.NoError(t, src.VacuumInto(soon, filepath.Join(dir, "y")))
	select {
	case err := <-flushed:
		require.FailNow(t, "the checkpoint did not wait for the reader", "%v", err)
	default:
	}
	require.NoError(t, rtx.Commit())
	require.NoError(t, <-flushed)
}

// A closed source is ErrDBIsClosed whatever the path is, also one that cannot be
// resolved.
func TestVacuumInto_ClosedSource(t *testing.T) {
	filesOnJS(t)
	wd := t.TempDir()
	src, _ := openX(t, filepath.Join(t.TempDir(), "x"), nil)
	require.NoError(t, src.Close())
	t.Chdir(wd)
	_ = os.Chmod(wd, 0) // on macOS the name of the folder cannot be asked for then
	require.ErrorIs(t, src.VacuumInto(ctx, "z"), ErrDBIsClosed)
	_ = os.Remove(wd) // and on Linux then
	require.ErrorIs(t, src.VacuumInto(ctx, "z"), ErrDBIsClosed)
	require.ErrorIs(t, src.VacuumInto(ctx, ""), ErrDBIsClosed)
}

// One look that fails, whichever it is, does not let a path of the source through. One
// at the path's names or its folder fails the call. Left out is a link to the folder of
// a renamed source: if that folder cannot be looked at, it is another one by its name.
func TestVacuumInto_LookFails(t *testing.T) {
	filesOnJS(t)
	defer func() { osStat = os.Stat }()
	failed := errors.New("the look failed")
	fail := func(err error, at func(name string) bool) {
		osStat = func(name string) (os.FileInfo, error) {
			if at(name) {
				return nil, &fs.PathError{Op: "stat", Path: name, Err: err}
			}
			return os.Stat(name)
		}
	}
	sep := string(filepath.Separator)
	for _, tc := range sourcePaths {
		for _, renamed := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s to %s, renamed: %v", tc.src, tc.path, renamed), func(t *testing.T) {
				dir, elsewhere := t.TempDir(), t.TempDir()
				require.NoError(t, os.Mkdir(filepath.Join(dir, "sub"), 0o755))
				src, _ := openX(t, filepath.Join(dir, tc.src), nil)
				paths := []string{filepath.Join(dir, tc.path), dir + sep + "sub" + sep + ".." + sep + tc.path}
				if renamed {
					move(t, filepath.Join(dir, tc.src), filepath.Join(elsewhere, "x"))
				}
				for _, path := range paths {
					for _, as := range []error{failed, errors.ErrUnsupported} {
						looks := 0
						for k := 1; k <= looks+1; k++ {
							looks = 0
							fail(as, func(string) bool { looks++; return looks == k })
							require.Error(t, src.VacuumInto(ctx, path), "%s, look %d: %v", path, k, as)
						}
					}
				}
				osStat = os.Stat
			})
		}
	}
	t.Run("a free path", func(t *testing.T) {
		dir := t.TempDir()
		require.NoError(t, os.Mkdir(filepath.Join(dir, "other"), 0o755))
		src, _ := openX(t, filepath.Join(dir, "x"), nil)
		for _, tc := range []struct{ path, look string }{{"y", "y"}, {"y", "y.lock"}, {"other/x", "other" + sep + "."}} {
			fail(failed, func(name string) bool { return name == dir+sep+tc.look })
			require.ErrorIs(t, src.VacuumInto(ctx, filepath.Join(dir, tc.path)), failed, tc.look)
			require.NoFileExists(t, filepath.Join(dir, tc.path))
		}
		// A name that cannot be, whose database is looked at first.
		fail(fs.ErrNotExist, func(string) bool { return true })
		require.Error(t, outsideDatabases(must(src.(*db).btreeDB.OpenFiles()), filepath.Join(dir, "\x00-wal")))
	})
}

// Where the system knows no files, as in a browser, the names decide, in any case.
func TestVacuumInto_NamesAlone(t *testing.T) {
	filesOnJS(t)
	dir := t.TempDir()
	require.NoError(t, os.Mkdir(filepath.Join(dir, "other"), 0o755))
	src, _ := openX(t, filepath.Join(dir, "x"), nil)
	move(t, filepath.Join(dir, "x"), filepath.Join(t.TempDir(), "x"))
	// On js/wasm names are as they are given. That of a bare one's folder is empty.
	t.Chdir(dir)
	require.ErrorIs(t, outsideDatabases(btree.OpenFiles{Path: "x"}, filepath.Join(dir, "x")), ErrDestinationExists)
	require.ErrorIs(t, outsideDatabases(btree.OpenFiles{Path: filepath.Join(dir, "x")}, "x"), ErrDestinationExists)
	defer func() { osStat = os.Stat }()
	osStat = func(name string) (os.FileInfo, error) {
		return nil, &fs.PathError{Op: "stat", Path: name, Err: errors.ErrUnsupported}
	}
	sep := string(filepath.Separator)
	for _, name := range []string{"x", "X", "x-wal", "X.lock", "." + sep + "x-journal"} {
		refusedAtOnce(t, src, dir+sep+name)
	}
	for _, name := range []string{"y", "other/x.lock", "other/x"} {
		require.NoError(t, src.VacuumInto(ctx, filepath.Join(dir, name)), name)
	}
}

// A source that cannot be looked at any more is copied, to a path elsewhere.
func TestVacuumInto_SourceFolderLocked(t *testing.T) {
	filesOnJS(t)
	dir := t.TempDir()
	require.NoError(t, os.Mkdir(filepath.Join(dir, "d"), 0o755))
	src, _ := openX(t, filepath.Join(dir, "d", "x"), nil)
	require.NoError(t, os.Chmod(dir, 0))
	defer func() { require.NoError(t, os.Chmod(dir, 0o755)) }()
	if _, err := os.Stat(filepath.Join(dir, "d", "x")); err == nil {
		t.Skip("this user can search every folder")
	}
	for _, name := range []string{"y", "x", "X"} {
		require.NoError(t, src.VacuumInto(ctx, filepath.Join(t.TempDir(), name)), name)
	}
}

// A file that somebody makes at path after the look is that one's, whatever is in
// it, an empty database too: ErrDestinationExists and nothing else, which could tell
// the caller that its own database is damaged. The file is not changed, and nothing
// is made beside it.
func TestVacuumInto_TakenAfterTheLook(t *testing.T) {
	fx := newFixture(t)
	padded(t, fx, "a", "b")
	database := func(opts btree.Options) func(path string) error {
		return func(path string) error {
			db, err := btree.Open(path, opts)
			if err != nil {
				return err
			}
			return db.Close()
		}
	}
	content := func(b string) func(path string) error {
		return func(path string) error { return os.WriteFile(path, []byte(b), 0o600) }
	}
	for name, create := range map[string]func(path string) error{
		"a copy":            func(path string) error { return fx.VacuumInto(ctx, path) },
		"an empty database": database(btree.Options{Checksum: true}),
		"an encrypted one":  database(btree.Options{Key: make([]byte, btree.KeyLen)}),
		"SQLite's":          content("SQLite format 3\x00" + strings.Repeat("\x00", 4080)),
		"zeros":             content(strings.Repeat("\x00", 9000)),
		"text":              content("a line of text"),
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "copy.db")
			var before map[string]string
			atOutputStage(t, path, "before-lock", func() {
				require.NoError(t, create(path))
				before = dirFiles(t, filepath.Dir(path))
			})
			err := fx.VacuumInto(ctx, path)
			require.NotNil(t, before)
			require.ErrorIs(t, err, ErrDestinationExists)
			require.ErrorContains(t, err, path)
			for _, other := range []error{ErrCorrupt, ErrBusy, ErrIncompatibleVersion, ErrV1Database, ErrWrongKey, ErrEncryptionKeyRequired} {
				require.NotErrorIs(t, err, other)
			}
			require.Equal(t, before, dirFiles(t, filepath.Dir(path)))
		})
	}
}

// Two calls for one path in one process: the second one ends at once while the first
// writes, and finds the copy or a free path after it. An Open is no different.
func TestVacuumInto_TwoCallers(t *testing.T) {
	first, second := newFixture(t), newFixture(t)
	padded(t, first, "first")
	padded(t, second, "second")
	for _, stage := range []string{"journal-opened", "filled", "journal-deleted"} {
		for _, fails := range []bool{false, true} {
			if fails && stage == "journal-deleted" {
				continue
			}
			t.Run(stage+map[bool]string{true: ", and the first fails"}[fails], func(t *testing.T) {
				path := filepath.Join(t.TempDir(), "copy.db")
				reached := false
				ending, cancel := context.WithCancel(ctx)
				defer cancel()
				atOutputStage(t, path, stage, func() {
					reached = true
					err := second.VacuumInto(ctx, path)
					if stage == "journal-deleted" { // a complete copy
						require.ErrorIs(t, err, ErrDestinationExists)
					} else {
						require.ErrorIs(t, err, ErrDBAlreadyOpen)
					}
					_, err = Open(ctx, path, nil)
					require.ErrorIs(t, err, ErrDBAlreadyOpen)
					switch {
					case fails && stage == "journal-opened": // a panic there leaves the journal open
						cancel()
					case fails:
						panic(context.Canceled)
					}
				})
				var err error
				func() {
					defer func() {
						if r := recover(); r != nil {
							err = r.(error)
						}
					}()
					err = first.VacuumInto(ending, path)
				}()
				require.True(t, reached)
				if fails {
					require.ErrorIs(t, err, context.Canceled)
					require.NoError(t, second.VacuumInto(ctx, path))
					requireCopy(t, path, "second")
				} else {
					require.NoError(t, err)
					require.ErrorIs(t, second.VacuumInto(ctx, path), ErrDestinationExists)
					requireCopy(t, path, "first")
				}
			})
		}
	}
}

// A call that fails leaves an empty file and nothing else, and has released
// everything: the next call makes its copy there, and an Open a database.
func TestVacuumInto_FailureAndRetry(t *testing.T) {
	fx := newFixture(t)
	c := padded(t, fx, "a", "b")
	errPanic := errors.New("a panic")
	polls := &polledCtx{Context: ctx}
	require.NoError(t, fx.VacuumInto(polls, filepath.Join(t.TempDir(), "copy.db")))
	require.NotZero(t, polls.asked)
	for name, fails := range map[string]func(t *testing.T, path string) (error, error){
		"ctx in the copy": func(t *testing.T, path string) (error, error) {
			ending, cancel := context.WithCancel(ctx)
			return fx.VacuumInto(&polledCtx{Context: ending, nth: polls.asked, at: cancel}, path), context.Canceled
		},
		"panic in the copy": func(t *testing.T, path string) (error, error) {
			return fx.VacuumInto(&polledCtx{Context: ctx, nth: polls.asked, at: func() { panic(errPanic) }}, path), nil
		},
		"panic before the commit": func(t *testing.T, path string) (error, error) {
			atOutputStage(t, path, "filled", func() { panic(errPanic) })
			return fx.VacuumInto(ctx, path), nil
		},
	} {
		for _, opens := range []bool{false, true} {
			t.Run(name, func(t *testing.T) {
				path := filepath.Join(t.TempDir(), "copy.db")
				func() {
					defer func() {
						if r := recover(); r != nil {
							require.Equal(t, errPanic, r)
						}
					}()
					err, want := fails(t, path)
					require.ErrorIs(t, err, want)
				}()
				require.Equal(t, map[string]string{"copy.db": ""}, dirFiles(t, filepath.Dir(path)))
				if opens {
					db, err := Open(ctx, path, nil)
					require.NoError(t, err)
					require.Empty(t, must(db.GetCollectionNames(ctx)))
					require.NoError(t, db.Close())
					return
				}
				require.NoError(t, fx.VacuumInto(ctx, path))
				requireCopy(t, path, "a", "b")
				insertID(ctx, t, c[0], "second")
				require.NoError(t, c[0].DeleteId(ctx, "second"))
				require.NoError(t, fx.Flush(ctx, 0, FlushModeCheckpointTruncate), "a snapshot of the source is held")
			})
		}
	}
}

// Close of the database ends the call while it copies. Once all pages are written it
// waits for the rest, and the copy is complete.
func TestVacuumInto_Close(t *testing.T) {
	for _, stage := range []string{"journal-opened", "filled"} {
		t.Run(stage, func(t *testing.T) {
			fx := newFixture(t)
			padded(t, fx, "a", "b")
			path := filepath.Join(t.TempDir(), "copy.db")
			var closed chan error
			atOutputStage(t, path, stage, func() {
				closed = make(chan error, 1)
				waits := make(chan struct{})
				btree.SetTestCloseWaitingReadersHook(func() { close(waits) })
				go func() { closed <- fx.Close() }()
				select {
				case <-waits:
				case <-time.After(10 * time.Second):
					assert.Fail(t, "Close does not get to its wait")
				}
				btree.SetTestCloseWaitingReadersHook(nil)
			})
			err := fx.VacuumInto(ctx, path)
			require.NotNil(t, closed, "the call did not get to %s: %v", stage, err)
			require.NoError(t, <-closed)
			if stage == "filled" {
				require.NoError(t, err)
				requireCopy(t, path, "a", "b")
			} else {
				require.ErrorIs(t, err, ErrDBIsClosed)
				require.Equal(t, map[string]string{"copy.db": ""}, dirFiles(t, filepath.Dir(path)))
			}
		})
	}
}
