package btree

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// sqliteJournalHdr is a rollback-journal header as SQLite writes it
// (aJournalMagic, pager.c:757), recording an original size of zero pages.
func sqliteJournalHdr() []byte {
	hdr := make([]byte, 512)
	copy(hdr, []byte{0xd9, 0xd5, 0x05, 0xf9, 0x20, 0xa1, 0x63, 0xd7})
	hdr[26] = 0x10 // page size 4096 in bytes 24..27
	return hdr
}

func createPutRow(t *testing.T, db *DB, nsName string) {
	t.Helper()
	tx, err := db.BeginWrite()
	require.NoError(t, err)
	ns, err := tx.CreateNamespace(nsName)
	require.NoError(t, err)
	require.NoError(t, tx.Put(ns, []byte("row-of-"+nsName), []byte("written-by-"+nsName)))
	tx.MarkDataChanged()
	require.NoError(t, tx.Commit())
}

func createRequireRow(t *testing.T, db *DB, nsName string) {
	t.Helper()
	rtx, err := db.BeginRead()
	require.NoError(t, err)
	defer func() { require.NoError(t, rtx.Rollback()) }()
	ns, err := rtx.GetNamespace(nsName)
	require.NoError(t, err, "namespace %q written by the other process must be there", nsName)
	val, err := rtx.Get(ns, []byte("row-of-"+nsName))
	require.NoError(t, err)
	require.Equal(t, []byte("written-by-"+nsName), val)
}

func TestCreationJournal_WhichHeaderIsHot(t *testing.T) {
	valid := creationJournalHdr(4096)
	origSizeOne := bytes.Clone(valid)
	origSizeOne[19] = 1
	for _, tc := range []struct {
		name    string
		content []byte // nil: no file
		hot     bool
	}{
		{"no journal", nil, false},
		{"empty file", []byte{}, false},
		{"a header of zeros", make([]byte, creationJournalHdrSize), false},
		{"a creation header", valid, true},
		{"a creation header with bytes after it", append(bytes.Clone(valid), 1, 2, 3), true},
		{"a header cut short", valid[:creationJournalHdrSize-1], false},
		{"SQLite's journal", sqliteJournalHdr(), false},
		{"an original size that is not zero", origSizeOne, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := &pager{path: filepath.Join(t.TempDir(), "test.db")}
			if tc.content != nil {
				require.NoError(t, os.WriteFile(p.path+creationJournalSuffix, tc.content, 0o644))
			}
			hot, err := p.hasHotCreationJournal()
			require.NoError(t, err)
			require.Equal(t, tc.hot, hot)
		})
	}
}

// A hot journal beside a file with content: the content is a dead creator's
// page 1, whatever state the crash left it in, and the open rolls it back
// and creates the database. Without the journal the same bytes are a
// database file to be judged by its header.
func TestCreationJournal_HotJournalRollsBackWhateverIsInTheFile(t *testing.T) {
	whole := referenceEmptyPage1(t, DefaultOptions())
	torn := bytes.Clone(whole)
	clear(torn[dbHeaderSize:]) // the header reached the file, the page's body did not
	for _, tc := range []struct {
		name    string
		content []byte
		bare    error // the open's error for the same file with no journal; nil: it opens
	}{
		{"whole page 1", whole, nil},
		{"page 1 of zeros", make([]byte, DefaultPageSize), ErrHeaderCorrupt},
		{"half a header", whole[:dbHeaderSize/2], ErrHeaderCorrupt},
		{"header without its page", torn[:dbHeaderSize], nil},
	} {
		for _, inProcess := range []bool{false, true} {
			name := tc.name + "/multiprocess"
			if inProcess {
				name = tc.name + "/inprocess"
			}
			t.Run(name, func(t *testing.T) {
				opts := DefaultOptions()
				opts.InProcess = inProcess

				if tc.bare != nil {
					bare := filepath.Join(t.TempDir(), "bare.db")
					require.NoError(t, os.WriteFile(bare, tc.content, 0o644))
					_, err := testOpen(t, bare, opts)
					require.ErrorIs(t, err, tc.bare, "setup: without a journal the file is refused")
				}

				path := filepath.Join(t.TempDir(), "test.db")
				require.NoError(t, os.WriteFile(path, tc.content, 0o644))
				require.NoError(t, os.WriteFile(path+creationJournalSuffix, creationJournalHdr(DefaultPageSize), 0o644))

				var seen []string
				testOpenStageHook = func(_ *pager, stage string) { seen = append(seen, stage) }
				t.Cleanup(func() { testOpenStageHook = nil })
				db, err := testOpen(t, path, opts)
				testOpenStageHook = nil
				require.NoError(t, err)
				require.Contains(t, seen, "journal-playback")
				require.Contains(t, seen, "before-page1-write")
				require.NoError(t, db.Close())
				require.NoFileExists(t, path+creationJournalSuffix)
				img, err := os.ReadFile(path)
				require.NoError(t, err)
				require.Equal(t, whole, img, "the file is a new database's page 1")
				assertValidEmptyDB(t, path, opts)
			})
		}
	}
}

// A journal that is not hot is not played back: a database with rows in it
// opens with its rows beside a header of zeros, a journal SQLite wrote, and a
// file of that name that is no journal. The file is left as it is.
func TestCreationJournal_JournalThatIsNotHotIsLeftAlone(t *testing.T) {
	for _, tc := range []struct {
		name    string
		content []byte
	}{
		{"zeros", make([]byte, creationJournalHdrSize)},
		{"sqlite", sqliteJournalHdr()},
		{"empty", []byte{}},
		{"text", []byte("not a journal")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "test.db")
			opts := DefaultOptions()
			db, err := testOpen(t, path, opts)
			require.NoError(t, err)
			tx, err := db.BeginWrite()
			require.NoError(t, err)
			ns, err := tx.CreateNamespace("ns")
			require.NoError(t, err)
			require.NoError(t, tx.Put(ns, []byte("k"), []byte("v")))
			require.NoError(t, tx.Commit())
			require.NoError(t, db.Close())

			journal := path + creationJournalSuffix
			require.NoError(t, os.WriteFile(journal, tc.content, 0o644))
			var seen []string
			testOpenStageHook = func(_ *pager, stage string) { seen = append(seen, stage) }
			t.Cleanup(func() { testOpenStageHook = nil })
			db, err = testOpen(t, path, opts)
			testOpenStageHook = nil
			require.NoError(t, err)
			defer func() { _ = db.Close() }()
			require.Equal(t, []string{"before-lock"}, seen, "the open rolled back or created")
			rtx, err := db.BeginRead()
			require.NoError(t, err)
			ns, err = rtx.GetNamespace("ns")
			require.NoError(t, err)
			val, err := rtx.Get(ns, []byte("k"))
			require.NoError(t, err)
			require.Equal(t, []byte("v"), val)
			require.NoError(t, rtx.Rollback())
			left, err := os.ReadFile(journal)
			require.NoError(t, err)
			require.Equal(t, tc.content, left)
		})
	}
}

// Whatever lies under the journal's name beside an empty or missing database
// file is deleted, and the database is created: a dead creator's journal,
// whole or in part, SQLite's journal of a database once at that path, any
// other file, one this process may not read.
func TestCreationJournal_JournalBesideEmptyFileIsDeleted(t *testing.T) {
	hdr := creationJournalHdr(DefaultPageSize)
	origSizeOne := bytes.Clone(hdr)
	origSizeOne[19] = 1
	tornMagic := make([]byte, creationJournalHdrSize)
	copy(tornMagic, hdr[:3])
	persisted := sqliteJournalHdr()
	clear(persisted[:creationJournalHdrSize]) // journal_mode=PERSIST's finalized journal
	for _, tc := range []struct {
		name       string
		content    []byte
		unreadable bool // mode 000
	}{
		{name: "empty", content: []byte{}},
		{name: "a creation header", content: hdr},
		{name: "a creation header of mode 000", content: hdr, unreadable: true},
		{name: "a creation header with bytes after it", content: append(bytes.Clone(hdr), 1, 2, 3)},
		{name: "the start of the magic", content: hdr[:3]},
		{name: "the start of the magic, then zeros", content: tornMagic},
		{name: "a header cut short", content: hdr[:creationJournalHdrSize-1]},
		{name: "a header of zeros", content: make([]byte, creationJournalHdrSize)},
		{name: "the magic with an original size of one page", content: origSizeOne},
		{name: "sqlite", content: sqliteJournalHdr()},
		{name: "sqlite, finalized by zeroing", content: persisted},
		{name: "zeros longer than a header", content: make([]byte, creationJournalHdrSize+1)},
		{name: "text", content: []byte("x")},
		{name: "text of mode 000", content: []byte("x"), unreadable: true},
	} {
		for _, emptyFile := range []bool{false, true} {
			for _, inProcess := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/emptyFile=%v/inProcess=%v", tc.name, emptyFile, inProcess), func(t *testing.T) {
					path := filepath.Join(t.TempDir(), "test.db")
					journal := path + creationJournalSuffix
					require.NoError(t, os.WriteFile(journal, tc.content, 0o644))
					if tc.unreadable {
						require.NoError(t, os.Chmod(journal, 0))
						if f, err := os.Open(journal); err == nil {
							_ = f.Close()
							t.Skip("this process reads a file of mode 000")
						}
					}
					if emptyFile {
						require.NoError(t, os.WriteFile(path, nil, 0o644))
					}
					opts := DefaultOptions()
					opts.InProcess = inProcess
					db, err := testOpen(t, path, opts)
					require.NoError(t, err)
					require.NoFileExists(t, journal)
					require.NoError(t, db.Close())
					assertValidEmptyDB(t, path, opts)
				})
			}
		}
	}
}

// filesOf returns the content of the files in a directory by name.
func filesOf(t testing.TB, dir string) map[string]string {
	t.Helper()
	files := map[string]string{}
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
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

// An open waits for the lock on a file that is removed or renamed meanwhile, and
// somebody else begins at the path. The journal and the WAL there are not of the file
// this open has: it does not create a database in it, and leaves everything as it is.
// So does the open of a VACUUM INTO that finds a database in the file.
func TestOpen_FileMovedDuringTheWait(t *testing.T) {
	if !hasMmapShm {
		t.Skip("an in-process open does not wait")
	}
	page1, journal := referenceEmptyPage1(t, DefaultOptions()), creationJournalHdr(DefaultPageSize)
	for name, tc := range map[string]struct {
		file  []byte            // what the open has the lock for
		then  map[string][]byte // what is at the path when it gets it
		fills bool
		want  error
	}{
		"empty, and nobody's now":            {nil, nil, false, ErrDatabaseMoved},
		"empty, and a creator begins":        {nil, map[string][]byte{"": nil, "-journal": journal}, false, ErrDatabaseMoved},
		"empty, and there is a database":     {nil, map[string][]byte{"": page1, "-wal": []byte("its log")}, false, ErrDatabaseMoved},
		"a database, and a creator is there": {page1, map[string][]byte{"": page1, "-journal": journal, "-wal": []byte("stale")}, false, ErrDatabaseMoved},
		"a database, and another is there ":  {page1, map[string][]byte{"": page1, "-wal": []byte("its log")}, false, ErrDatabaseMoved},
		"a database, and it is nobody's now": {page1, nil, false, ErrDatabaseMoved},
		"a database, and another is there":   {page1, map[string][]byte{"": page1, "-wal": []byte("its log")}, true, ErrDatabaseExists},
		"a database, and nobody's now":       {page1, nil, true, ErrDatabaseExists},
	} {
		for _, renamed := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/renamed=%v", name, renamed), func(t *testing.T) {
				dir := t.TempDir()
				path := filepath.Join(dir, "test.db")
				require.NoError(t, os.WriteFile(path, tc.file, 0o644))
				holder, err := os.OpenFile(path, os.O_RDWR, 0)
				require.NoError(t, err)
				require.NoError(t, acquireExclusiveDBLock(holder))
				want := map[string]string{}
				testOpenStageHook = func(_ *pager, stage string) {
					if stage != "db-lock-busy" || holder == nil {
						return
					}
					if renamed {
						require.NoError(t, os.Rename(path, path+".moved"))
						want["test.db.moved"] = string(tc.file)
					} else {
						require.NoError(t, os.Remove(path))
					}
					for suffix, content := range tc.then {
						require.NoError(t, os.WriteFile(path+suffix, content, 0o644))
						want["test.db"+suffix] = string(content)
					}
					require.NoError(t, holder.Close())
					holder = nil
				}
				t.Cleanup(func() { testOpenStageHook = nil })
				opts := DefaultOptions()
				if tc.fills {
					err = openFill(path, opts, func(*pager) error { return errFill })
				} else {
					_, err = testOpen(t, path, opts)
				}
				require.ErrorIs(t, err, tc.want)
				require.Nil(t, holder, "the open has waited")
				require.Equal(t, want, filesOf(t, dir))
			})
		}
	}
}

// The file is removed, or another one is renamed over it, at some point of the
// creation of its database. The open ends with ErrDatabaseMoved, whatever is at the
// path then keeps its rows and its journal, and no journal of the creation is left
// that would empty it.
func TestOpen_FileMovedDuringItsCreation(t *testing.T) {
	if !hasMmapShm {
		t.Skip("an open file cannot be removed on every platform")
	}
	withRow := func(t *testing.T, path string) *DB {
		db, err := testOpen(t, path, DefaultOptions())
		require.NoError(t, err)
		createPutRow(t, db, "other")
		return db
	}
	requireRow := func(t *testing.T, path string) {
		db, err := testOpen(t, path, DefaultOptions())
		require.NoError(t, err)
		createRequireRow(t, db, "other")
		require.NoError(t, db.Close())
	}
	// Each puts something at the path and returns the check of it.
	for name, replace := range map[string]func(t *testing.T, path string) func(){
		"nothing": func(t *testing.T, path string) func() {
			require.NoError(t, os.Remove(path))
			return func() { require.Empty(t, filesOf(t, filepath.Dir(path))) }
		},
		"a database in use": func(t *testing.T, path string) func() {
			require.NoError(t, os.Remove(path))
			db := withRow(t, path)
			return func() {
				createRequireRow(t, db, "other")
				require.NoError(t, db.Close())
				requireRow(t, path)
			}
		},
		"a database that was renamed": func(t *testing.T, path string) func() {
			finished := filepath.Join(t.TempDir(), "finished.db")
			require.NoError(t, withRow(t, finished).Close())
			require.NoError(t, os.Rename(finished, path))
			return func() {
				require.NoFileExists(t, path+creationJournalSuffix)
				requireRow(t, path)
			}
		},
		"another creation": func(t *testing.T, path string) func() {
			want := map[string]string{"test.db": "a part of page 1", "test.db-journal": string(creationJournalHdr(DefaultPageSize))}
			for name, content := range want {
				name = filepath.Join(filepath.Dir(path), name)
				require.NoError(t, os.WriteFile(name+".new", []byte(content), 0o644))
				require.NoError(t, os.Rename(name+".new", name))
			}
			return func() { require.Equal(t, want, filesOf(t, filepath.Dir(path))) }
		},
	} {
		for _, at := range []string{
			"journal-playback", "journal-opened", "before-journal-sync", "before-page1-write",
			"before-page1-sync", "before-journal-delete", "journal-deleted", "after-page1-sync",
		} {
			t.Run(name+"/"+at, func(t *testing.T) {
				path := filepath.Join(t.TempDir(), "test.db")
				if at == "journal-playback" {
					require.NoError(t, os.WriteFile(path, make([]byte, DefaultPageSize), 0o644))
					require.NoError(t, os.WriteFile(path+creationJournalSuffix, creationJournalHdr(DefaultPageSize), 0o644))
				}
				var check func()
				testOpenStageHook = func(_ *pager, stage string) {
					if stage == at {
						testOpenStageHook = nil
						if at == "journal-playback" { // who replaces the file removes a dead creator's journal
							require.NoError(t, os.Remove(path+creationJournalSuffix))
						}
						check = replace(t, path)
					}
				}
				t.Cleanup(func() { testOpenStageHook = nil })
				_, err := testOpen(t, path, DefaultOptions())
				require.NotNil(t, check, "the open has not come to that point")
				require.ErrorIs(t, err, ErrDatabaseMoved)
				check()
			})
		}
	}
}

var errFill = errors.New("the pages cannot be made")

// openFill is the open of a VACUUM INTO, whose pages fill writes.
func openFill(path string, opts Options, fill func(p *pager) error) error {
	p, _, err := preparePager(path, &opts)
	if err != nil {
		return err
	}
	p.fill = func() error { return fill(p) }
	return p.open()
}

// The open of a VACUUM INTO writes the database into a file that is missing, empty,
// or left by a creator that died, however much that one has written, and refuses any
// other as it is, whatever is in it. While it writes, the lock is exclusive and the
// journal hot. Then the file is closed and alone. An error or a panic empties it.
func TestCreateFilled(t *testing.T) {
	page1 := referenceEmptyPage1(t, DefaultOptions())
	want := append(bytes.Clone(page1), bytes.Repeat([]byte{1}, 3*DefaultPageSize)...)
	for _, tc := range []struct {
		name          string
		file, journal []byte // nil for none
		creates       bool
	}{
		{"missing", nil, nil, true},
		{"empty", []byte{}, nil, true},
		{"empty, and any journal", []byte{}, sqliteJournalHdr(), true},
		{"a dead creator's page 1", page1, creationJournalHdr(DefaultPageSize), true},
		{"a dead copy", bytes.Repeat([]byte{2}, 10*DefaultPageSize), creationJournalHdr(DefaultPageSize), true},
		{"a database", page1, nil, false},
		{"a finished copy, its journal not removed", want, []byte{}, false},
		{"no database", []byte("a line of text"), sqliteJournalHdr(), false},
	} {
		for _, inProcess := range []bool{false, true} {
			for _, end := range []string{"done", "error", "panic"} {
				t.Run(fmt.Sprintf("%s/inProcess=%v/%s", tc.name, inProcess, end), func(t *testing.T) {
					path := filepath.Join(t.TempDir(), "test.db")
					for name, content := range map[string][]byte{path: tc.file, path + creationJournalSuffix: tc.journal} {
						if content != nil {
							require.NoError(t, os.WriteFile(name, content, 0o644))
						}
					}
					opts := DefaultOptions()
					opts.InProcess = inProcess
					calls := 0
					fill := func(p *pager) error {
						calls++
						hot, err := p.hasHotCreationJournal()
						require.NoError(t, err)
						require.True(t, hot)
						require.Zero(t, fileSize(t, path))
						f, err := os.OpenFile(path, os.O_RDWR, 0)
						require.NoError(t, err)
						if runtime.GOOS != "windows" { // where it takes no lock
							require.ErrorIs(t, acquireSharedDBLock(f), ErrBusy)
						}
						require.ErrorIs(t, acquireExclusiveDBLock(f), ErrBusy)
						require.NoError(t, f.Close())
						_, err = Open(path, opts)
						require.ErrorIs(t, err, ErrDatabaseOpen)
						_, err = p.file.WriteAt(want, 0)
						require.NoError(t, err)
						switch end {
						case "error":
							return errFill
						case "panic":
							panic(errFill)
						}
						return nil
					}
					before := filesOf(t, filepath.Dir(path))
					var err error
					func() {
						defer func() {
							if r := recover(); r != nil {
								err = r.(error)
							}
						}()
						err = openFill(path, opts, fill)
					}()
					switch {
					case !tc.creates:
						require.Zero(t, calls)
						require.Equal(t, ErrDatabaseExists, err)
						require.Equal(t, before, filesOf(t, filepath.Dir(path)))
						return
					case end == "done":
						require.NoError(t, err)
						require.Equal(t, map[string]string{"test.db": string(want)}, filesOf(t, filepath.Dir(path)))
						require.Equal(t, ErrDatabaseExists, openFill(path, opts, fill))
					default:
						require.Equal(t, errFill, err)
						require.Equal(t, map[string]string{"test.db": ""}, filesOf(t, filepath.Dir(path)))
					}
					require.Equal(t, 1, calls)
					key, err := openRegistryKey(path)
					require.NoError(t, err)
					_, held := openDBs.Load(key)
					require.False(t, held, "the call still has the file")
					if end != "done" { // what fill wrote is no database
						assertValidEmptyDB(t, path, opts)
					}
				})
			}
		}
	}
}

// A file that cannot be opened to write is refused with that error, whatever is in it.
func TestCreateFilled_NoPermission(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.db")
	require.NoError(t, os.WriteFile(path, bytes.Repeat([]byte("a line of text\n"), 10), 0o400))
	if f, err := os.OpenFile(path, os.O_RDWR, 0); err == nil {
		require.NoError(t, f.Close())
		t.Skip("this process writes to every file")
	}
	err := openFill(path, Options{}, func(*pager) error { return errFill })
	require.ErrorIs(t, err, os.ErrPermission)
	require.NotErrorIs(t, err, ErrCorrupt)
}

// On Windows another program that has the new journal open for a moment makes its delete
// fail. The delete is tried again ten times, with longer and longer pauses, after an
// error that can go away and no other: a finished copy is not thrown away for it.
func TestCreationJournal_DeleteIsTriedAgain(t *testing.T) {
	errInUse, errOther := errors.New("in use"), errors.New("another error")
	errs, delay, remove := removeRetryErrs, removeRetryDelay, osRemove
	t.Cleanup(func() { removeRetryErrs, removeRetryDelay, osRemove = errs, delay, remove })
	removeRetryErrs, removeRetryDelay = []error{errInUse}, time.Millisecond
	create := func(path string) error {
		db, err := Open(path, DefaultOptions())
		if err != nil {
			return err
		}
		return db.Close()
	}
	page1 := referenceEmptyPage1(t, DefaultOptions())
	fill := func(path string) error {
		return openFill(path, DefaultOptions(), func(p *pager) error {
			_, err := p.file.WriteAt(page1, 0)
			return err
		})
	}
	for _, tc := range []struct {
		name    string
		err     error
		refused int // deletes
		tries   int
	}{
		{"for a moment", errInUse, 3, 4},
		{"until the last", errInUse, 10, 11},
		{"for longer", errInUse, 11, 11},
		{"another error", errOther, 1, 1},
	} {
		for name, call := range map[string]func(string) error{"creation": create, "copy": fill} {
			t.Run(name+"/"+tc.name, func(t *testing.T) {
				path := filepath.Join(t.TempDir(), "test.db")
				var tries []time.Time
				osRemove = func(name string) error {
					if name == path+creationJournalSuffix {
						if tries = append(tries, time.Now()); len(tries) <= tc.refused {
							return &os.PathError{Op: "remove", Path: name, Err: tc.err}
						}
					}
					return remove(name)
				}
				err := call(path)
				if tc.refused < tc.tries {
					require.NoError(t, err)
					require.Len(t, tries, tc.tries)
				} else {
					require.ErrorIs(t, err, tc.err)
					require.GreaterOrEqual(t, len(tries), tc.tries) // the copy's rollback deletes it too
				}
				for n := 1; n < tc.tries; n++ {
					require.GreaterOrEqual(t, tries[n].Sub(tries[n-1]), time.Duration(n)*removeRetryDelay)
				}
				if err != nil {
					require.NoError(t, call(path))
				}
				require.NoFileExists(t, path+creationJournalSuffix)
				require.NoError(t, create(path)) // which opens what is there
			})
		}
	}
}

// The other deletes of a journal are tried again too: of one that lies beside an empty
// file, of one that has been played back, and of a failed copy's own.
func TestCreationJournal_OtherDeletesAreTriedAgain(t *testing.T) {
	errInUse := errors.New("in use")
	errs, delay, remove := removeRetryErrs, removeRetryDelay, osRemove
	t.Cleanup(func() { removeRetryErrs, removeRetryDelay, osRemove = errs, delay, remove })
	removeRetryErrs, removeRetryDelay = []error{errInUse}, time.Millisecond
	create := func(path string) error {
		db, err := Open(path, DefaultOptions())
		if err != nil {
			return err
		}
		return db.Close()
	}
	failedCopy := func(path string) error {
		return openFill(path, DefaultOptions(), func(*pager) error { return errFill })
	}
	for _, tc := range []struct {
		name          string
		file, journal []byte // nil for none
		call          func(path string) error
		err           error
		deletes       int // that are not refused
	}{
		{"beside an empty file", []byte{}, sqliteJournalHdr(), create, nil, 2}, // and its own
		{"played back", referenceEmptyPage1(t, DefaultOptions()), creationJournalHdr(DefaultPageSize), create, nil, 2},
		{"of a failed copy", nil, nil, failedCopy, errFill, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "test.db")
			for name, content := range map[string][]byte{path: tc.file, path + creationJournalSuffix: tc.journal} {
				if content != nil {
					require.NoError(t, os.WriteFile(name, content, 0o644))
				}
			}
			const refused = 3
			tries := 0
			osRemove = func(name string) error {
				if name == path+creationJournalSuffix {
					if tries++; tries <= refused {
						return &os.PathError{Op: "remove", Path: name, Err: errInUse}
					}
				}
				return remove(name)
			}
			require.ErrorIs(t, tc.call(path), tc.err)
			require.Equal(t, refused+tc.deletes, tries)
			require.NoFileExists(t, path+creationJournalSuffix)
			require.NoError(t, create(path))
		})
	}
}
