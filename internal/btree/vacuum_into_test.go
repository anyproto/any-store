//go:build !(js && wasm)

package btree

// A vacuum into another database.

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestWouldCreate(t *testing.T) {
	path := filepath.Join(t.TempDir(), "file")
	free, err := wouldCreate(path)
	require.NoError(t, err)
	require.True(t, free, "no file")
	for _, n := range []int{0, 1, 5000} {
		require.NoError(t, os.WriteFile(path, make([]byte, n), 0o600))
		free, err = wouldCreate(path)
		require.NoError(t, err)
		require.Equal(t, n == 0, free, "%d bytes", n)
	}
	for _, tt := range []struct {
		journal []byte
		size    int
		want    bool
	}{
		{creationJournalHdr(4096), 1, true},
		{creationJournalHdr(4096), 4096, true},
		{creationJournalHdr(4096), 40960, true},
		{creationJournalHdr(4096)[:27], 4096, false},
		{sqliteJournalHdr(), 4096, false},
		{nil, 4096, false},
	} {
		require.NoError(t, os.WriteFile(path, make([]byte, tt.size), 0o600))
		require.NoError(t, os.WriteFile(path+creationJournalSuffix, tt.journal, 0o600))
		free, err = wouldCreate(path)
		require.NoError(t, err)
		require.Equal(t, tt.want, free, "%d bytes, journal %x", tt.size, tt.journal)
	}
	free, err = wouldCreate(filepath.Dir(path))
	require.NoError(t, err)
	require.False(t, free, "a directory")
	for _, name := range []string{filepath.Join(path, "below a file"), path + "\x00"} {
		if _, err = os.Lstat(name); errors.Is(err, fs.ErrNotExist) {
			continue // Windows says that of a name below a file
		}
		_, err = wouldCreate(name)
		require.Error(t, err)
		require.NotErrorIs(t, err, fs.ErrNotExist)
	}
	for name, target := range map[string]string{"a": "missing", "b": path} {
		link := filepath.Join(t.TempDir(), name)
		if err := os.Symlink(target, link); err != nil {
			t.Skip("no links: ", err)
		}
		require.NoError(t, os.WriteFile(path, nil, 0o600))
		free, err = wouldCreate(link)
		require.NoError(t, err)
		require.False(t, free, "a link to %s", target)
	}
}

// vacuumInto writes a copy of tx's snapshot to path. f, if it is not nil, is
// called at every look the vacuum takes at its context while it writes the file.
func vacuumInto(tx *ReadTx, path string, rec *VacuumRecord, f func(n int) error) error {
	ctx := context.Background()
	if f != nil {
		ctx = &pollCtx{Context: ctx, n: -1, f: func(n int) error {
			if n == 0 { // nothing is there yet
				return nil
			}
			return f(n)
		}}
	}
	return tx.VacuumInto(ctx, path, rec)
}

// requireOutput requires the file at path, alone in its directory, to be a
// database with the content want, every page of it readable, and returns its
// header. db is the database it was made of.
func requireOutput(t testing.TB, db *DB, path string, want content) dbHeader {
	t.Helper()
	require.Equal(t, []string{filepath.Base(path)}, fileNames(t, filepath.Dir(path)))
	size := fileSize(t, path)
	out, err := Open(path, db.BackupDestinationOptions())
	require.NoError(t, err)
	defer func() { require.NoError(t, out.Close()) }()
	require.Equal(t, int64(out.pager.dbSize.Load())*int64(out.pager.pageSize), size)
	requireNow(t, out, want)
	report, err := out.VerifyIntegrity(context.Background())
	require.NoError(t, err)
	require.Empty(t, report.Errors)
	require.Equal(t, headerOf(t, out).SchemaCookie, out.LocalSchemaCookie())
	return headerOf(t, out)
}

// The output holds what the snapshot holds, in as many pages as a vacuum in place
// leaves, with the meta values of the snapshot and its schema cookie raised by
// one, whether its pages fit into the cache or not. The database that is copied has
// not changed.
func TestVacuumInto_Copy(t *testing.T) {
	codecs := append(slices.Clone(tempCodecs), struct {
		name string
		opts Options
	}{"passphrase", Options{Passphrase: []byte("a passphrase"), KDFIterations: 1000}})
	for _, format := range []uint32{5, 6} {
		for _, mode := range modes {
			for i, tc := range codecs {
				t.Run(fmt.Sprintf("format %d, %s, %s", format, mode.name, tc.name), func(t *testing.T) {
					opts := tc.opts
					opts.InProcess, opts.InMemory, opts.SchemaFormat = mode.opts.InProcess, mode.opts.InMemory, format
					if (int(format)+i)%2 == 0 {
						opts.CacheSize = 20
					}
					db, want := holedFile(t, opts, 300)
					tx, err := db.BeginWrite()
					require.NoError(t, err)
					defer func() { _ = tx.Rollback() }()
					pg, err := db.pager.getWritablePage(1)
					require.NoError(t, err)
					h := &db.pager.header
					h.DefaultCacheSize, h.TextEncoding, h.UserVersion, h.AppID = 1000, 1001, 1002, 1003
					db.pager.releasePage(pg)
					tx.MarkDataChanged()
					tx.MarkSchemaChanged()
					require.NoError(t, tx.Commit())
					before, state := headerOf(t, db), versionOf(t, db)

					path := filepath.Join(t.TempDir(), "out.db")
					temps := tempFilesIn(t)
					require.NoError(t, vacuumInto(beginRead(t, db), path, nil, func(int) error {
						require.Empty(t, fileNames(t, temps))
						return nil
					}))
					got, wanted := requireOutput(t, db, path, want), before
					wanted.FirstFreelistPg, wanted.TotalFreelistPgs = 0, 0
					wanted.SchemaCookie++
					wanted.FileChangeCount, wanted.VersionValidFor = 1, 1 // its own, of its one commit
					require.Equal(t, tc.opts.Key != nil || tc.opts.Passphrase != nil, got.Salt != before.Salt, "and so is its salt")
					wanted.Salt = got.Salt
					require.Equal(t, state, versionOf(t, db))
					requireNow(t, db, want)
					vacuum(t, db)
					wanted.DatabaseSize = versionOf(t, db).size
					require.Equal(t, wanted, got)

					// it is a database like any other
					out, err := testOpen(t, path, db.BackupDestinationOptions())
					require.NoError(t, err)
					defer func() { require.NoError(t, out.Close()) }()
					putRows(t, out, "a", lastRows(40, 3000)...)
					requireReopened(t, out, db.BackupDestinationOptions(), want.with("a", lastRows(40, 3000)...))
				})
			}
		}
	}
}

// The record, here the last row of its tree, is appended like every other row and
// leaves no page free, where Put would: it gives a root leaf a level that it takes
// back at once, when the cell fills the leaf to the last byte or the one before; and
// below a root it balances the last leaves. In "below a root" one ends between two
// keys that begin alike, and none would after it: all pages of the divider's chain
// would be free. Its tree is the last one, so that no other would take them.
func TestVacuumInto_FreePages(t *testing.T) {
	defer resetPageBufferPool()
	for _, tc := range tempCodecs {
		opts := tc.opts
		opts.PageSize, opts.SchemaFormat, opts.NoCommitSync = 512, 6, true
		empty, err := testOpen(t, filepath.Join(t.TempDir(), "empty.db"), opts)
		require.NoError(t, err)
		usable := empty.pager.usableSize()
		require.NoError(t, empty.Close())

		room := usable - 8 // of a leaf, for cells and their two-byte pointers
		sized := func(key string, cell int) row {
			value := make([]byte, cell)
			whole := varintSize(uint64(len(key))) + varintSize(uint64(cell)) + len(key) + cell
			return row{[]byte(key), value[whole-cell:]}
		}
		full := func(spare int) []row {
			return []row{sized("a", 100), sized("b", room-2*2-100-spare)}
		}
		alike := func(end string) row { // its cell has the least of it
			return row{[]byte("a" + strings.Repeat("x", minLocalPayload(usable)+6*overflowPageUsable(usable)-2) + end), nil}
		}
		belowRoot := []row{
			sized("a", room-80), sized("aa", 20), alike("1"), // a leaf
			alike("2"), sized("b", room/2), sized("c", 100), // the next
			sized("d", 100),
			sized("e", room-100),
		}
		before := []row{{[]byte("a"), make([]byte, 600)}} // with an overflow page
		for _, tree := range []struct {
			name string
			rows []row
		}{
			{"0 bytes left", full(0)},
			{"1 byte left", full(1)},
			{"below a root", belowRoot},
		} {
			for _, cache := range []int{10, 1000} {
				t.Run(fmt.Sprintf("%s, %s, cache %d", tc.name, tree.name, cache), func(t *testing.T) {
					resetPageBufferPool()
					opts.CacheSize = cache
					names := []string{"before", "record"}
					db := treesFile(t, opts, names, [][]row{before, tree.rows})
					path := filepath.Join(t.TempDir(), "out.db")
					last := tree.rows[len(tree.rows)-1]
					rec := &VacuumRecord{Namespace: "record", Key: last.key, Value: last.value}
					require.NoError(t, vacuumInto(beginRead(t, db), path, rec, nil))
					h := requireOutput(t, db, path, content{"record": tree.rows, "before": before})
					require.Zero(t, h.TotalFreelistPgs)
					out, err := testOpen(t, path, db.BackupDestinationOptions())
					require.NoError(t, err)
					t.Cleanup(func() { require.NoError(t, out.Close()) })
					requireInOnePiece(t, beginRead(t, out), names)
				})
			}
		}
	}
}

// Writers go on while the copy is made: they start a log over that had been
// copied in full, rewrite every row, change the meta values, grow the database and
// shrink it. The output is the snapshot of the transaction, its cookie included.
func TestVacuumInto_WritersGoOn(t *testing.T) {
	tempFilesIn(t)
	for _, mode := range modes {
		starts := []string{"log copied", "in the log", "log truncated"}
		if mode.name != "multi-process" {
			starts = starts[:1]
		}
		for _, start := range starts {
			t.Run(mode.name+", "+start, func(t *testing.T) {
				opts := mode.opts
				opts.Checksum, opts.CacheSize, opts.DisableAutoCheckpoint = true, 30, true
				db, want := holedFile(t, opts, 4500)
				switch start {
				case "log copied":
					require.NoError(t, db.Checkpoint(CheckpointPassive))
				case "log truncated":
					require.NoError(t, db.Checkpoint(CheckpointTruncate))
				}
				before := headerOf(t, db)
				tx := beginRead(t, db)
				path := filepath.Join(t.TempDir(), "out.db")
				last := want["b"][len(want["b"])-1]
				rec := &VacuumRecord{Namespace: "b", Key: last.key, Value: []byte("its new value")}
				writes := []func(){
					func() { putRows(t, db, "a", lastRows(300, 3000)...) },
					func() { // every row has another value
						wtx := beginWrite(t, db)
						for name, rows := range want {
							ns, err := wtx.GetNamespace(name)
							require.NoError(t, err)
							for _, r := range rows {
								require.NoError(t, wtx.Put(ns, r.key, []byte("another")))
							}
						}
						require.NoError(t, wtx.Commit())
					},
					func() {
						wtx := beginWrite(t, db)
						_, err := wtx.CreateNamespace("later")
						require.NoError(t, err)
						require.NoError(t, wtx.DeleteNamespace("a"))
						pg, err := db.pager.getWritablePage(1)
						require.NoError(t, err)
						db.pager.header.UserVersion = 77
						db.pager.releasePage(pg)
						wtx.MarkSchemaChanged()
						require.NoError(t, wtx.Commit())
					},
					func() { vacuum(t, db) },
					func() { require.NoError(t, db.Checkpoint(CheckpointPassive)) },
				}
				done := 0
				require.NoError(t, vacuumInto(tx, path, rec, func(int) error {
					if done < len(writes) {
						writes[done]()
						done++
					}
					return nil
				}))
				require.Equal(t, len(writes), done, "looks")
				now := headerOf(t, db)
				require.Greater(t, now.SchemaCookie, before.SchemaCookie+1)
				require.EqualValues(t, 77, now.UserVersion)

				rows := want["b"]
				copied := content{"a": want["a"], "empty": nil}.with("b", rows[:len(rows)-1]...).with("b", row{last.key, rec.Value})
				got := requireOutput(t, db, path, copied)
				require.Equal(t, before.SchemaCookie+1, got.SchemaCookie)
				require.Equal(t, before.UserVersion, got.UserVersion)
				requireContent(t, tx, want) // the transaction goes on
			})
		}
	}
}

// What VacuumInto refuses changes nothing at path.
func TestVacuumInto_Refusals(t *testing.T) {
	db, want := holedFile(t, Options{Checksum: true}, 30)
	path := filepath.Join(t.TempDir(), "out.db")
	reader := beginRead(t, db)
	into := func(tx *ReadTx) error { return vacuumInto(tx, path, nil, nil) }
	wtx := beginWrite(t, db) // it has the method of the read transaction in it
	require.Equal(t, ErrVacuumInTransaction, into(&wtx.ReadTx))
	require.NoError(t, wtx.Rollback())
	rtx := beginRead(t, db)
	require.NoError(t, rtx.Rollback())
	require.Equal(t, ErrTxClosed, into(rtx))
	require.Empty(t, fileNames(t, filepath.Dir(path)))

	other, err := testOpen(t, path, Options{})
	require.NoError(t, err)
	createNS(t, other, "t")
	putRows(t, other, "t", row{[]byte("k"), []byte("v")})
	before := filesOf(t, filepath.Dir(path))
	require.Equal(t, ErrDatabaseExists, into(reader))
	require.Equal(t, before, filesOf(t, filepath.Dir(path)))
	require.NoError(t, other.Close())
	require.Equal(t, ErrDatabaseExists, into(reader))
	require.NoError(t, os.WriteFile(path, []byte("a line of text"), 0o600))
	require.Equal(t, ErrDatabaseExists, into(reader))
	require.Equal(t, ErrDatabaseExists, vacuumInto(reader, filepath.Dir(path), nil, nil))
	require.NoError(t, os.WriteFile(path, nil, 0o600))
	require.NoError(t, into(reader))
	requireOutput(t, db, path, want)
}

// ctx ends, the database that is copied is closed, or the call panics, at any look:
// the error says which, an empty file is left, with no lock on it and no entry in the
// registry, and the next call makes its copy there.
func TestVacuumInto_StopsAnywhere(t *testing.T) {
	inUse := slabPages(t, 2000)
	opts := Options{NoCommitSync: true, Checksum: true, CacheSize: 50, UsePageSlab: true}
	file, want := chainFile(t, opts)
	const (
		cancels = iota
		panics
		exits
		closes
		ways
	)
	run := func(at, way int) (looks int) {
		db, err := testOpen(t, file, opts)
		require.NoError(t, err)
		defer func() { _ = db.Close() }()
		tx, err := db.BeginRead()
		require.NoError(t, err)
		defer func() { _ = tx.Rollback() }()
		path := filepath.Join(t.TempDir(), "out.db")
		closed := make(chan error, 1)
		what := []any{"way %d, look %d", way, at}
		look := func(n int) error {
			require.FileExists(t, path+creationJournalSuffix, what...)
			if looks = n; n != at {
				return nil
			}
			switch way {
			case cancels:
				return context.DeadlineExceeded
			case panics:
				panic(errStop)
			case exits:
				runtime.Goexit()
			case closes:
				go func() { closed <- db.Close() }()
				require.Eventually(t, db.closing.Load, 10*time.Second, 100*time.Microsecond)
			}
			return nil
		}
		type result struct {
			err error
			r   any
		}
		over := make(chan result, 1)
		go func() {
			res := result{err: errVacuumStopped}
			defer func() {
				res.r = recover()
				over <- res
			}()
			res.err = vacuumInto(tx, path, nil, look)
		}()
		res := <-over
		require.NoError(t, tx.Rollback())
		switch {
		case at == 0:
			require.NoError(t, res.err)
			requireOutput(t, db, path, want)
			return looks
		case way == cancels:
			require.Equal(t, context.DeadlineExceeded, res.err, what...)
		case way == closes:
			require.Equal(t, ErrClosed, res.err, what...)
			select {
			case err = <-closed:
				require.NoError(t, err, what...)
			case <-time.After(30 * time.Second):
				require.FailNow(t, "Close did not return", what...)
			}
			db, err = testOpen(t, file, opts)
			require.NoError(t, err)
			defer func() { require.NoError(t, db.Close()) }()
		case way == panics:
			require.Equal(t, errStop, res.r, what...)
		}
		require.Equal(t, map[string]string{"out.db": ""}, filesOf(t, filepath.Dir(path)), what...)
		again, err := db.BeginRead()
		require.NoError(t, err)
		defer func() { require.NoError(t, again.Rollback()) }()
		require.NoError(t, vacuumInto(again, path, nil, nil), what...)
		requireOutput(t, db, path, want)
		return looks
	}
	all := run(0, cancels)
	require.Greater(t, all, 3)
	for way := range ways {
		for at := 1; at <= all; at++ {
			if at == all && way == closes {
				continue // the last look has been taken
			}
			run(at, way)
		}
	}
	require.Zero(t, inUse())
}

// A call whose context has ended, or whose database is closing, does nothing.
func TestVacuumInto_StopsBeforeTheFile(t *testing.T) {
	db, _ := holedFile(t, Options{}, 30)
	tx := beginRead(t, db)
	path := filepath.Join(t.TempDir(), "out.db")
	require.NoError(t, os.WriteFile(path, nil, 0o600))
	require.NoError(t, os.WriteFile(path+"-wal", []byte("a log"), 0o600))
	want := filesOf(t, filepath.Dir(path))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.Equal(t, context.Canceled, tx.VacuumInto(ctx, path, nil))
	require.Equal(t, want, filesOf(t, filepath.Dir(path)))

	closed := make(chan error, 1)
	go func() { closed <- db.Close() }()
	require.Eventually(t, db.closing.Load, 10*time.Second, 100*time.Microsecond)
	require.Equal(t, ErrClosed, vacuumInto(tx, path, nil, nil))
	require.Equal(t, want, filesOf(t, filepath.Dir(path)))
	require.NoError(t, tx.Rollback())
	require.NoError(t, <-closed)
}

// Damage of the database that is copied is reported as such, also when the
// transaction has a sound page in its cache, and there is no copy then.
func TestVacuumInto_DamagedSource(t *testing.T) {
	db, want := holedFile(t, Options{Checksum: true}, 300)
	require.NoError(t, db.Checkpoint(CheckpointTruncate))
	ns, err := db.GetNamespace("b")
	require.NoError(t, err)
	tx := beginRead(t, db)
	requireContent(t, tx, want)
	overwrite(t, db.Path(), int64(ns.rootPage-1)*4096+2000, 0xa5)
	path := filepath.Join(t.TempDir(), "out.db")
	require.ErrorIs(t, vacuumInto(tx, path, nil, nil), ErrPageIntegrity)
	require.Equal(t, map[string]string{"out.db": ""}, filesOf(t, filepath.Dir(path)))
}

// All pages fit into the cache, and are written at the end. The call looks at its
// context there too.
func TestVacuumInto_StopsInTheLastWrites(t *testing.T) {
	db, want := holedFile(t, Options{Checksum: true}, 2500)
	path := filepath.Join(t.TempDir(), "out.db")
	before, during := 0, 0
	err := vacuumInto(beginRead(t, db), path, nil, func(int) error {
		if fi, err := os.Stat(path); err != nil || fi.Size() == 0 {
			before++
			return nil
		}
		during++
		return context.Canceled
	})
	require.ErrorIs(t, err, context.Canceled)
	require.Greater(t, before, 1)
	require.Equal(t, 1, during)
	require.Zero(t, fileSize(t, path))
	require.NoError(t, vacuumInto(beginRead(t, db), path, nil, nil))
	requireOutput(t, db, path, want)
}

// The path has a part of a copy, of a process that was killed. A call has asked
// whether it is the file at path, and empties it, when it is renamed and another call
// begins at path. The journal there is that one's, and stays: if its process is killed
// too, what it has written is not taken for a database.
func TestVacuumInto_DeadCopyMovedMeanwhile(t *testing.T) {
	needsOpenFileRemoved(t)
	db, want := holedFile(t, Options{InMemory: true, CacheSize: 20}, 300)
	dir := t.TempDir()
	path := filepath.Join(dir, "out.db")
	require.NoError(t, os.WriteFile(path, make([]byte, 40960), 0o600))
	require.NoError(t, os.WriteFile(path+creationJournalSuffix, creationJournalHdr(4096), 0o600))
	filled, goOn, second := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	tx := beginRead(t, db)
	testOpenStageHook = func(_ *pager, stage string) {
		switch stage {
		case "journal-playback":
			require.NoError(t, os.Rename(path, path+".old"))
			go func() { second <- vacuumInto(tx, path, nil, nil) }()
			<-filled
		case "filled":
			close(filled)
			<-goOn
		}
	}
	defer func() { testOpenStageHook = nil }()
	require.ErrorIs(t, vacuumInto(beginRead(t, db), path, nil, nil), ErrDatabaseMoved)
	require.NotZero(t, fileSize(t, path))
	free, err := wouldCreate(path)
	require.NoError(t, err)
	require.True(t, free)
	close(goOn)
	require.NoError(t, <-second)
	require.NoError(t, os.Remove(path+".old"))
	requireOutput(t, db, path, want)
}

// An Open creates its database in a file that is removed before the creation commits,
// and a VacuumInto writes at the path by then. The Open leaves the journal of that one.
func TestVacuumInto_BesideTheCreationOfARemovedFile(t *testing.T) {
	needsOpenFileRemoved(t)
	want := content{"a": lastRows(40, 1000), "b": {{[]byte("long"), make([]byte, 1_200_000)}}} // two looks
	opts := Options{Checksum: true, CacheSize: 20, NoCommitSync: true}
	db := treesFile(t, opts, []string{"a", "b"}, [][]row{want["a"], want["b"]})
	path := filepath.Join(t.TempDir(), "out.db")
	half, goOn, done := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	testOpenStageHook = func(p *pager, stage string) {
		if p.fill != nil || stage != "before-journal-delete" {
			return
		}
		require.NoError(t, os.Remove(path))
		tx := beginRead(t, db)
		go func() {
			n := 0
			done <- vacuumInto(tx, path, nil, func(int) error {
				if n++; n == 2 {
					close(half)
					<-goOn
				}
				return nil
			})
		}()
		<-half
	}
	defer func() { testOpenStageHook = nil }()
	_, err := testOpen(t, path, Options{})
	require.ErrorIs(t, err, ErrDatabaseMoved)
	require.FileExists(t, path+creationJournalSuffix)
	close(goOn)
	require.NoError(t, <-done)
	out, err := testOpen(t, path, opts)
	require.NoError(t, err)
	defer func() { require.NoError(t, out.Close()) }()
	requireNow(t, out, want)
}

// failedFullSync is a testSyncDirHook: the sync of the directory after a commit fails.
func failedFullSync(_ *os.File, full bool) error {
	if full {
		return syscall.EIO
	}
	return nil
}

// The volume does not tell an empty file from another. The sync of the directory fails
// when another creation has begun at the path. Its journal stays.
func TestVacuumInto_LeavesTheNextJournal(t *testing.T) {
	if !dirSyncs {
		t.Skip("no directory is synced here")
	}
	db, _ := holedFile(t, Options{InMemory: true}, 10)
	path, moved := filepath.Join(t.TempDir(), "out.db"), filepath.Join(t.TempDir(), "moved.db")
	defer func(was func(fileHandle) bool) { emptyFileInodeUnstable = was }(emptyFileInodeUnstable)
	emptyFileInodeUnstable = func(fileHandle) bool { return true }
	testOpenStageHook = func(_ *pager, stage string) {
		if stage == "journal-deleted" {
			require.NoError(t, os.Rename(path, moved))
			require.NoError(t, os.WriteFile(path, nil, 0o600))
			require.NoError(t, os.WriteFile(path+creationJournalSuffix, creationJournalHdr(4096), 0o600))
		}
	}
	testSyncDirHook = failedFullSync
	defer func() { testOpenStageHook, testSyncDirHook = nil, nil }()
	require.ErrorIs(t, vacuumInto(beginRead(t, db), path, nil, nil), syscall.EIO)
	require.Zero(t, fileSize(t, moved))
	require.Equal(t, map[string]string{"out.db": "", "out.db-journal": string(creationJournalHdr(4096))}, filesOf(t, filepath.Dir(path)))
}

// The file of the output is removed or renamed while the call writes it, and
// another call, or an Open, begins at path. The error of the first says that its
// file has no such name any more, and what is there now is as the others made it,
// their journal too.
func TestVacuumInto_FileMovedMeanwhile(t *testing.T) {
	needsOpenFileRemoved(t)
	want := content{"a": lastRows(40, 1000), "b": {{[]byte("long"), make([]byte, 1_200_000)}}} // two looks
	opts := Options{Checksum: true, CacheSize: 20, NoCommitSync: true}
	db := treesFile(t, opts, []string{"a", "b"}, [][]row{want["a"], want["b"]})
	for _, stage := range []string{"copying", "filled", "journal-deleted"} {
		for _, renamed := range []bool{false, true} {
			for _, then := range []string{"nothing", "a creation", "a copy"} {
				for _, fails := range []bool{false, true} {
					t.Run(fmt.Sprintf("%s, renamed %v, then %s, fails %v", stage, renamed, then, fails), func(t *testing.T) {
						dir := t.TempDir()
						path, moved := filepath.Join(dir, "out.db"), filepath.Join(t.TempDir(), "moved.db")
						ctx, cancel := context.WithCancel(context.Background())
						defer cancel()
						var there map[string]string
						move := func() {
							testOpenStageHook = nil
							if renamed {
								require.NoError(t, os.Rename(path, moved))
							} else {
								require.NoError(t, os.Remove(path))
							}
							switch then {
							case "a creation": // at its page 1, or killed there
								require.NoError(t, os.WriteFile(path, []byte("a part of page 1"), 0o600))
								require.NoError(t, os.WriteFile(path+creationJournalSuffix+".new", creationJournalHdr(4096), 0o600))
								require.NoError(t, os.Rename(path+creationJournalSuffix+".new", path+creationJournalSuffix))
							case "a copy":
								require.NoError(t, vacuumInto(beginRead(t, db), path, nil, nil))
							}
							there = filesOf(t, dir)
							if fails {
								testSyncDirHook = failedFullSync
							}
							if fails || stage == "journal-deleted" { // too late for ctx
								cancel()
							}
						}
						n := 0
						poll := &pollCtx{Context: ctx, f: func(int) error {
							if n++; n == 3 && stage == "copying" {
								move()
							}
							return ctx.Err()
						}}
						testOpenStageHook = func(p *pager, s string) {
							if s == stage {
								move()
							}
						}
						defer func() { testOpenStageHook, testSyncDirHook = nil, nil }()
						err := beginRead(t, db).VacuumInto(poll, path, nil)
						testSyncDirHook = nil
						require.NotNil(t, there)
						committed := stage == "journal-deleted" && !(fails && dirSyncs)
						if committed {
							require.NoError(t, err) // it was at path
						} else if stage == "journal-deleted" {
							require.ErrorIs(t, err, syscall.EIO)
						} else if fails && stage == "copying" {
							require.ErrorIs(t, err, context.Canceled)
						} else {
							require.ErrorIs(t, err, ErrDatabaseMoved)
						}
						if then == "nothing" {
							// the journal of the call is left, and is not hot
							for name, b := range filesOf(t, dir) {
								require.Equal(t, "out.db"+creationJournalSuffix, name)
								require.Empty(t, b)
							}
						} else {
							require.Equal(t, there, filesOf(t, dir))
						}
						if renamed && committed {
							requireOutput(t, db, moved, want) // it was committed
						} else if renamed {
							require.Zero(t, fileSize(t, moved))
						}
						require.NoError(t, vacuumInto(beginRead(t, db), filepath.Join(dir, "another.db"), nil, nil))
						if then == "a copy" {
							out, err := Open(path, db.BackupDestinationOptions())
							require.NoError(t, err)
							requireNow(t, out, want)
							require.NoError(t, out.Close())
						}
					})
				}
			}
		}
	}
}
