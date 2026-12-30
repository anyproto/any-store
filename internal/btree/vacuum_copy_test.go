//go:build !(js && wasm)

package btree

// A vacuum in place: what the database is after it, after one that fails, and to
// the transactions beside it.

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc64"
	"maps"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// content is what a database holds: its namespaces and their rows.
type content map[string][]row

// with returns the content with more rows of a namespace.
func (c content) with(name string, rows ...row) content {
	c = maps.Clone(c)
	c[name] = append(slices.Clip(c[name]), rows...)
	slices.SortFunc(c[name], func(a, b row) int { return bytes.Compare(a.key, b.key) })
	return c
}

// requireContent requires the snapshot of tx to hold want and nothing else, and
// to be sound; a write transaction cannot check that.
func requireContent(t testing.TB, tx *ReadTx, want content) {
	t.Helper()
	if !tx.writable {
		require.NoError(t, tx.IntegrityCheck())
	}
	trees, err := sourceTrees(tx, noPoll)
	require.NoError(t, err)
	require.Len(t, trees, len(want))
	for name, rows := range want {
		requireRows(t, tx, name, rows)
	}
}

// requireNow requires db to hold want, seen by a reader and by a writer.
func requireNow(t testing.TB, db *DB, want content) {
	t.Helper()
	// Each transaction ends once, also after a failure. The callers close
	// databases by defer, which would wait for one that is left; and a second
	// Rollback ends the transaction that got the object from the pool since.
	func() {
		rtx, err := db.BeginRead()
		require.NoError(t, err)
		defer func() { require.NoError(t, rtx.Rollback()) }()
		requireContent(t, rtx, want)
	}()
	wtx, err := db.BeginWrite()
	require.NoError(t, err)
	defer func() { require.NoError(t, wtx.Rollback()) }()
	requireContent(t, &wtx.ReadTx, want)
}

// requireReopened requires a copy of db's files, as a killed process leaves
// them, to hold want. A database in memory has none.
func requireReopened(t testing.TB, db *DB, opts Options, want content) {
	t.Helper()
	if opts.InMemory {
		return
	}
	again, end := reopened(t, db, opts)
	defer end()
	requireNow(t, again, want)
}

// reopened opens a copy of db's files. end closes it and removes them.
func reopened(t testing.TB, db *DB, opts Options) (again *DB, end func()) {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "copy.db")
	for _, suffix := range []string{"", "-wal"} {
		b, err := os.ReadFile(db.Path() + suffix)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(path+suffix, b, 0o644))
	}
	again, err := Open(path, opts)
	require.NoError(t, err)
	return again, func() {
		require.NoError(t, again.Close())
		require.NoError(t, os.RemoveAll(dir))
	}
}

// version tells a database before a vacuum from the one after it, which has the
// same rows.
type version struct{ cookie, size uint32 }

func versionOf(t testing.TB, db *DB) version {
	t.Helper()
	tx, err := db.BeginRead()
	require.NoError(t, err)
	defer func() { require.NoError(t, tx.Rollback()) }()
	size, err := tx.DatabaseSize()
	require.NoError(t, err)
	return version{tx.SnapshotSchemaCookie(), size}
}

// committedState is a committed state of a database: its rows and, as a vacuum
// changes none of them, its cookie and its size.
type committedState struct {
	version
	rows uint64
}

// stateOf reads the state of a snapshot, or what a write transaction is about to
// commit.
func stateOf(tx *ReadTx) (st committedState, err error) {
	st.cookie = tx.SnapshotSchemaCookie()
	if tx.writable {
		st.cookie = tx.pager.header.SchemaCookie
	} else if err = tx.IntegrityCheck(); err != nil {
		return st, err
	}
	if st.size, err = tx.DatabaseSize(); err != nil {
		return st, err
	}
	trees, err := sourceTrees(tx, noPoll)
	if err != nil {
		return st, err
	}
	slices.SortFunc(trees, func(a, b sourceTree) int { return strings.Compare(a.name, b.name) })
	table := crc64.MakeTable(crc64.ECMA)
	add := func(b []byte) {
		st.rows = crc64.Update(st.rows, table, fmt.Append(nil, len(b), " "))
		st.rows = crc64.Update(st.rows, table, b)
	}
	for _, tree := range trees {
		add([]byte(tree.name))
		err = eachRow(tx, tree.root, noPoll, func(cur *Cursor) error {
			key, err := cur.Key()
			if err != nil {
				return err
			}
			add(key)
			value, err := cur.Value()
			add(value)
			return err
		})
		if err != nil {
			return st, err
		}
	}
	return st, nil
}

func stateOfDB(db *DB) (st committedState, err error) {
	tx, err := db.BeginRead()
	if err != nil {
		return st, err
	}
	defer func() { _ = tx.Rollback() }()
	return stateOf(tx)
}

// holedFile makes a database whose vacuum has much to do: of n rows in each of
// two trees two in three are deleted, and a third tree is dropped. The last keys of
// the first tree begin alike for more than a cell holds, so that a divider between
// two takes a read of their overflow chains. With the default page size these have 12
// pages each, more than a cache of 10.
func holedFile(t testing.TB, opts Options, n int) (*DB, content) {
	t.Helper()
	rnd := rand.New(rand.NewSource(1))
	usable := 4000
	if opts.PageSize != 0 {
		usable = int(opts.PageSize) - 100
	}
	trees := [][]row{
		rowsOf(rnd, shapeNamed(t, "small keys and values"), usable, n),
		rowsOf(rnd, shapeNamed(t, "values to a page"), usable, n),
		rowsOf(rnd, shapeNamed(t, "values to a page"), usable, n),
		nil,
	}
	start := append([]byte("\xff\xff\xff"), make([]byte, 12*usable)...) // less than lastRows
	for i := max(0, n-6); i < n; i++ {
		trees[0][i].key = slices.Concat(start, trees[0][i].key)
	}
	names := []string{"a", "b", "dropped", "empty"}
	opts.NoCommitSync = true
	db := treesFile(t, opts, names, trees)
	want := content{"empty": nil}
	tx, err := db.BeginWrite()
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	for i, name := range names[:2] {
		ns, err := tx.GetNamespace(name)
		require.NoError(t, err)
		for j, r := range trees[i] {
			if j%3 == 0 {
				want[name] = append(want[name], r)
			} else {
				require.NoError(t, tx.Delete(ns, r.key))
			}
		}
	}
	require.NoError(t, tx.DeleteNamespace("dropped"))
	require.NoError(t, tx.Commit())
	return db, want
}

// The tree of the names is one like any other after a vacuum, also with long names,
// whose dividers are cut in the copy: every name is found and no part of one, and
// trees can be created, dropped and renamed. A backup and the next vacuum take it as
// it is.
func TestVacuum_LongNames(t *testing.T) {
	defer resetPageBufferPool()
	tempFilesIn(t)
	for _, tc := range []struct {
		opts           Options
		trees, longest int
	}{
		{Options{PageSize: 512, SchemaFormat: 5}, 300, 255},
		{Options{PageSize: 512, SchemaFormat: 6, Checksum: true}, 300, 1500},
		{Options{PageSize: 4096, SchemaFormat: 6, Checksum: true}, 500, 255},
		{Options{PageSize: 4096, SchemaFormat: 5}, 200, 1500},
		{Options{PageSize: 4096, SchemaFormat: 6, Key: make([]byte, KeyLen)}, 200, 1500},
	} {
		t.Run(fmt.Sprintf("%d-byte pages, format %d, %d names to %d bytes", tc.opts.PageSize, tc.opts.SchemaFormat, tc.trees, tc.longest), func(t *testing.T) {
			resetPageBufferPool()
			db, names := namedTrees(t, tc.opts, tc.trees, tc.longest)
			want := content{}
			start := beginRead(t, db)
			for _, name := range names {
				want[name] = scanned(t, start, name)
			}
			require.NoError(t, start.Rollback())
			rnd := rand.New(rand.NewSource(1))
			for range 3 {
				vacuum(t, db)
				requireNow(t, db, want)
				requireReopened(t, db, tc.opts, want)

				tx := beginRead(t, db)
				cut := 0
				for _, d := range dividersOf(t, treeOf(tx, &Namespace{rootPage: 1})) {
					require.Empty(t, d.wrong(db.pager.usableSize()))
					if !bytes.Equal(d.divider, append(slices.Clone(d.left), 0)) {
						cut++
					}
					if !bytes.Equal(d.divider, d.right) {
						_, err := tx.GetNamespace(string(d.divider))
						require.ErrorIs(t, err, ErrNamespaceNotFound)
					}
				}
				require.Equal(t, tc.longest > maxLocalPayload(db.pager.usableSize()), cut != 0, "%d dividers are cut", cut)
				require.NoError(t, tx.Rollback())

				wtx := beginWrite(t, db)
				for _, old := range slices.Sorted(maps.Keys(want)) {
					name := string(randomBytes(rnd, 5+rnd.Intn(tc.longest-4)))
					switch rnd.Intn(8) {
					case 0:
						_, err := wtx.CreateNamespace(old)
						require.ErrorIs(t, err, ErrNamespaceExists)
						_, err = wtx.CreateNamespace(name)
						require.NoError(t, err)
						want[name] = nil
					case 1:
						require.NoError(t, wtx.DeleteNamespace(old))
						delete(want, old)
						require.ErrorIs(t, wtx.DeleteNamespace(old), ErrNamespaceNotFound)
					case 2:
						require.NoError(t, wtx.RenameNamespace(old, name))
						want[name] = want[old]
						delete(want, old)
					}
				}
				wtx.MarkSchemaChanged()
				require.NoError(t, wtx.Commit())
				requireNow(t, db, want)
				requireReopened(t, db, tc.opts, want)
				list, err := db.ListNamespaces()
				require.NoError(t, err)
				require.Equal(t, slices.Sorted(maps.Keys(want)), list)

				vacuum(t, db)
				out, err := testOpen(t, filepath.Join(t.TempDir(), "backup.db"), db.BackupDestinationOptions())
				require.NoError(t, err)
				b, err := out.BackupInit(db)
				require.NoError(t, err)
				require.ErrorIs(t, b.Step(context.Background(), -1), ErrBackupDone)
				require.NoError(t, b.Finish())
				requireNow(t, out, want)
				require.NoError(t, out.Close())
			}
		})
	}
}

// vacuum runs a vacuum in a transaction of its own.
func vacuum(t testing.TB, db *DB) {
	t.Helper()
	tx, err := db.BeginWrite()
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	require.NoError(t, tx.Vacuum(context.Background(), nil))
	requireCacheUnpinned(t, db.pager.writerCache, "a vacuum")
	require.NoError(t, tx.Commit())
}

// putRows adds rows to a namespace in a transaction of its own.
func putRows(t testing.TB, db *DB, name string, rows ...row) {
	t.Helper()
	tx, err := db.BeginWrite()
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	ns, err := tx.GetNamespace(name)
	require.NoError(t, err)
	for _, r := range rows {
		require.NoError(t, tx.Put(ns, r.key, r.value))
	}
	require.NoError(t, tx.Commit())
}

// lastRows returns n rows whose keys follow every other in these tests.
func lastRows(n, size int) []row {
	rows := make([]row, n)
	for i := range rows {
		rows[i] = row{fmt.Appendf([]byte("\xff\xff\xff\xff"), "%030d", i), make([]byte, size)}
		copy(rows[i].value, rows[i].key)
	}
	return rows
}

// modes are the ways a database shares itself. Readers that a test keeps open in
// one of them are in this process.
var modes = []struct {
	name string
	opts Options
}{
	{"multi-process", Options{}},
	{"in-process", Options{InProcess: true}},
	{"in memory", Options{InMemory: true}},
}

// The database holds what it held, in as many pages as its image has and none of
// them free, with every codec, in a file and in memory. The file gets that size at
// the next checkpoint. A second vacuum changes nothing.
func TestVacuum_Compacts(t *testing.T) {
	for _, tc := range tempCodecs {
		for _, mode := range modes {
			t.Run(tc.name+", "+mode.name, func(t *testing.T) {
				dir := tempFilesIn(t)
				opts := tc.opts
				opts.InProcess, opts.InMemory, opts.CacheSize = mode.opts.InProcess, mode.opts.InMemory, 50
				db, want := holedFile(t, opts, 600)
				before := db.DatabaseSize()
				rec := &VacuumRecord{Namespace: "b", Key: want["b"][7].key, Value: []byte("the new value")}
				want["b"] = slices.Clone(want["b"])
				want["b"][7].value = rec.Value

				tx := beginWrite(t, db)
				m, err := buildOf(t, &tx.ReadTx, rec, noTempPoll)
				require.NoError(t, err)
				size := m.size()
				require.Less(t, 2*size, before)
				temps := fileNames(t, dir) // of buildOf, where an open file keeps its name
				require.NoError(t, tx.Vacuum(context.Background(), rec))
				require.Equal(t, temps, fileNames(t, dir))
				require.Equal(t, size, db.pager.dbSize.Load())
				requireContent(t, &tx.ReadTx, want)
				require.NoError(t, tx.Commit())
				requireNow(t, db, want)
				requireReopened(t, db, opts, want)
				for range 2 {
					require.Zero(t, db.pager.header.TotalFreelistPgs)
					require.NoError(t, db.Checkpoint(CheckpointTruncate))
					requireNow(t, db, want)
					requireReopened(t, db, opts, want)
					if !opts.InMemory {
						require.Equal(t, int64(size)*4096, fileSize(t, db.Path()))
					}
					vacuum(t, db)
					require.Equal(t, size, db.pager.dbSize.Load())
				}
			})
		}
	}
}

// A database without namespaces, with empty ones and with one row, twice.
func TestVacuum_SmallDatabases(t *testing.T) {
	defer resetPageBufferPool()
	tempFilesIn(t)
	for _, pageSize := range []uint32{512, 4096, 65536} {
		for _, mode := range modes {
			opts := mode.opts
			opts.PageSize, opts.NoCommitSync = pageSize, true
			for _, want := range []content{
				{},
				{"a": nil},
				{"a": nil, "b": nil, "c": nil},
				{"a": {{[]byte("k"), []byte("v")}}},
			} {
				names := slices.Sorted(maps.Keys(want))
				trees := make([][]row, len(names))
				for i, name := range names {
					trees[i] = want[name]
				}
				db := treesFile(t, opts, names, trees)
				for range 2 {
					vacuum(t, db)
					requireNow(t, db, want)
					requireReopened(t, db, opts, want)
					require.EqualValues(t, 1+len(want), db.pager.dbSize.Load())
				}
				require.NoError(t, db.Checkpoint(CheckpointTruncate))
				requireNow(t, db, want)
				require.NoError(t, db.Close())
			}
		}
	}
}

// headerOf reads the header of the last commit, as another process does.
func headerOf(t testing.TB, db *DB) (h dbHeader) {
	t.Helper()
	tx, err := db.BeginRead()
	require.NoError(t, err)
	defer func() { require.NoError(t, tx.Rollback()) }()
	pg, err := tx.txGetPage(1)
	require.NoError(t, err)
	defer db.pager.releasePage(pg)
	require.NoError(t, h.deserialize(pg.data[:dbHeaderSize]))
	return h
}

// Of the header a vacuum changes the counts of pages, the schema cookie by one
// and the change counter as a commit that marks its data changed. The other
// handles learn of it by these: the cookie each transaction gives out has moved.
func TestVacuum_Header(t *testing.T) {
	tempFilesIn(t)
	for _, format := range []uint32{5, 6} {
		for _, inProcess := range []bool{false, true} {
			for _, tc := range tempCodecs {
				t.Run(fmt.Sprintf("format %d, in process %v, %s", format, inProcess, tc.name), func(t *testing.T) {
					opts := tc.opts
					opts.SchemaFormat, opts.InProcess = format, inProcess
					db, want := holedFile(t, opts, 200)
					fields := func(h *dbHeader) *[4]*uint32 {
						return &[4]*uint32{&h.DefaultCacheSize, &h.TextEncoding, &h.UserVersion, &h.AppID}
					}
					tx := beginWrite(t, db)
					pg, err := db.pager.getWritablePage(1)
					require.NoError(t, err)
					for i, field := range fields(&db.pager.header) {
						*field = uint32(1000 + i)
					}
					db.pager.releasePage(pg)
					tx.MarkDataChanged()
					tx.MarkSchemaChanged()
					require.NoError(t, tx.Commit())
					old, before := beginRead(t, db), headerOf(t, db)
					for i, field := range fields(&before) {
						require.EqualValues(t, 1000+i, *field)
					}
					vacuum(t, db)

					after, wanted := headerOf(t, db), before
					wanted.DatabaseSize = db.pager.dbSize.Load()
					wanted.FirstFreelistPg, wanted.TotalFreelistPgs = 0, 0
					wanted.SchemaCookie++
					wanted.FileChangeCount++
					wanted.VersionValidFor = wanted.FileChangeCount
					if format == 6 {
						// a commit without page 1 has not moved the counter
						// there, so this one may write the number the file has
						require.LessOrEqual(t, after.FileChangeCount-before.FileChangeCount, uint32(1))
						wanted.FileChangeCount, wanted.VersionValidFor = after.FileChangeCount, after.FileChangeCount
					}
					require.Equal(t, wanted, after)
					require.Equal(t, before.SchemaCookie, old.SnapshotSchemaCookie())
					require.Equal(t, after.SchemaCookie, beginRead(t, db).SnapshotSchemaCookie())
					require.Equal(t, after.SchemaCookie, db.LocalSchemaCookie())
					requireNow(t, db, want)
					requireReopened(t, db, opts, want)
				})
			}
		}
	}
}

var errStop = errors.New("stop")

// stopAt returns a poll that lets n pages through and then ends the copy, with
// errStop or with a panic of it.
func stopAt(n int, panics bool) func() error {
	return func() error {
		if n--; n >= 0 {
			return nil
		}
		if panics {
			panic(errStop)
		}
		return errStop
	}
}

// copyBack replaces tx's database with an image of src, as Vacuum does with one
// of tx's own, with a poll for the copy back alone. A panic of errStop ends here.
func copyBack(t testing.TB, tx *WriteTx, src *ReadTx, poll func() error) (err error) {
	t.Helper()
	m, err := buildOf(t, src, nil, noTempPoll)
	require.NoError(t, err)
	defer func() {
		require.NoError(t, m.tx.Rollback())
		require.NoError(t, m.tx.db.Close())
	}()
	require.NoError(t, m.setMeta(&tx.pager.header, tx.snapSchemaCookie+1, true))
	defer func() {
		if r := recover(); r != nil {
			require.Equal(t, errStop, r)
			err = errStop
		}
		requireCacheUnpinned(t, tx.pager.writerCache, "after the copy back")
	}()
	return tx.copyFrom(m, poll)
}

// Once a page is replaced, nothing a caller does with the transaction commits
// what has been copied until the error or the panic: every call returns the error,
// Commit too, and the database is what it was. The frames the copy has spilled are
// not part of it, and the next vacuum works.
func TestVacuum_FailedCopyBack(t *testing.T) {
	const cache = 20
	next := []struct {
		name string
		do   func(t *testing.T, db *DB, tx *WriteTx, want error)
	}{
		{"commit", func(t *testing.T, _ *DB, tx *WriteTx, want error) {
			require.ErrorIs(t, tx.Commit(), want)
		}},
		{"rollback", func(t *testing.T, _ *DB, tx *WriteTx, _ error) {
			require.NoError(t, tx.Rollback())
		}},
		{"savepoint", func(t *testing.T, _ *DB, tx *WriteTx, want error) {
			_, err := tx.Savepoint()
			require.ErrorIs(t, err, want)
			require.ErrorIs(t, tx.RollbackToSavepoint(0), want)
			require.ErrorIs(t, tx.ReleaseSavepoint(0), want)
			tx.MarkDataChanged()
			require.ErrorIs(t, tx.Commit(), want)
		}},
		{"write on", func(t *testing.T, _ *DB, tx *WriteTx, want error) {
			ns := &Namespace{name: "a", rootPage: 2}
			_, err := tx.Get(ns, []byte("k"))
			require.ErrorIs(t, err, want)
			_, err = tx.GetNamespace("a")
			require.ErrorIs(t, err, want)
			require.ErrorIs(t, tx.Put(ns, []byte("k"), nil), want)
			require.ErrorIs(t, tx.Delete(ns, []byte("k")), want)
			_, err = tx.CreateNamespace("new")
			require.ErrorIs(t, err, want)
			require.ErrorIs(t, tx.DeleteNamespace("a"), want)
			cur := tx.NewCursor(ns)
			require.ErrorIs(t, cur.First(), want)
			cur.Close()
			since := tx.NewCursor(ns)
			defer since.Close()
			require.ErrorIs(t, tx.Vacuum(context.Background(), nil), want)
			require.Equal(t, cursorFault, since.state, "the call ends the cursors, as every call that returns the error")
			tx.MarkSchemaChanged()
			require.ErrorIs(t, tx.Commit(), want)
		}},
	}
	tempFilesIn(t)
	stops := []int{1, 5, 60, 200}
	if testing.Short() {
		stops = []int{5, 60}
	}
	run := 0
	for _, mode := range modes {
		for _, spills := range []bool{true, false} {
			opts := mode.opts
			opts.DisableAutoCheckpoint, opts.CacheSize = true, 2000
			if spills && !opts.InMemory { // whose cache holds every page
				opts.CacheSize = cache
			} else if spills {
				continue
			}
			db, want := holedFile(t, opts, 1500)
			for _, pages := range stops {
				for _, how := range []string{"error", "panic", "panic inside a page"} {
					then := next[run%len(next)]
					run++
					t.Run(fmt.Sprintf("%s, cache %d, %s after %d pages, then %s", mode.name, opts.CacheSize, how, pages, then.name), func(t *testing.T) {
						tx := beginWrite(t, db)
						before := takeImage(t, db.pager)
						poll, wantErr := stopAt(pages, how == "panic"), errStop
						if how != "error" {
							wantErr = errVacuumStopped
						}
						if how == "panic inside a page" {
							n := 0
							testBackupPageFetchedHook = func() {
								if n++; n > pages {
									panic(errStop)
								}
							}
							defer func() { testBackupPageFetchedHook = nil }()
							poll = noPoll
						}
						require.Equal(t, errStop, copyBack(t, tx, &tx.ReadTx, poll))
						testBackupPageFetchedHook = nil
						spilled := db.pager.wal.nFrame.Load() - db.pager.walBaseFrame()
						require.Equal(t, spills && pages > cache, spilled > 0)
						then.do(t, db, tx, wantErr)
						_ = tx.Rollback()

						tx = beginWrite(t, db)
						requireImage(t, before, db.pager, "after the end of the transaction")
						require.NoError(t, tx.Rollback())
						requireNow(t, db, want)
						requireReopened(t, db, opts, want)
					})
				}
			}
			// the log over the frames of the failed copies
			rows := lastRows(20, 3000)
			putRows(t, db, "a", rows...)
			want = want.with("a", rows...)
			requireReopened(t, db, opts, want)
			vacuum(t, db)
			requireNow(t, db, want)
			require.NoError(t, db.Checkpoint(CheckpointTruncate))
			requireNow(t, db, want)
			requireReopened(t, db, opts, want)
		}
	}
}

// A vacuum that fails before it has replaced a page has not touched the
// transaction.
func TestVacuum_FailedBeforeCopyBack(t *testing.T) {
	tempFilesIn(t)
	db, want := holedFile(t, Options{}, 300)
	tx := beginWrite(t, db)
	require.Equal(t, errStop, copyBack(t, tx, &tx.ReadTx, stopAt(0, false)))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(t, tx.Vacuum(ctx, nil), context.Canceled)
	require.False(t, tx.HasChanges())
	require.NoError(t, tx.Vacuum(context.Background(), nil))
	require.NoError(t, tx.Commit())
	requireNow(t, db, want)
}

// An image larger than the database it replaces, with and without spilled pages:
// the database grows by it, or a rollback leaves it as it was, and it can be
// written on either way.
func TestVacuum_ImageLarger(t *testing.T) {
	tempFilesIn(t)
	for _, mode := range modes {
		for _, cache := range []int{20, 2000} {
			for _, commit := range []bool{true, false} {
				t.Run(fmt.Sprintf("%s, cache %d, commit %v", mode.name, cache, commit), func(t *testing.T) {
					opts := mode.opts
					opts.Checksum, opts.CacheSize = true, cache
					large, largeRows := holedFile(t, opts, 1500)
					want := content{"a": {{[]byte("k"), []byte("v")}}, "x": nil}
					db := treesFile(t, opts, []string{"a", "x"}, [][]row{want["a"], nil})
					if mode.name == "multi-process" {
						require.NoError(t, db.Checkpoint(CheckpointTruncate))
					}
					old := beginRead(t, db)
					tx := beginWrite(t, db)
					require.NoError(t, copyBack(t, tx, beginRead(t, large), noPoll))
					requireContent(t, &tx.ReadTx, largeRows)
					size := db.pager.dbSize.Load()
					require.Greater(t, size, uint32(200))
					requireContent(t, old, want)
					if commit {
						tx.MarkDataChanged()
						require.NoError(t, tx.Commit())
						want = largeRows
					} else {
						require.NoError(t, tx.Rollback())
						size = 3
					}
					requireNow(t, db, want)
					require.Equal(t, size, db.pager.dbSize.Load())
					rows := lastRows(50, 9000)
					putRows(t, db, "a", rows...)
					want = want.with("a", rows...)
					requireNow(t, db, want)
					requireReopened(t, db, opts, want)
					require.NoError(t, old.Rollback())
					require.NoError(t, db.Checkpoint(CheckpointTruncate))
					requireNow(t, db, want)
					requireReopened(t, db, opts, want)
				})
			}
		}
	}
}

// v2.0.0 to v2.2.1 could leave a free page's bytes unwritten: its checksum or its
// tag is wrong, and no tree has it. The copy back replaces it without a look. A
// Backup into the database reads it, as SQLite does.
func TestVacuum_FreePageNeverWritten(t *testing.T) {
	tempFilesIn(t)
	for _, tc := range tempCodecs[1:] {
		t.Run(tc.name, func(t *testing.T) {
			opts := tc.opts
			opts.CacheSize = 50
			told := 0
			opts.OnIntegrityError = func(uint32, error) { told++ }
			db, want := holedFile(t, opts, 600)
			require.NoError(t, db.Checkpoint(CheckpointTruncate))
			tx := beginWrite(t, db)
			trunk, err := db.pager.getPage(db.pager.header.FirstFreelistPg)
			require.NoError(t, err)
			low := uint32(math.MaxUint32)
			for i := range binary.BigEndian.Uint32(trunk.data[4:]) {
				low = min(low, binary.BigEndian.Uint32(trunk.data[8+4*i:]))
			}
			db.pager.releasePage(trunk)
			require.NoError(t, tx.Rollback())
			path := db.Path()
			require.NoError(t, db.Close())
			sound := filepath.Join(t.TempDir(), "sound.db")
			copyFile(t, path, sound)
			f, err := os.OpenFile(path, os.O_RDWR, 0)
			require.NoError(t, err)
			_, err = f.WriteAt(make([]byte, 4096), int64(low-1)*4096)
			require.NoError(t, err)
			require.NoError(t, f.Close())

			db, err = testOpen(t, path, opts)
			require.NoError(t, err)
			t.Cleanup(func() { _ = db.Close() })
			src, err := testOpen(t, sound, opts)
			require.NoError(t, err)
			t.Cleanup(func() { _ = src.Close() })
			b, err := db.BackupInit(src)
			require.NoError(t, err)
			require.ErrorIs(t, b.Step(context.Background(), -1), ErrPageIntegrity)
			require.ErrorIs(t, b.Finish(), ErrPageIntegrity)
			require.NotZero(t, told)

			told = 0
			requireNow(t, db, want)
			vacuum(t, db)
			require.Less(t, low, db.pager.dbSize.Load())
			requireNow(t, db, want)
			require.NoError(t, db.Checkpoint(CheckpointTruncate))
			result, err := db.VerifyIntegrity(context.Background())
			require.NoError(t, err)
			require.Empty(t, result.Errors)
			require.Zero(t, told)
		})
	}
}

// The other free page that those versions could leave: it is in neither the log nor
// the file, which ends before it. The copy back does not read that one either.
func TestVacuum_FreePagePastTheFile(t *testing.T) {
	tempFilesIn(t)
	db, err := testOpen(t, filepath.Join(t.TempDir(), "main.db"), Options{DisableAutoCheckpoint: true})
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	tx := beginWrite(t, db)
	ns, err := tx.CreateNamespace("a")
	require.NoError(t, err)
	var free [3]uint32
	for i := range free {
		pg, err := db.pager.allocatePage()
		require.NoError(t, err)
		free[i] = pg.pgno
		db.pager.releasePage(pg)
	}
	rows := lastRows(50, 3000)
	for _, r := range rows {
		require.NoError(t, tx.Put(ns, r.key, r.value))
	}
	for _, pgno := range free {
		require.NoError(t, db.pager.freePage(pgno))
	}
	for _, pgno := range free[1:] { // the first one lists them
		db.pager.writerCache.discard(pgno)
	}
	require.NoError(t, tx.Commit())
	old := beginRead(t, db)
	_, err = db.pager.getPageReader(free[2], old.walMaxFrame, old.cache)
	require.ErrorIs(t, err, errPageCutShort)

	vacuum(t, db)
	require.Less(t, free[2], db.pager.dbSize.Load())
	requireNow(t, db, content{"a": rows})
}

// pollCtx calls f with the number of the look a vacuum takes at its context: at
// its first page and at every 256th after it.
type pollCtx struct {
	context.Context
	n int
	f func(n int) error
}

func (c *pollCtx) Err() error {
	c.n++
	return c.f(c.n)
}

func vacuumPolled(tx *WriteTx, f func(n int) error) error {
	return tx.Vacuum(&pollCtx{Context: context.Background(), f: f}, nil)
}

// A reader that began before a vacuum sees the old database during it, after it,
// after a checkpoint and after the log has been written on, wherever it had its
// pages from. While it is there the file and the store of a database in memory
// keep their size, and shrink at the first checkpoint after it.
func TestVacuum_OtherReaders(t *testing.T) {
	tempFilesIn(t)
	for _, mode := range modes {
		for _, start := range []string{"in the log", "in the file", "in both"} {
			t.Run(mode.name+", "+start, func(t *testing.T) {
				opts := mode.opts
				opts.DisableAutoCheckpoint, opts.CacheSize = true, 20
				db, want := holedFile(t, opts, 600)
				rows := lastRows(100, 2000)
				if start != "in the log" {
					require.NoError(t, db.Checkpoint(CheckpointPassive))
				}
				if start == "in both" {
					putRows(t, db, "a", rows...)
					want = want.with("a", rows...)
				}
				old := beginRead(t, db)
				require.Equal(t, start == "in the file", old.walSlot == 0)
				before, err := old.DatabaseSize()
				require.NoError(t, err)
				pages := func() int64 {
					if opts.InMemory {
						return int64(len(db.pager.master.pages))
					}
					return fileSize(t, db.Path()) / 4096
				}
				stored := pages()

				tx := beginWrite(t, db)
				looks := 0
				require.NoError(t, vacuumPolled(tx, func(n int) error {
					looks = n
					requireContent(t, old, want)
					return nil
				}))
				require.Greater(t, looks, 1)
				requireContent(t, old, want)
				require.NoError(t, tx.Commit())
				now := want
				for i := range 3 {
					requireContent(t, old, want)
					requireNow(t, db, now)
					require.GreaterOrEqual(t, pages(), stored)
					require.NoError(t, db.Checkpoint(CheckpointPassive))
					requireContent(t, old, want)
					requireNow(t, db, now)
					require.GreaterOrEqual(t, pages(), stored)
					more := lastRows(100+10*(i+1), 3000)[100+10*i:]
					putRows(t, db, "a", more...)
					now = now.with("a", more...)
					if i == 1 {
						vacuum(t, db)
					}
				}
				size, err := old.DatabaseSize()
				require.NoError(t, err)
				require.Equal(t, before, size)
				require.NoError(t, old.Rollback())
				require.NoError(t, db.Checkpoint(CheckpointPassive))
				require.EqualValues(t, db.pager.dbSize.Load(), pages())
				require.Less(t, db.pager.dbSize.Load(), before)
				requireNow(t, db, now)
				requireReopened(t, db, opts, now)
			})
		}
	}
}

// A database in memory gives its memory back: the store drops the pages above the
// size when the whole log is copied, and a truncate checkpoint drops the log. The
// writer's cache has dropped them by then.
func TestVacuum_InMemory(t *testing.T) {
	db, want := holedFile(t, Options{InMemory: true, DisableAutoCheckpoint: true, CacheSize: 50}, 600)
	store, log := db.pager.master, db.pager.wal
	cached := func() (last uint32) {
		for _, pg := range db.pager.writerCache.apHash {
			for ; pg != nil; pg = pg.hashNext {
				last = max(last, pg.pgno)
			}
		}
		return last
	}
	require.NoError(t, db.Checkpoint(CheckpointPassive))
	full := db.pager.dbSize.Load()
	require.Len(t, store.pages, int(full))

	old := beginRead(t, db)
	require.Equal(t, full, cached())
	vacuum(t, db)
	size := db.pager.dbSize.Load()
	require.Less(t, 2*size, full)
	require.LessOrEqual(t, cached(), size)
	require.NoError(t, db.Checkpoint(CheckpointPassive))
	require.Len(t, store.pages, int(full))
	requireContent(t, old, want)
	require.NoError(t, old.Rollback())
	require.NoError(t, db.Checkpoint(CheckpointPassive))
	require.Len(t, store.pages, int(size))
	requireNow(t, db, want)
	require.NotEmpty(t, log.memFrames, "a passive checkpoint leaves the log")
	require.NoError(t, db.Checkpoint(CheckpointTruncate))
	require.Zero(t, cap(log.memFrames))
	require.LessOrEqual(t, cap(log.memArena), log.leastArena())
	requireNow(t, db, want)

	// and grows and shrinks again
	for range 2 {
		rows := lastRows(200, 3000)
		putRows(t, db, "a", rows...)
		grown := want.with("a", rows...)
		requireNow(t, db, grown)
		require.NoError(t, db.Checkpoint(CheckpointTruncate))
		require.Len(t, store.pages, int(db.pager.dbSize.Load()))
		requireNow(t, db, grown)
		tx := beginWrite(t, db)
		ns, err := tx.GetNamespace("a")
		require.NoError(t, err)
		for _, r := range rows {
			require.NoError(t, tx.Delete(ns, r.key))
		}
		require.NoError(t, tx.Commit())
		vacuum(t, db)
		require.LessOrEqual(t, cached(), size)
		require.NoError(t, db.Checkpoint(CheckpointTruncate))
		require.Len(t, store.pages, int(size))
		requireNow(t, db, want)
	}
}

// While it builds, a vacuum holds the database's page cache, the source view's
// and the temporary database's. The view's is gone when it copies back.
func TestVacuum_Caches(t *testing.T) {
	const cache = 50
	tempFilesIn(t)
	inUse := slabPages(t, 2000)
	db, want := holedFile(t, Options{CacheSize: cache, UsePageSlab: true}, 3000)
	require.Greater(t, db.pager.dbSize.Load(), uint32(10*cache))
	tx := beginWrite(t, db)
	building, copying := 0, 0
	testBackupPageFetchedHook = func() { copying = max(copying, inUse()) }
	defer func() { testBackupPageFetchedHook = nil }()
	require.NoError(t, vacuumPolled(tx, func(int) error {
		if copying == 0 {
			building = max(building, inUse())
		}
		return nil
	}))
	require.Greater(t, building, 2*cache)
	require.LessOrEqual(t, building, 3*(cache+20))
	require.Greater(t, copying, cache)
	require.LessOrEqual(t, copying, 2*(cache+20))
	require.NoError(t, tx.Commit())
	require.LessOrEqual(t, inUse(), cache+20)
	requireNow(t, db, want)
}

// Vacuums, and failed ones, leave no memory behind them.
func TestVacuum_MemoryReturns(t *testing.T) {
	tempFilesIn(t)
	for _, mode := range modes {
		t.Run(mode.name, func(t *testing.T) {
			opts := mode.opts
			opts.CacheSize = 100
			db, want := holedFile(t, opts, 1500)
			heap := func() float64 {
				require.NoError(t, db.Checkpoint(CheckpointTruncate))
				resetPageBufferPool()
				runtime.GC()
				runtime.GC()
				var m runtime.MemStats
				runtime.ReadMemStats(&m)
				return float64(m.HeapAlloc) / 1e6
			}
			round := func() {
				vacuum(t, db)
				copied := 0
				testBackupPageFetchedHook = func() { copied++ }
				defer func() { testBackupPageFetchedHook = nil }()
				tx, err := db.BeginWrite()
				require.NoError(t, err)
				require.ErrorIs(t, vacuumPolled(tx, func(int) error {
					if copied > 0 {
						return errStop
					}
					return nil
				}), errStop)
				require.NotZero(t, copied)
				require.ErrorIs(t, tx.Commit(), errStop)
				requireCacheUnpinned(t, db.pager.writerCache, "after a failed vacuum")
			}
			round()
			before := heap()
			for range 10 {
				round()
			}
			after := heap()
			t.Logf("heap %.1f MB, then %.1f MB; a database of %.1f MB", before, after, float64(db.DatabaseSize())*4096/1e6)
			require.Less(t, after, before+0.5)
			requireNow(t, db, want)
		})
	}
}

// A vacuum needs a transaction of its own. One it refuses goes on as before.
func TestVacuum_Refusals(t *testing.T) {
	tempFilesIn(t)
	const rows = 3000
	old := func(i int) row { k, v := tempRow(i, 1); return row{k, v} }
	for _, mode := range modes {
		for _, tc := range []struct {
			name string
			do   func(t *testing.T, tx *WriteTx, ns *Namespace)
			want error
		}{
			{"nothing", func(*testing.T, *WriteTx, *Namespace) {}, nil},
			{"a savepoint released", func(t *testing.T, tx *WriteTx, _ *Namespace) {
				id, err := tx.Savepoint()
				require.NoError(t, err)
				require.NoError(t, tx.ReleaseSavepoint(id))
			}, nil},
			{"a cursor closed", func(t *testing.T, tx *WriteTx, ns *Namespace) {
				cur := tx.NewCursor(ns)
				require.NoError(t, cur.First())
				cur.Close()
			}, nil},
			{"a cursor", func(t *testing.T, tx *WriteTx, ns *Namespace) {
				cur := tx.NewCursor(ns)
				require.NoError(t, cur.First())
				t.Cleanup(cur.Close)
			}, ErrVacuumInTransaction},
			{"a savepoint", func(t *testing.T, tx *WriteTx, _ *Namespace) {
				_, err := tx.Savepoint()
				require.NoError(t, err)
			}, ErrVacuumInTransaction},
			{"a put", func(t *testing.T, tx *WriteTx, ns *Namespace) {
				require.NoError(t, tx.Put(ns, []byte("\xffk"), nil))
			}, ErrVacuumInTransaction},
			// all of them spilled into a log that was copied in full: the
			// writes start it over, and a source view would find a mixture
			{"every row", func(t *testing.T, tx *WriteTx, ns *Namespace) {
				for i := range rows {
					key, value := tempRow(i, 2)
					require.NoError(t, tx.Put(ns, key, value))
				}
			}, ErrVacuumInTransaction},
			{"a put rolled back", func(t *testing.T, tx *WriteTx, ns *Namespace) {
				id, err := tx.Savepoint()
				require.NoError(t, err)
				require.NoError(t, tx.Put(ns, []byte("\xffk"), nil))
				require.NoError(t, tx.RollbackToSavepoint(id))
				require.NoError(t, tx.ReleaseSavepoint(id))
			}, ErrVacuumInTransaction},
			{"MarkSchemaChanged", func(t *testing.T, tx *WriteTx, _ *Namespace) {
				tx.MarkSchemaChanged()
			}, ErrVacuumInTransaction},
		} {
			t.Run(mode.name+", "+tc.name, func(t *testing.T) {
				opts := mode.opts
				opts.DisableAutoCheckpoint, opts.NoCommitSync, opts.CacheSize = true, true, 30
				db, err := testOpen(t, filepath.Join(t.TempDir(), "main.db"), opts)
				require.NoError(t, err)
				t.Cleanup(func() { _ = db.Close() })
				commitVersion(t, db, 1, rows)
				require.NoError(t, db.Checkpoint(CheckpointPassive))
				tx := beginWrite(t, db)
				ns, err := tx.GetNamespace("t")
				require.NoError(t, err)
				cookie := tx.SnapshotSchemaCookie()
				tc.do(t, tx, ns)
				marked := tx.SchemaChanged()
				looked := false
				err = vacuumPolled(tx, func(int) error { looked = true; return nil })
				require.Equal(t, tc.want, err)
				require.Equal(t, tc.want == nil, looked, "refused before anything is read")
				require.Equal(t, marked, tx.SchemaChanged())
				if tc.want != nil && len(db.pager.savepoints) == 0 {
					key, value := tempRow(rows, 1)
					require.NoError(t, tx.Put(ns, key, value))
				}
				require.NoError(t, tx.Commit())
				r := beginRead(t, db)
				require.NoError(t, r.IntegrityCheck())
				if tc.want == nil {
					want := make([]row, rows)
					for i := range want {
						want[i] = old(i)
					}
					requireRows(t, r, "t", want)
				}
				if tc.want == nil || marked {
					cookie++
				}
				require.Equal(t, cookie, r.SnapshotSchemaCookie())
			})
		}
	}
	db, _ := holedFile(t, Options{}, 30)
	tx := beginWrite(t, db)
	require.NoError(t, tx.Rollback())
	require.Equal(t, ErrTxClosed, tx.Vacuum(context.Background(), nil))

	// The copy back does not rely on the caller for it.
	tx = beginWrite(t, db)
	_, err := tx.Savepoint()
	require.NoError(t, err)
	require.Equal(t, ErrVacuumInTransaction, copyBack(t, tx, &tx.ReadTx, noPoll))
	require.False(t, tx.HasChanges())
}

// A backup of the database that is half done when a vacuum commits, fails or is
// rolled back is a copy of the database at its end.
func TestVacuum_BackupAttached(t *testing.T) {
	tempFilesIn(t)
	ctx := context.Background()
	for _, end := range []string{"commit", "failure", "rollback"} {
		for _, copied := range []int{10, 1 << 20} { // before the vacuum
			t.Run(fmt.Sprintf("%s, %d pages copied", end, copied), func(t *testing.T) {
				opts := Options{Checksum: true, CacheSize: 20}
				db, want := holedFile(t, opts, 600)
				size := db.pager.dbSize.Load()
				copied := min(copied, int(size)-1)
				out, err := Open(filepath.Join(t.TempDir(), "backup.db"), db.BackupDestinationOptions())
				require.NoError(t, err)
				t.Cleanup(func() { _ = out.Close() })
				b, err := out.BackupInit(db)
				require.NoError(t, err)
				require.NoError(t, b.Step(ctx, copied))

				tx := beginWrite(t, db)
				if end == "failure" {
					require.ErrorIs(t, copyBack(t, tx, &tx.ReadTx, stopAt(50, false)), errStop)
					require.ErrorIs(t, tx.Commit(), errStop)
				} else {
					require.NoError(t, tx.Vacuum(ctx, nil))
					if end == "commit" {
						require.NoError(t, tx.Commit())
						size = db.pager.dbSize.Load()
					} else {
						require.NoError(t, tx.Rollback())
					}
				}
				for err = nil; err == nil; {
					err = b.Step(ctx, 20)
				}
				require.Equal(t, ErrBackupDone, err)
				restarts := 1
				if end == "commit" { // it is sent the pages of the vacuum
					restarts = 0
				}
				require.EqualValues(t, restarts, b.Restarts())
				require.NoError(t, b.Finish())
				requireNow(t, out, want)
				require.Equal(t, size, out.pager.dbSize.Load())
				requireNow(t, db, want)
			})
		}
	}
}

// Transactions after a vacuum write on what it left, and others vacuum again.
func TestVacuum_ChangesAfter(t *testing.T) {
	tempFilesIn(t)
	for _, mode := range modes {
		t.Run(mode.name, func(t *testing.T) {
			opts := mode.opts
			opts.CacheSize = 50
			db, want := holedFile(t, opts, 600)
			rnd := rand.New(rand.NewSource(2))
			for i := range 5 {
				vacuum(t, db)
				tx := beginWrite(t, db)
				name := fmt.Sprintf("new %d", i)
				_, err := tx.CreateNamespace(name)
				require.NoError(t, err)
				b, err := tx.GetNamespace("b")
				require.NoError(t, err)
				a, err := tx.GetNamespace("a")
				require.NoError(t, err)
				kept := want["b"][:0:0]
				for _, r := range want["b"] {
					switch rnd.Intn(3) {
					case 0:
						require.NoError(t, tx.Delete(b, r.key))
						continue
					case 1:
						r.value = lastRows(1, rnd.Intn(9000)+40)[0].value
						require.NoError(t, tx.Put(b, r.key, r.value))
					}
					kept = append(kept, r)
				}
				rows := lastRows(20*(i+1), 300)[20*i:]
				for _, r := range rows {
					require.NoError(t, tx.Put(a, r.key, r.value))
				}
				tx.MarkSchemaChanged()
				require.NoError(t, tx.Commit())
				want = want.with("a", rows...).with(name)
				want["b"] = kept
				requireNow(t, db, want)
				requireReopened(t, db, opts, want)
				if i == 2 {
					require.NoError(t, db.Checkpoint(CheckpointPassive))
				}
			}
		})
	}
}

// The transaction of a vacuum writes on, with namespaces got after it.
func TestVacuum_WritesAfterInTransaction(t *testing.T) {
	tempFilesIn(t)
	for _, mode := range modes {
		t.Run(mode.name, func(t *testing.T) {
			opts := mode.opts
			opts.CacheSize, opts.NoCommitSync = 30, true
			db, want := holedFile(t, opts, 300)
			tx := beginWrite(t, db)
			require.NoError(t, tx.Vacuum(context.Background(), nil))
			get := func(name string) *Namespace {
				ns, err := tx.GetNamespace(name)
				require.NoError(t, err)
				return ns
			}
			put := func(name string, rows ...row) {
				ns := get(name)
				for _, r := range rows {
					require.NoError(t, tx.Put(ns, r.key, r.value))
				}
			}
			rows := lastRows(60, 3000)
			put("a", rows[:20]...)
			for _, r := range want["b"][:50] {
				require.NoError(t, tx.Delete(get("b"), r.key))
			}

			id, err := tx.Savepoint()
			require.NoError(t, err)
			_, err = tx.CreateNamespace("rolled back")
			require.NoError(t, err)
			put("rolled back", rows...)
			require.NoError(t, tx.DeleteNamespace("a"))
			require.NoError(t, tx.RollbackToSavepoint(id))
			require.NoError(t, tx.ReleaseSavepoint(id))

			_, err = tx.CreateNamespace("new")
			require.NoError(t, err)
			put("new", rows[20:]...)
			require.NoError(t, tx.DeleteNamespace("empty"))
			require.Equal(t, ErrVacuumInTransaction, tx.Vacuum(context.Background(), nil))
			require.NoError(t, tx.Commit())

			want = want.with("a", rows[:20]...).with("new", rows[20:]...)
			want["b"] = want["b"][50:]
			delete(want, "empty")
			requireNow(t, db, want)
			requireReopened(t, db, opts, want)
			require.NoError(t, db.Checkpoint(CheckpointTruncate))
			requireNow(t, db, want)
			requireReopened(t, db, opts, want)
		})
	}
}

// chainFile makes a database file whose vacuum spends most of its looks inside
// one overflow chain.
func chainFile(t testing.TB, opts Options) (path string, want content) {
	t.Helper()
	want = content{
		"a": lastRows(100, 1000),
		"b": {{[]byte("long"), make([]byte, 4_000_000)}},
		"c": lastRows(100, 1000),
	}
	rand.New(rand.NewSource(1)).Read(want["b"][0].value)
	db := treesFile(t, opts, []string{"a", "b", "c"}, [][]row{want["a"], want["b"], want["c"]})
	require.NoError(t, db.Close())
	return db.Path(), want
}

// ctx ends or the database is closed at any look a vacuum takes: the error says
// which it was, Close returns, and the database is as it was.
func TestVacuum_CancelAndClose(t *testing.T) {
	dir := tempFilesIn(t)
	for _, inProcess := range []bool{false, true} {
		opts := Options{InProcess: inProcess, NoCommitSync: true, Checksum: true, CacheSize: 50}
		file, want := chainFile(t, opts)
		run := func(at int, closes bool) (looks int) {
			path := filepath.Join(t.TempDir(), "main.db")
			copyFile(t, file, path)
			db, err := testOpen(t, path, opts)
			require.NoError(t, err)
			tx := beginWrite(t, db)
			cookie := tx.SnapshotSchemaCookie()
			closed := make(chan error, 1)
			err = vacuumPolled(tx, func(n int) error {
				looks = n
				if n != at {
					return nil
				}
				if !closes {
					return context.DeadlineExceeded
				}
				go func() { closed <- db.Close() }()
				require.Eventually(t, db.closing.Load, 10*time.Second, 100*time.Microsecond)
				return nil
			})
			require.NotErrorIs(t, err, ErrCorrupt)
			switch {
			case at == 0:
				require.NoError(t, err)
				require.NoError(t, tx.Rollback())
				require.NoError(t, db.Close())
				return looks
			case closes:
				require.ErrorIs(t, err, ErrClosed)
				require.Error(t, tx.Commit())
				select {
				case err = <-closed:
					require.NoError(t, err)
				case <-time.After(30 * time.Second):
					require.FailNow(t, "Close did not return")
				}
			default:
				require.Equal(t, context.DeadlineExceeded, err)
				require.Equal(t, at, looks)
				_ = tx.Commit()
				requireNow(t, db, want)
				require.NoError(t, db.Close())
			}
			require.Empty(t, fileNames(t, dir))
			db, err = testOpen(t, path, opts)
			require.NoError(t, err)
			defer func() { require.NoError(t, db.Close()) }()
			requireNow(t, db, want)
			require.Equal(t, cookie, db.LocalSchemaCookie())
			return looks
		}
		all := run(0, false)
		require.Greater(t, all, 7)
		for at := 1; at <= all; at++ {
			run(at, false)
			if at < all { // after the last look nothing ends a vacuum
				run(at, true)
			}
		}
	}
}

// A panic through a vacuum, or a runtime.Goexit, wherever it comes from: nothing
// is kept of its caches, its file and its locks, and nothing is committed.
func TestVacuum_Panic(t *testing.T) {
	dir := tempFilesIn(t)
	inUse := slabPages(t, 2000)
	opts := Options{NoCommitSync: true, UsePageSlab: true, CacheSize: 50}
	file, want := chainFile(t, opts)
	db, err := testOpen(t, file, opts)
	require.NoError(t, err)
	defer func() { require.NoError(t, db.Close()) }()
	defer func() { testBackupPageFetchedHook = nil }()

	// run ends a vacuum at a look, or at a page of the copy back.
	run := func(look, page int, exits bool) (looks, pages int) {
		end := func() {
			if exits {
				runtime.Goexit()
			}
			panic(errStop)
		}
		testBackupPageFetchedHook = func() {
			if pages++; pages == page {
				end()
			}
		}
		tx := beginWrite(t, db)
		over := make(chan any)
		go func() {
			defer func() { over <- recover() }()
			err := vacuumPolled(tx, func(n int) error {
				if looks = n; looks == look {
					end()
				}
				return nil
			})
			require.NoError(t, err)
		}()
		r := <-over
		if look == 0 && page == 0 {
			require.Nil(t, r)
		} else if !exits {
			require.Equal(t, errStop, r)
		}
		requireCacheUnpinned(t, db.pager.writerCache, "look %d, page %d", look, page)
		require.LessOrEqual(t, inUse(), 2*(opts.CacheSize+20), "look %d, page %d", look, page)
		require.Empty(t, fileNames(t, dir))
		if pages > 0 && look+page > 0 {
			require.Equal(t, errVacuumStopped, tx.Commit())
		} else {
			require.NoError(t, tx.Rollback())
		}
		requireNow(t, db, want)
		return looks, pages
	}
	looks, pages := run(0, 0, false)
	require.Greater(t, pages, 1000)
	for _, exits := range []bool{false, true} {
		for look := 1; look <= looks; look++ {
			run(look, 0, exits)
		}
		for _, page := range []int{1, 2, 100, pages} {
			run(0, page, exits)
		}
	}
	vacuum(t, db)
	requireNow(t, db, want)
}
