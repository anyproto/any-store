package anystore

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-store/v2/internal/btree"
)

// vacuumBtree moves the roots of all trees behind the handles of fx, as the
// vacuum of another process does.
func vacuumBtree(t testing.TB, fx *fixture) {
	t.Helper()
	tx, err := fx.DB.(*db).btreeDB.BeginWrite()
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	require.NoError(t, tx.Vacuum(ctx, nil))
	require.NoError(t, tx.Commit())
}

// rootOf is the root page of a namespace in the transaction of ctx, or in the
// newest snapshot.
func rootOf(ctx context.Context, t testing.TB, fx *fixture, namespace string) (root uint32) {
	t.Helper()
	require.NoError(t, fx.DB.(*db).doReadTx(ctx, func(tx *btree.ReadTx) error {
		ns, err := tx.GetNamespace(namespace)
		if err == nil {
			root = ns.RootPage()
		}
		return err
	}))
	return root
}

// padded creates the collections names, the first of which is dropped: a vacuum
// gives each of the others the root of one before it.
func padded(t testing.TB, fx *fixture, names ...string) []Collection {
	t.Helper()
	var colls []Collection
	for _, name := range append([]string{"pad"}, names...) {
		c, err := fx.CreateCollection(ctx, name)
		require.NoError(t, err)
		require.NoError(t, c.Insert(ctx, anyenc.MustParseJson(fmt.Sprintf(`{"id":"first","of":%q}`, name))))
		colls = append(colls, c)
	}
	require.NoError(t, colls[0].Drop(ctx))
	return colls[1:]
}

func insertID(ctx context.Context, t testing.TB, c Collection, id string) {
	t.Helper()
	require.NoError(t, c.Insert(ctx, anyenc.MustParseJson(fmt.Sprintf(`{"id":%q}`, id))))
}

// requireIDs checks that c has the documents ids, given in order, and no other.
func requireIDs(ctx context.Context, t testing.TB, c Collection, ids ...string) {
	t.Helper()
	it, err := c.Find(nil).Sort("id").Iter(ctx)
	require.NoError(t, err)
	defer func() { require.NoError(t, it.Close()) }()
	var got []string
	for it.Next() {
		doc, err := it.Doc()
		require.NoError(t, err)
		got = append(got, doc.Value().GetString("id"))
	}
	require.NoError(t, it.Err())
	require.Equal(t, ids, got)
}

// A collection whose root another process's vacuum moved is the one it was: its
// handle goes on with the root of each transaction's snapshot, the names it had
// before included.
func TestLoadSchema_MovedRootReloads(t *testing.T) {
	fx := newFixture(t)
	c := padded(t, fx, "a", "b")
	first := beginRead(t, fx)
	require.NoError(t, c[1].Rename(ctx, "renamed"))
	old := beginRead(t, fx)

	vacuumBtree(t, fx)
	require.NotEqual(t, rootOf(old.Context(), t, fx, "renamed"), rootOf(ctx, t, fx, "renamed"), "setup: the root moved")
	require.Equal(t, rootOf(old.Context(), t, fx, "a"), rootOf(ctx, t, fx, "renamed"), "setup: to another collection's")
	insertID(ctx, t, c[1], "second")
	insertID(ctx, t, c[0], "third")
	for range 2 { // the version of the newest snapshot, and then another transaction's
		requireIDs(ctx, t, c[1], "first", "second")
		requireIDs(old.Context(), t, c[1], "first")
		requireIDs(first.Context(), t, c[1], "first")
		requireIDs(ctx, t, c[0], "first", "third")
	}
	for name, tx := range map[string]ReadTx{"b": first, "renamed": old} {
		h, err := fx.OpenCollection(tx.Context(), name)
		require.NoError(t, err)
		require.True(t, h == c[1])
	}
	require.NoError(t, fx.IntegrityCheck(ctx))
}

// A collection that another process dropped and made anew is another one under the
// same name, also when its root is on another page: the handle ends.
func TestLoadSchema_MovedRootOfAnotherCollection(t *testing.T) {
	fx := newFixture(t)
	c, dbi := padded(t, fx, "a")[0], fx.DB.(*db)
	before := rootOf(ctx, t, fx, "a")
	require.NoError(t, dbi.doWriteTx(ctx, func(tx *btree.WriteTx) error {
		tx.MarkSchemaChanged()
		return tx.Put(dbi.systemNS, collKey("a"), newCatalogID())
	}))
	vacuumBtree(t, fx)
	require.NotEqual(t, before, rootOf(ctx, t, fx, "a"), "setup: the root moved")
	_, err := c.FindId(ctx, "first")
	require.ErrorIs(t, err, ErrCollectionNotFound)
	_, err = c.FindId(ctx, "first")
	require.ErrorIs(t, err, ErrCollectionClosed)
}

// A handle opened before a vacuum goes on wherever its old root page is now:
// inside another tree, where a write through it would damage that one, or past
// the end of the database.
func TestVacuum_OldRootsAnywhere(t *testing.T) {
	for _, where := range []string{"inside a tree", "past the end"} {
		t.Run(where, func(t *testing.T) {
			fx := newFixture(t)
			fill := func(c Collection, from, to int) {
				tx, err := fx.WriteTx(ctx)
				require.NoError(t, err)
				for i := from; i < to; i++ {
					require.NoError(t, c.Insert(tx.Context(), anyenc.MustParseJson(fmt.Sprintf(`{"id":%d,"a":%d}`, i, i%50))))
				}
				require.NoError(t, tx.Commit())
			}
			big, err := fx.CreateCollection(ctx, "big")
			require.NoError(t, err)
			fill(big, 0, 3000)
			late, err := fx.CreateCollection(ctx, "late")
			require.NoError(t, err)
			require.NoError(t, late.EnsureIndex(ctx, IndexInfo{Name: "a", Fields: []string{"a"}}))
			fill(late, 0, 100)
			fill(big, 3000, 6000)
			trees := []string{"late", indexNsName("late", "a")}
			old := []uint32{rootOf(ctx, t, fx, trees[0]), rootOf(ctx, t, fx, trees[1])}
			if where == "past the end" {
				require.NoError(t, big.Drop(ctx))
			}

			require.NoError(t, fx.Vacuum(ctx))
			stats, err := fx.Stats(ctx)
			require.NoError(t, err)
			for i, tree := range trees {
				require.Less(t, rootOf(ctx, t, fx, tree), uint32(10), "setup: the roots come first")
				if where == "past the end" {
					require.Greater(t, old[i], uint32(stats.PageCount), "setup")
				} else {
					require.Greater(t, old[i], uint32(10), "setup")
					require.Less(t, old[i], uint32(stats.PageCount), "setup")
				}
			}
			byIndex := func(want int) {
				n, err := late.Find(`{"a":7}`).IndexHint(IndexHint{IndexName: "a", Boost: 1_000_000}).Count(ctx)
				require.NoError(t, err)
				require.Equal(t, want, n)
			}
			byIndex(2)
			assertCollCount(t, late, 100)
			fill(late, 100, 600)
			byIndex(12)
			assertCollCount(t, late, 600)
			if where != "past the end" {
				assertCollCount(t, big, 6000)
			}
			require.NoError(t, fx.IntegrityCheck(ctx))
		})
	}
}

// An index of several trees is opened again when any of them has moved, and not
// only one: here the vacuum leaves the first stay trees of it where they are.
func TestVacuum_IndexMovedInPart(t *testing.T) {
	for _, tt := range []struct {
		info          IndexInfo
		trees, search string
	}{
		{IndexInfo{Name: "i", Kind: IndexKindFulltext, Fields: []string{"t"}}, "ftx:docs:i:", `{"$text":{"$search":"w3"}}`},
		{IndexInfo{Name: "i", Kind: IndexKindVector, Vector: &VectorParams{Field: "v", Dim: 4}}, "vix:docs:i:", `{"v":{"$knn":{"$query":[3,1,2,3],"$k":5}}}`},
	} {
		for stay := range 5 {
			t.Run(fmt.Sprintf("%s%d", tt.trees, stay), func(t *testing.T) {
				fx := newFixture(t)
				c, err := fx.CreateCollection(ctx, "docs")
				require.NoError(t, err)
				var pads []Collection
				for i := range 6 {
					pad, err := fx.CreateCollection(ctx, fmt.Sprint("pad", i))
					require.NoError(t, err)
					pads = append(pads, pad)
				}
				drop := func(pads []Collection) {
					for _, pad := range pads {
						require.NoError(t, pad.Drop(ctx))
					}
				}
				drop(pads[:stay]) // their pages go to the first trees
				require.NoError(t, c.EnsureIndex(ctx, tt.info))
				drop(pads[stay:])
				insert := func(from, to int) {
					for i := from; i < to; i++ {
						require.NoError(t, c.Insert(ctx, anyenc.MustParseJson(fmt.Sprintf(`{"id":"%03d","t":"w%d","v":[%d,1,2,%d]}`, i, i%7, i, i*i))))
					}
				}
				insert(0, 60)
				look := func() (ids []string) {
					it, err := c.Find(tt.search).Sort("id").Iter(ctx)
					require.NoError(t, err)
					defer func() { require.NoError(t, it.Close()) }()
					for it.Next() {
						doc, err := it.Doc()
						require.NoError(t, err)
						ids = append(ids, doc.Value().GetString("id"))
					}
					require.NoError(t, it.Err())
					return ids
				}
				roots := func() (roots []uint32) {
					names, err := fx.DB.(*db).btreeDB.ListNamespaces()
					require.NoError(t, err)
					for _, name := range names {
						if strings.HasPrefix(name, tt.trees) {
							roots = append(roots, rootOf(ctx, t, fx, name))
						}
					}
					return roots
				}
				want, before := look(), roots()
				require.NotEmpty(t, want)
				require.Len(t, before, 5)

				require.NoError(t, fx.Vacuum(ctx))
				stayed := 0
				for i, root := range roots() {
					if root == before[i] {
						stayed++
					}
				}
				require.Equal(t, stay, stayed, "setup: %v, then %v", before, roots())
				require.Equal(t, want, look())
				insert(60, 120)
				require.NoError(t, fx.IntegrityCheck(ctx))
			})
		}
	}
}

// polledCtx calls at when it is asked whether it has ended for the nth time. A
// vacuum asks at its begin and while it copies pages.
type polledCtx struct {
	context.Context
	asked, nth int
	at         func()
}

func (c *polledCtx) Err() error {
	if c.asked++; c.asked == c.nth {
		c.at()
	}
	return c.Context.Err()
}

// lastPoll is how often a vacuum of fx asks its ctx: the last time is in the
// copy.
func lastPoll(t *testing.T, fx *fixture) int {
	t.Helper()
	c := &polledCtx{Context: ctx}
	require.NoError(t, fx.Vacuum(c))
	require.Greater(t, c.asked, 1)
	return c.asked
}

// A vacuum that is rolled back has not run, wherever it failed. The schema
// change after it gets the cookie the vacuum had set: nothing learned meanwhile
// is taken for the state at that cookie.
func TestVacuum_RolledBack(t *testing.T) {
	errStep := errors.New("a step after the vacuum")
	var polls int
	for name, fail := range map[string]func(t *testing.T, fx *fixture, meanwhile func()) error{
		"a later step": func(t *testing.T, fx *fixture, meanwhile func()) error {
			return fx.DB.(*db).doWriteTxModified(ctx, func(tx *btree.WriteTx) (bool, error) {
				require.NoError(t, tx.Vacuum(ctx, nil))
				meanwhile()
				return true, errStep
			})
		},
		"the commit": func(t *testing.T, fx *fixture, meanwhile func()) error {
			testHookBeforeBtreeCommit = func(tx *btree.WriteTx) {
				meanwhile()
				require.NoError(t, tx.Rollback())
			}
			defer func() { testHookBeforeBtreeCommit = nil }()
			return fx.Vacuum(ctx)
		},
		"the vacuum": func(t *testing.T, fx *fixture, meanwhile func()) error {
			ending, cancel := context.WithCancel(ctx)
			err := fx.Vacuum(&polledCtx{Context: ending, nth: polls, at: func() { meanwhile(); cancel() }})
			require.ErrorIs(t, err, context.Canceled)
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			fx := newFixture(t)
			polls = lastPoll(t, fx)
			c := padded(t, fx, "a", "b", "c")
			require.NoError(t, c[2].Close())
			before := schemaCookie(t, fx)
			root := rootOf(ctx, t, fx, "b")
			look := func() {
				t.Helper()
				requireIDs(ctx, t, c[0], "first")
				requireIDs(ctx, t, c[1], "first")
				h, err := fx.OpenCollection(ctx, "c")
				require.NoError(t, err)
				requireIDs(ctx, t, h, "first")
			}
			require.Error(t, fail(t, fx, look))
			require.Equal(t, before, schemaCookie(t, fx))
			require.Equal(t, root, rootOf(ctx, t, fx, "b"))
			look()

			require.NoError(t, c[0].Rename(ctx, "renamed"))
			require.Equal(t, before+1, schemaCookie(t, fx), "setup: the cookie the vacuum had set")
			require.Equal(t, root, rootOf(ctx, t, fx, "b"))
			look()
			insertID(ctx, t, c[1], "second")
			requireIDs(ctx, t, c[0], "first")
			require.NoError(t, fx.IntegrityCheck(ctx))

			require.NoError(t, fx.Vacuum(ctx))
			require.NotEqual(t, root, rootOf(ctx, t, fx, "b"), "setup: the root moves")
			requireIDs(ctx, t, c[0], "first")
			requireIDs(ctx, t, c[1], "first", "second")
			require.NoError(t, fx.IntegrityCheck(ctx))
		})
	}
}

// A vacuum finds a damaged page whether reads are told to go on over one or not,
// and leaves it to be found again.
func TestVacuum_IntegrityError(t *testing.T) {
	path, damaged := damagedSweepDB(t)
	for _, goOn := range []bool{false, true} {
		var reported []IntegrityError
		db, err := Open(ctx, path, &Config{ContinueOnIntegrityError: goOn, OnIntegrityError: func(e IntegrityError) { reported = append(reported, e) }})
		require.NoError(t, err)
		err = db.Vacuum(ctx)
		require.ErrorIs(t, err, ErrPageIntegrity)
		require.ErrorIs(t, err, ErrCorrupt)
		require.Len(t, reported, 1)
		require.Equal(t, damaged, reported[0].PageNo)
		require.ErrorIs(t, db.VacuumInto(ctx, filepath.Join(t.TempDir(), "copy.db")), ErrPageIntegrity)
		require.Len(t, reported, 2)
		require.Equal(t, damaged, reported[1].PageNo)
		report, err := db.VerifyIntegrity(ctx)
		require.NoError(t, err)
		require.Equal(t, []IntegrityError{{PageNo: damaged, Kind: IntegrityChecksumMismatch}}, report.Errors)
		c, err := db.OpenCollection(ctx, "c")
		require.NoError(t, err)
		_, err = c.FindId(ctx, sweepDocID(sweepDamagedDoc))
		require.Equal(t, goOn, err == nil)
		require.NoError(t, db.Close())
	}
}

// The settled record goes with the cookie of the vacuum, and the next Open does
// not walk the catalog. One that does not speak for the catalog is copied as it
// is, and the next Open walks. In the output of VacuumInto both are those of the
// snapshot, whatever is committed while it runs.
func TestVacuum_SettledRecord(t *testing.T) {
	skipIfInMemory(t, "the index format stamp is written and the database reopened")
	otherVersion := func(ahead uint32) func(*testing.T, *fixture, *collection) {
		return func(t *testing.T, fx *fixture, c *collection) {
			legacyIndexBy(t, c, "sparse", thisBuildTx)
			rawPut(t, c.db, formatSettledKey, anyenc.MustParseJson(
				fmt.Sprintf(`{"v":%d,"sc":%d}`, indexFormatVersion+1, schemaCookie(t, fx)+ahead)).MarshalTo(nil))
		}
	}
	for name, tt := range map[string]struct {
		prepare func(t *testing.T, fx *fixture, c *collection)
		walks   bool
	}{
		"settled": {func(t *testing.T, fx *fixture, c *collection) {
			legacyIndexBy(t, c, "sparse", thisBuildTx)
		}, false},
		"of another cookie": {func(t *testing.T, fx *fixture, c *collection) {
			legacyIndex(t, c, "sparse")
		}, true},
		"of another version":                        {otherVersion(0), true},
		"of another version, at the cookie to come": {otherVersion(1), true},
	} {
		for _, into := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, into another file %v", name, into), func(t *testing.T) {
				dir := legacyFixture(t)
				fx := newFixturePath(t, dir)
				c, err := fx.OpenCollection(ctx, "test")
				require.NoError(t, err)
				tt.prepare(t, fx, c.(*collection))
				format, cookie, _ := readSettled(t, fx.DB.(*db))

				if into {
					dir = t.TempDir()
					path := filepath.Join(dir, "any-store-test.db")
					want := schemaCookie(t, fx) + 1
					atOutputStage(t, path, "journal-opened", func() {
						_, err := fx.CreateCollection(ctx, "later") // moves the cookie, and the record
						require.NoError(t, err)
					})
					require.NoError(t, fx.VacuumInto(ctx, path))
					raw, err := btree.Open(path, fx.DB.(*db).btreeDB.BackupDestinationOptions())
					require.NoError(t, err)
					require.Equal(t, want, raw.LocalSchemaCookie())
					require.NoError(t, raw.Close())
				} else {
					require.NoError(t, fx.Vacuum(ctx))
					if tt.walks {
						gotFormat, gotCookie, _ := readSettled(t, fx.DB.(*db))
						require.Equal(t, [2]int{format, int(cookie)}, [2]int{gotFormat, int(gotCookie)})
					} else {
						assertSettled(t, fx)
					}
				}
				require.NoError(t, fx.Close())
				fx = newFixturePath(t, dir)
				c, err = fx.OpenCollection(ctx, "test")
				require.NoError(t, err)
				if tt.walks {
					assertRebuilt(t, c, "sparse")
				} else {
					assertUntouched(t, c, "sparse")
				}
				assertSettled(t, fx)
			})
		}
	}
}

// The catalog's root is not looked up again, by no open handle of any process: a
// database that has it elsewhere, which none is made with, is refused. So is one that
// has none.
func TestVacuum_SystemRootMoved(t *testing.T) {
	skipIfInMemory(t, "a file made without the package")
	dir := t.TempDir()
	path := filepath.Join(dir, "any-store-test.db")
	raw, err := btree.Open(path, btree.Options{Checksum: true})
	require.NoError(t, err)
	tx, err := raw.BeginWrite()
	require.NoError(t, err)
	_, err = tx.CreateNamespace("before it")
	require.NoError(t, err)
	require.ErrorIs(t, checkSystemRoot(&tx.ReadTx), ErrCorrupt)
	_, err = tx.CreateNamespace(systemNamespace)
	require.NoError(t, err)
	require.NoError(t, tx.Commit())
	require.NoError(t, raw.Close())

	fx := newFixturePath(t, dir)
	c := padded(t, fx, "a", "b")
	before := schemaCookie(t, fx)
	require.ErrorIs(t, fx.Vacuum(ctx), ErrCorrupt)
	require.Equal(t, before, schemaCookie(t, fx))
	out := filepath.Join(dir, "copy.db")
	require.ErrorIs(t, fx.VacuumInto(ctx, out), ErrCorrupt)
	require.NoFileExists(t, out)
	insertID(ctx, t, c[1], "second")
	requireIDs(ctx, t, c[0], "first")
	require.NoError(t, fx.IntegrityCheck(ctx))
}

// A vacuum is a write to the sentinel: it leaves the marker, and a close that
// has checkpointed removes it. A vacuum that loses against Close is none.
func TestVacuum_Sentinel(t *testing.T) {
	skipIfInMemory(t, "the marker is a file")
	dir := t.TempDir()
	marker := filepath.Join(dir, "any-store-test.db.lock")
	open := func() *fixture {
		return newFixturePath(t, dir, &Config{Durability: DurabilityConfig{Sentinel: true}})
	}
	fx := open()
	c := padded(t, fx, "a", "b")
	require.NoError(t, fx.Flush(ctx, 0, FlushModeCheckpointTruncate))
	require.NoFileExists(t, marker, "setup: a flush removes it")
	polls := lastPoll(t, fx)
	require.FileExists(t, marker)
	requireIDs(ctx, t, c[1], "first")
	require.NoError(t, fx.Close())
	require.NoFileExists(t, marker)

	fx = open()
	stats, err := fx.Stats(ctx)
	require.NoError(t, err)
	require.False(t, stats.DirtyOnOpen)
	cookie := schemaCookie(t, fx)
	closed := make(chan error, 1)
	err = fx.Vacuum(&polledCtx{Context: ctx, nth: polls, at: func() {
		go func() { closed <- fx.Close() }()
		require.Eventually(t, fx.DB.(*db).closed.Load, 10*time.Second, time.Millisecond)
	}})
	require.ErrorIs(t, err, ErrDBIsClosed)
	require.NoError(t, <-closed)
	require.NoFileExists(t, marker)
	fx = open()
	require.Equal(t, cookie, schemaCookie(t, fx))
	require.NoError(t, fx.IntegrityCheck(ctx))
}
