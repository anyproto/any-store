package anystore

import (
	"context"
	"fmt"
	"testing"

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
