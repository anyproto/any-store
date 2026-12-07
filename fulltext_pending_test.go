package anystore

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"testing"

	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-store/v2/internal/btree"
)

// ftsPendingColl creates a collection with a full-text index on "body".
func ftsPendingColl(t *testing.T, fx *fixture, name string) *collection {
	t.Helper()
	coll, err := fx.CreateCollection(ctx, name)
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, IndexInfo{Kind: IndexKindFulltext, Fields: []string{"body"}}))
	return coll.(*collection)
}

func ftsDoc(id int, body string) *anyenc.Value {
	return anyenc.MustParseJson(fmt.Sprintf(`{"id":%d,"body":%q}`, id, body))
}

// ftsDF reads a term's stored document frequency, 0 for a term the
// vocabulary does not hold, in the transaction of c (ctx for none).
func ftsDF(t *testing.T, c context.Context, coll *collection, term string) int {
	t.Helper()
	fx := coll.loadFtsIndexes()[0]
	var df uint64
	require.NoError(t, coll.db.doReadTx(c, func(tx *btree.ReadTx) error {
		v, err := tx.Get(fx.nsVocab, []byte(term))
		if errors.Is(err, btree.ErrKeyNotFound) {
			return nil
		}
		df, _ = binary.Uvarint(v)
		return err
	}))
	return int(df)
}

func ftsCount(t *testing.T, c context.Context, coll Collection, search string) int {
	t.Helper()
	n, err := coll.Find(fmt.Sprintf(`{"$text":{"$search":%q}}`, search)).Count(c)
	require.NoError(t, err)
	return n
}

// failFtsVocab makes the flush fail as it reaches term's vocab entry, until
// the returned func is called.
func failFtsVocab(t *testing.T, term string) (injected error, stop func()) {
	injected = errors.New("injected vocab failure")
	testHookFtsFlushVocab = func(got string) error {
		if got == term {
			return injected
		}
		return nil
	}
	stop = func() { testHookFtsFlushVocab = nil }
	t.Cleanup(stop)
	return injected, stop
}

// A flush that fails part way inside an open transaction — the one a $text
// read runs, or the one before a savepoint — had written the vocab deltas of
// the terms before the failing one, and kept the whole buffer: the commit's
// flush applied those deltas a second time. The flush runs in a B-tree
// savepoint now, and the failed one leaves nothing behind.
func TestFtsFlush_PartialFailureIsUndone(t *testing.T) {
	// The vocab entries are written in term order: "alpha" is written,
	// "beta" fails.
	setup := func(t *testing.T) (*fixture, *collection) {
		fx := newFixture(t)
		coll := ftsPendingColl(t, fx, "docs")
		require.NoError(t, coll.Insert(ctx, ftsDoc(1, "alpha beta")))
		return fx, coll
	}

	t.Run("a $text read fails, the commit flushes once", func(t *testing.T) {
		fx, coll := setup(t)
		tx, err := fx.WriteTx(ctx)
		require.NoError(t, err)
		require.NoError(t, coll.Insert(tx.Context(), ftsDoc(2, "alpha beta gamma")))

		injected, stop := failFtsVocab(t, "beta")
		_, err = coll.Find(`{"$text":{"$search":"gamma"}}`).Count(tx.Context())
		require.ErrorIs(t, err, injected)
		stop()

		assert.Equal(t, 1, ftsDF(t, tx.Context(), coll, "alpha"), "the failed flush is undone")
		assert.Equal(t, 1, ftsCount(t, tx.Context(), coll, "gamma"), "the read flushes again")
		require.NoError(t, tx.Commit())
		assert.Equal(t, 2, ftsDF(t, ctx, coll, "alpha"))
		assert.Equal(t, 2, ftsDF(t, ctx, coll, "beta"))
		assert.Equal(t, 1, ftsDF(t, ctx, coll, "gamma"))
		assert.Equal(t, 2, ftsCount(t, ctx, coll, "alpha"))
	})

	t.Run("a delete's flush fails, the term stays in the vocabulary", func(t *testing.T) {
		fx, coll := setup(t)
		require.NoError(t, coll.Insert(ctx, ftsDoc(2, "alpha beta")))
		tx, err := fx.WriteTx(ctx)
		require.NoError(t, err)
		require.NoError(t, coll.DeleteId(tx.Context(), 2))

		injected, stop := failFtsVocab(t, "beta")
		_, err = coll.Find(`{"$text":{"$search":"alpha"}}`).Count(tx.Context())
		require.ErrorIs(t, err, injected)
		stop()

		require.NoError(t, tx.Commit())
		assert.Equal(t, 1, ftsDF(t, ctx, coll, "alpha"), "one delta, applied once")
		assert.Equal(t, 1, ftsCount(t, ctx, coll, "alpha"), "document 1 still holds the term")
	})

	t.Run("the flush before a savepoint fails", func(t *testing.T) {
		fx, coll := setup(t)
		tx, err := fx.WriteTx(ctx)
		require.NoError(t, err)
		require.NoError(t, coll.Insert(tx.Context(), ftsDoc(2, "alpha beta gamma")))

		injected, stop := failFtsVocab(t, "beta")
		_, err = fx.WriteTx(tx.Context())
		require.ErrorIs(t, err, injected)
		stop()

		require.NoError(t, tx.Commit())
		assert.Equal(t, 2, ftsDF(t, ctx, coll, "alpha"))
		assert.Equal(t, 2, ftsCount(t, ctx, coll, "beta"))
		assert.Equal(t, 1, ftsCount(t, ctx, coll, "gamma"))
	})

	t.Run("a rollback after the failed flush leaves the index as it was", func(t *testing.T) {
		fx, coll := setup(t)
		tx, err := fx.WriteTx(ctx)
		require.NoError(t, err)
		require.NoError(t, coll.Insert(tx.Context(), ftsDoc(2, "alpha beta gamma")))

		injected, _ := failFtsVocab(t, "beta")
		_, err = coll.Find(`{"$text":{"$search":"gamma"}}`).Count(tx.Context())
		require.ErrorIs(t, err, injected)
		require.NoError(t, tx.Rollback())

		assert.Equal(t, 1, ftsDF(t, ctx, coll, "alpha"))
		assert.Equal(t, 0, ftsCount(t, ctx, coll, "gamma"))
	})

	// The undo of a failed flush fails too: the B-tree may hold part of the
	// buffers, and nothing may flush them again.
	t.Run("a failed undo fails every later flush and the commit", func(t *testing.T) {
		fx, coll := setup(t)
		tx, err := fx.WriteTx(ctx)
		require.NoError(t, err)
		require.NoError(t, coll.Insert(tx.Context(), ftsDoc(2, "alpha beta gamma")))

		injected, stop := failFtsVocab(t, "beta")
		undoErr := errors.New("injected undo failure")
		testHookFtsFlushUndo = func() error { return undoErr }
		t.Cleanup(func() { testHookFtsFlushUndo = nil })
		_, err = coll.Find(`{"$text":{"$search":"gamma"}}`).Count(tx.Context())
		require.ErrorIs(t, err, injected)
		stop()
		testHookFtsFlushUndo = nil

		_, err = coll.Find(`{"$text":{"$search":"gamma"}}`).Count(tx.Context())
		require.ErrorIs(t, err, undoErr, "a later read's flush")
		require.ErrorIs(t, tx.Commit(), undoErr, "the commit's flush")

		assert.Equal(t, 1, ftsDF(t, ctx, coll, "alpha"), "the failed commit rolled back")
		require.NoError(t, coll.Insert(ctx, ftsDoc(3, "alpha")), "the next transaction starts clean")
		assert.Equal(t, 2, ftsDF(t, ctx, coll, "alpha"))
	})
}
