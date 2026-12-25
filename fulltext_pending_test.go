package anystore

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"math"
	"math/rand"
	"slices"
	"strings"
	"testing"
	"unsafe"

	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-store/v2/internal/btree"
	"github.com/anyproto/any-store/v2/query"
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
// vocabulary does not hold, in the transaction of c (ctx for none): from
// the full-text index that transaction has for the collection, and without
// flushing anything.
func ftsDF(t *testing.T, c context.Context, coll *collection, term string) int {
	t.Helper()
	var df uint64
	require.NoError(t, coll.db.doReadTx(c, func(tx *btree.ReadTx) error {
		s, err := coll.resolve(tx)
		if err != nil {
			return err
		}
		// An error, not a failed requirement: that would leave the
		// callback without releasing the read.
		if len(s.ftsIndexes) != 1 {
			return fmt.Errorf("ftsDF: the collection has %d full-text indexes", len(s.ftsIndexes))
		}
		v, err := tx.Get(s.ftsIndexes[0].nsVocab, []byte(term))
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

	for _, retry := range []string{"the commit", "a second read"} {
		t.Run("a $text read fails, "+retry+" flushes once", func(t *testing.T) {
			fx, coll := setup(t)
			tx, err := fx.WriteTx(ctx)
			require.NoError(t, err)
			require.NoError(t, coll.Insert(tx.Context(), ftsDoc(2, "alpha beta gamma")))

			injected, stop := failFtsVocab(t, "beta")
			_, err = coll.Find(`{"$text":{"$search":"gamma"}}`).Count(tx.Context())
			require.ErrorIs(t, err, injected)
			stop()

			assert.Equal(t, 1, ftsDF(t, tx.Context(), coll, "alpha"), "the failed flush is undone")
			assert.False(t, coll.loadFtsIndexes()[0].pending.empty(), "and the buffer kept")
			flushes := countFtsFlushes(t)
			if retry == "a second read" {
				assert.Equal(t, 1, ftsCount(t, tx.Context(), coll, "gamma"))
				assert.Equal(t, 1, *flushes, "the read flushed the buffer")
				assert.Equal(t, 2, ftsDF(t, tx.Context(), coll, "alpha"))
				require.NoError(t, tx.Commit())
				assert.Equal(t, 1, *flushes, "nothing was left for the commit")
			} else {
				require.NoError(t, tx.Commit())
				assert.Equal(t, 1, *flushes, "the commit flushed the buffer")
			}
			assert.Equal(t, 2, ftsDF(t, ctx, coll, "alpha"))
			assert.Equal(t, 2, ftsDF(t, ctx, coll, "beta"))
			assert.Equal(t, 1, ftsDF(t, ctx, coll, "gamma"))
			assert.Equal(t, 2, ftsCount(t, ctx, coll, "alpha"))
		})
	}

	// Two indexes are buffered, the first is written, the second fails:
	// the first one's writes are rolled back with the second's, so its
	// buffer must not have been cleared.
	t.Run("the flush of a second index fails", func(t *testing.T) {
		fx := newFixture(t)
		a, b := ftsPendingColl(t, fx, "a"), ftsPendingColl(t, fx, "b")
		require.NoError(t, a.Insert(ctx, ftsDoc(1, "alpha")))
		tx, err := fx.WriteTx(ctx)
		require.NoError(t, err)
		require.NoError(t, a.Insert(tx.Context(), ftsDoc(2, "alpha aonly")))
		require.NoError(t, b.Insert(tx.Context(), ftsDoc(1, "balpha bonly")))

		injected, stop := failFtsVocab(t, "bonly")
		_, err = a.Stats(tx.Context())
		require.ErrorIs(t, err, injected)
		stop()
		assert.Equal(t, 1, ftsDF(t, tx.Context(), a, "alpha"), "a's part of the flush is undone")
		assert.Equal(t, 0, ftsDF(t, tx.Context(), b, "balpha"), "b's part of the flush is undone")

		require.NoError(t, tx.Commit())
		assert.Equal(t, []int{1, 2}, ftsIDs(t, ctx, a, "alpha"))
		assert.Equal(t, []int{2}, ftsIDs(t, ctx, a, "aonly"))
		assert.Equal(t, 2, ftsDF(t, ctx, a, "alpha"))
		assert.Equal(t, 1, ftsDF(t, ctx, a, "aonly"))
		assert.Equal(t, []int{1}, ftsIDs(t, ctx, b, "bonly"))
		assert.Equal(t, 1, ftsDF(t, ctx, b, "balpha"))
		assert.Equal(t, 1, ftsDF(t, ctx, b, "bonly"))
	})

	// The flush as a $text plan is compiled, before any iterator moves:
	// the planner's statistics read the vocabulary.
	t.Run("the flush at plan time fails the call", func(t *testing.T) {
		fx, coll := setup(t)
		tx, err := fx.WriteTx(ctx)
		require.NoError(t, err)
		require.NoError(t, coll.Insert(tx.Context(), ftsDoc(2, "alpha beta gamma")))

		injected, stop := failFtsVocab(t, "beta")
		_, err = coll.Find(`{"$text":{"$search":"gamma"}}`).Explain(tx.Context())
		require.ErrorIs(t, err, injected, "Explain")
		_, err = coll.Find(`{"$text":{"$search":"gamma"}}`).Iter(tx.Context())
		require.ErrorIs(t, err, injected, "Iter, not stepped")
		// A shape whose plan prices a probe from the full-text statistics.
		probe := func(c context.Context) (Explain, error) {
			return coll.Find(`{"$text":{"$search":"alpha"},"id":{"$in":[1,2,3]}}`).Explain(c)
		}
		_, err = probe(tx.Context())
		require.ErrorIs(t, err, injected, "Explain of a plan that reads the statistics")
		stop()
		// The plan made over the buffered writes is the plan made after
		// them: the statistics it read were flushed first.
		buffered, err := probe(tx.Context())
		require.NoError(t, err)
		require.Contains(t, buffered.Plan, "FtsProbe", "setup: the probe was priced")
		require.NoError(t, tx.Commit())
		committed, err := probe(ctx)
		require.NoError(t, err)
		assert.Equal(t, committed.Plan, buffered.Plan)
		assert.Equal(t, 2, ftsDF(t, ctx, coll, "alpha"))
	})

	// A spill runs in no savepoint of its own: the write that filled the
	// buffer is rolled back when its spill fails, and that undoes what the
	// spill wrote and what the write buffered.
	t.Run("a spill inside a write fails", func(t *testing.T) {
		fx, coll := setup(t)
		lowerFtsSpillCap(t, 4)
		tx, err := fx.WriteTx(ctx)
		require.NoError(t, err)
		require.NoError(t, coll.Insert(tx.Context(), ftsDoc(2, "alpha kept")))
		p := &coll.loadFtsIndexes()[0].pending
		count := p.count

		injected, stop := failFtsVocab(t, "zeta")
		flushes := countFtsFlushes(t)
		err = coll.Insert(tx.Context(), ftsDoc(3, "alpha beta gamma zeta"))
		require.ErrorIs(t, err, injected)
		stop()
		assert.Equal(t, 2, *flushes, "setup: the buffer was spilled before the document, and the document's spill failed")
		assert.Equal(t, count, p.count, "what was buffered before the write is still buffered")
		assert.Empty(t, p.parked)
		assert.Equal(t, 1, ftsDF(t, tx.Context(), coll, "alpha"), "the spill's writes are undone")

		require.NoError(t, coll.Insert(tx.Context(), ftsDoc(4, "after")))
		require.NoError(t, tx.Commit())
		assert.Equal(t, []int{1, 2}, ftsIDs(t, ctx, coll, "alpha"))
		assert.Equal(t, 2, ftsDF(t, ctx, coll, "alpha"))
		assert.Equal(t, 1, ftsDF(t, ctx, coll, "beta"))
		assert.Equal(t, []int{}, ftsIDs(t, ctx, coll, "gamma"))
		assert.Equal(t, 0, ftsDF(t, ctx, coll, "zeta"))
		assert.Equal(t, []int{4}, ftsIDs(t, ctx, coll, "after"))
	})

	// The spill before a document fails, on a term of what the buffer
	// held before the write: the write fails before it buffers anything,
	// and the buffer is as the write found it.
	t.Run("the spill before a document fails", func(t *testing.T) {
		fx, coll := setup(t)
		lowerFtsSpillCap(t, 4)
		tx, err := fx.WriteTx(ctx)
		require.NoError(t, err)
		require.NoError(t, coll.Insert(tx.Context(), ftsDoc(2, "alpha kept")))
		p := &coll.loadFtsIndexes()[0].pending
		count := p.count

		injected, stop := failFtsVocab(t, "kept")
		// The op count of each buffer the flushes write: the spill after
		// the document would fail on "kept" too, with the document in it.
		var flushed []int
		testHookFtsFlush = func(fx *ftsIndex) { flushed = append(flushed, fx.pending.count) }
		t.Cleanup(func() { testHookFtsFlush = nil })
		err = coll.Insert(tx.Context(), ftsDoc(3, "alpha beta gamma zeta"))
		require.ErrorIs(t, err, injected)
		stop()
		assert.Equal(t, []int{count}, flushed, "setup: the one flush was the spill before the document, of what it found")
		assert.Equal(t, count, p.count, "the buffer is as the write found it")
		assert.Empty(t, p.parked)
		assert.Equal(t, 1, ftsDF(t, tx.Context(), coll, "alpha"), "the spill's writes are undone")
		assert.Equal(t, 0, ftsDF(t, tx.Context(), coll, "kept"))

		require.NoError(t, tx.Commit())
		assert.Equal(t, []int{1, 2}, ftsIDs(t, ctx, coll, "alpha"))
		assert.Equal(t, []int{2}, ftsIDs(t, ctx, coll, "kept"))
		assert.Equal(t, 2, ftsDF(t, ctx, coll, "alpha"))
		assert.Equal(t, 1, ftsDF(t, ctx, coll, "kept"))
		assert.Equal(t, 1, ftsDF(t, ctx, coll, "beta"))
		assert.Equal(t, []int{}, ftsIDs(t, ctx, coll, "zeta"))
	})

	// A panic out of the flush — a storage layer's, here the hook's — must
	// not leave the flush half written with the transaction usable.
	t.Run("a panic in the flush undoes it", func(t *testing.T) {
		fx, coll := setup(t)
		tx, err := fx.WriteTx(ctx)
		require.NoError(t, err)
		require.NoError(t, coll.Insert(tx.Context(), ftsDoc(2, "alpha beta gamma")))

		testHookFtsFlushVocab = func(term string) error {
			if term == "beta" {
				panic("injected flush panic")
			}
			return nil
		}
		t.Cleanup(func() { testHookFtsFlushVocab = nil })
		// The depth of the B-tree's savepoint stack: the next savepoint's id.
		bt := tx.btreeWriteTx()
		depth := func() int {
			id, err := bt.Savepoint()
			require.NoError(t, err)
			require.NoError(t, bt.ReleaseSavepoint(id))
			return id
		}
		before := depth()
		require.PanicsWithValue(t, "injected flush panic", func() { _, _ = coll.Stats(tx.Context()) })
		testHookFtsFlushVocab = nil

		assert.Equal(t, before, depth(), "the flush's savepoint is released after its undo")
		assert.Equal(t, 1, ftsDF(t, tx.Context(), coll, "alpha"), "the half-written flush is undone")
		require.NoError(t, tx.Commit())
		assert.Equal(t, 2, ftsDF(t, ctx, coll, "alpha"))
		assert.Equal(t, 2, ftsDF(t, ctx, coll, "beta"))
		assert.Equal(t, []int{2}, ftsIDs(t, ctx, coll, "gamma"))
	})

	// The flush returns an error or panics, and its undo panics or fails in
	// turn; or the flush succeeds, and the release of its savepoint panics,
	// with the buffers already at their next generation. The B-tree may
	// hold what the flush wrote and the buffers all of it — a commit would
	// write it a second time. The panic that goes on is the first one.
	for _, tc := range []struct{ flush, end string }{
		{"an error", "an undo that panics"},
		{"a panic", "an undo that panics"},
		{"a panic", "an undo that fails"},
		{"success", "a release that panics"},
	} {
		t.Run("a flush that ends in "+tc.flush+", then "+tc.end+", fails the commit", func(t *testing.T) {
			fx, coll := setup(t)
			tx, err := fx.WriteTx(ctx)
			require.NoError(t, err)
			require.NoError(t, coll.Insert(tx.Context(), ftsDoc(2, "alpha beta gamma")))

			t.Cleanup(func() {
				testHookFtsFlushVocab, testHookFtsFlushUndo, testHookFtsFlushRelease = nil, nil, nil
			})
			var want string
			switch tc.flush {
			case "an error":
				failFtsVocab(t, "beta")
			case "a panic":
				want = "injected flush panic"
				testHookFtsFlushVocab = func(term string) error {
					if term == "beta" {
						panic(want)
					}
					return nil
				}
			}
			switch tc.end {
			case "an undo that panics":
				if want == "" {
					want = "injected undo panic"
				}
				testHookFtsFlushUndo = func() error { panic("injected undo panic") }
			case "an undo that fails":
				testHookFtsFlushUndo = func() error { return errors.New("injected undo failure") }
			case "a release that panics":
				want = "injected release panic"
				testHookFtsFlushRelease = func() { panic(want) }
			}
			require.PanicsWithValue(t, want, func() { _, _ = coll.Stats(tx.Context()) })
			testHookFtsFlushVocab, testHookFtsFlushUndo, testHookFtsFlushRelease = nil, nil, nil
			assert.Equal(t, 2, ftsDF(t, tx.Context(), coll, "alpha"), "setup: the B-tree holds what the flush wrote")

			require.ErrorIs(t, tx.Commit(), errFtsFlushPanicked)
			assert.Equal(t, 1, ftsDF(t, ctx, coll, "alpha"), "nothing of the transaction is committed")
			_, err = coll.FindId(ctx, 2)
			require.ErrorIs(t, err, ErrDocNotFound)
		})
	}

	// A panic(nil) is recovered as nil under GODEBUG=panicnil=1: the
	// flush's guard must not take it for no panic. Called directly, as the
	// layers above recover by value too.
	t.Run("a nil panic in the flush undoes it", func(t *testing.T) {
		t.Setenv("GODEBUG", "panicnil=1")
		fx, coll := setup(t)
		tx, err := fx.WriteTx(ctx)
		require.NoError(t, err)
		require.NoError(t, coll.Insert(tx.Context(), ftsDoc(2, "alpha beta gamma")))

		testHookFtsFlushVocab = func(term string) error {
			if term == "beta" {
				panic(nil)
			}
			return nil
		}
		t.Cleanup(func() { testHookFtsFlushVocab = nil })
		panicked := true
		func() {
			defer func() { require.Nil(t, recover(), "setup: panicnil=1") }()
			_ = fx.DB.(*db).flushFtsPendingAtomic(tx.btreeWriteTx())
			panicked = false
		}()
		testHookFtsFlushVocab = nil
		require.True(t, panicked, "the panic goes on")

		assert.Equal(t, 1, ftsDF(t, tx.Context(), coll, "alpha"), "the half-written flush is undone")
		require.NoError(t, tx.Commit())
		assert.Equal(t, 2, ftsDF(t, ctx, coll, "alpha"))
		assert.Equal(t, []int{2}, ftsIDs(t, ctx, coll, "gamma"))
	})

	// The B-tree fails to roll a write's savepoint back: it may still hold
	// the flush the write ran, and the buffer is put back as before the
	// write. A commit would write the buffer a second time.
	t.Run("a failed savepoint rollback fails the commit", func(t *testing.T) {
		fx, coll := setup(t)
		tx, err := fx.WriteTx(ctx)
		require.NoError(t, err)
		require.NoError(t, coll.Insert(tx.Context(), ftsDoc(2, "alpha beta")))

		rollbackErr := errors.New("injected rollback failure")
		testHookRollbackToSavepoint = func() error { return rollbackErr }
		t.Cleanup(func() { testHookRollbackToSavepoint = nil })
		boom := errors.New("modifier failed")
		// The update's $text source flushes inside its savepoint.
		_, err = coll.Find(`{"$text":{"$search":"alpha"}}`).Update(tx.Context(), query.ModifyFunc(
			func(*anyenc.Arena, *anyenc.Value) (*anyenc.Value, bool, error) { return nil, false, boom }))
		require.ErrorIs(t, err, boom)
		testHookRollbackToSavepoint = nil

		require.ErrorIs(t, tx.Commit(), rollbackErr)
		assert.Equal(t, 1, ftsDF(t, ctx, coll, "alpha"), "nothing of the transaction is committed")
		require.NoError(t, coll.Insert(ctx, ftsDoc(3, "alpha")), "the next transaction starts clean")
		assert.Equal(t, 2, ftsDF(t, ctx, coll, "alpha"))
	})

	// The same when the write whose rollback fails is the transaction's
	// only one: nothing counts as modified, and the B-tree still holds the
	// documents the write stored before it failed, without their postings.
	// A rollback that panics is one that failed: the savepoint is gone
	// with the call that claimed it, and no second rollback can bring it
	// back.
	for _, failure := range []string{"an error", "a panic"} {
		t.Run("a savepoint rollback that ends in "+failure+" fails the commit of a transaction that modified nothing", func(t *testing.T) {
			fx, coll := setup(t)
			tx, err := fx.WriteTx(ctx)
			require.NoError(t, err)
			rollbackErr := errors.New("injected rollback failure")
			insert := func() error {
				return coll.Insert(tx.Context(), ftsDoc(2, "alpha beta"), ftsDoc(3, "alpha"), ftsDoc(1, "dup"))
			}
			t.Cleanup(func() { testHookRollbackToSavepoint = nil })
			if failure == "a panic" {
				testHookRollbackToSavepoint = func() error { panic("injected rollback panic") }
				rollbackErr = errSavepointRollbackPanicked
				require.PanicsWithValue(t, "injected rollback panic", func() { _ = insert() })
			} else {
				testHookRollbackToSavepoint = func() error { return rollbackErr }
				require.ErrorIs(t, insert(), ErrDocExists)
			}
			testHookRollbackToSavepoint = nil

			require.ErrorIs(t, tx.Commit(), rollbackErr)
			n, err := coll.Count(ctx)
			require.NoError(t, err)
			assert.Equal(t, 1, n, "nothing of the transaction is committed")
			_, err = coll.FindId(ctx, 2)
			require.ErrorIs(t, err, ErrDocNotFound)
			assert.Equal(t, 1, ftsDF(t, ctx, coll, "alpha"))
			assert.Empty(t, fx.DB.(*db).ftsDirty)
		})
	}

	// The rollback of a write's savepoint panics after the B-tree's
	// rollback, before the buffers are put back: they still hold what the
	// write buffered over the generation it found, and a commit would
	// write postings of documents the B-tree no longer has.
	t.Run("a panic between a savepoint's B-tree rollback and the buffers' fails the commit", func(t *testing.T) {
		fx, coll := setup(t)
		tx, err := fx.WriteTx(ctx)
		require.NoError(t, err)
		require.NoError(t, coll.Insert(tx.Context(), ftsDoc(4, "gamma")))
		t.Cleanup(func() { testHookSavepointRolledBack = nil })
		testHookSavepointRolledBack = func() { panic("injected panic after the rollback") }
		require.PanicsWithValue(t, "injected panic after the rollback", func() {
			_ = coll.Insert(tx.Context(), ftsDoc(2, "alpha beta"), ftsDoc(3, "alpha"), ftsDoc(1, "dup"))
		})
		testHookSavepointRolledBack = nil
		// Asked of the B-tree: the transaction refuses every operation now.
		n, err := tx.btreeReadTx().Count(coll.cur().ns)
		require.NoError(t, err)
		require.Equal(t, 2, n, "setup: the B-tree was rolled back")

		require.ErrorIs(t, tx.Commit(), errSavepointRollbackPanicked)
		assert.Equal(t, 1, ftsDF(t, ctx, coll, "alpha"), "nothing of the transaction is committed")
		n, err = coll.Count(ctx)
		require.NoError(t, err)
		assert.Equal(t, 1, n)
	})

	// The scope that buffered the transaction's only postings is rolled
	// back, and the index leaves the list: the transaction had full-text
	// state all the same, and a failed savepoint rollback after that, with
	// no full-text write in between, still dooms it.
	t.Run("a failed savepoint rollback after the list emptied fails the commit", func(t *testing.T) {
		fx, coll := setup(t)
		plain, err := fx.CreateCollection(ctx, "plain")
		require.NoError(t, err)
		require.NoError(t, plain.Insert(ctx, anyenc.MustParseJson(`{"id":1}`)))
		tx, err := fx.WriteTx(ctx)
		require.NoError(t, err)
		inner, err := fx.WriteTx(tx.Context())
		require.NoError(t, err)
		require.NoError(t, coll.Insert(inner.Context(), ftsDoc(2, "alpha")))
		require.NoError(t, inner.Rollback())
		require.Empty(t, fx.DB.(*db).ftsDirty, "setup: the rollback emptied the list")

		rollbackErr := errors.New("injected rollback failure")
		testHookRollbackToSavepoint = func() error { return rollbackErr }
		t.Cleanup(func() { testHookRollbackToSavepoint = nil })
		require.ErrorIs(t, plain.Insert(tx.Context(), anyenc.MustParseJson(`{"id":1}`)), ErrDocExists)
		testHookRollbackToSavepoint = nil

		_, err = coll.Find(`{"$text":{"$search":"alpha"}}`).Count(tx.Context())
		require.ErrorIs(t, err, rollbackErr, "a full-text read")
		require.ErrorIs(t, tx.Commit(), rollbackErr)
		assert.Equal(t, 1, ftsDF(t, ctx, coll, "alpha"))
	})

	// The flush of an update's $text source fails, its undo fails, and so
	// does the rollback of the update: the commit reports all of it.
	t.Run("a failed undo and a failed savepoint rollback fail the commit with both errors", func(t *testing.T) {
		fx, coll := setup(t)
		tx, err := fx.WriteTx(ctx)
		require.NoError(t, err)
		require.NoError(t, coll.Insert(tx.Context(), ftsDoc(2, "alpha beta gamma")))

		injected, stop := failFtsVocab(t, "beta")
		undoErr, rollbackErr := errors.New("injected undo failure"), errors.New("injected rollback failure")
		testHookFtsFlushUndo = func() error { return undoErr }
		testHookRollbackToSavepoint = func() error { return rollbackErr }
		t.Cleanup(func() { testHookFtsFlushUndo, testHookRollbackToSavepoint = nil, nil })
		_, err = coll.Find(`{"$text":{"$search":"alpha"}}`).Update(tx.Context(), `{"$set":{"x":1}}`)
		require.ErrorIs(t, err, injected)
		stop()
		testHookFtsFlushUndo, testHookRollbackToSavepoint = nil, nil

		err = tx.Commit()
		for _, want := range []error{injected, undoErr, rollbackErr} {
			assert.ErrorIs(t, err, want)
		}
		assert.Equal(t, 1, ftsDF(t, ctx, coll, "alpha"), "nothing of the transaction is committed")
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
		assert.Equal(t, 2, ftsDF(t, tx.Context(), coll, "alpha"), "setup: the B-tree holds the part the flush wrote")

		_, err = coll.Find(`{"$text":{"$search":"gamma"}}`).Count(tx.Context())
		require.ErrorIs(t, err, undoErr, "a later read's flush")
		require.ErrorIs(t, tx.Commit(), undoErr, "the commit's flush")

		_, err = coll.FindId(ctx, 2)
		require.ErrorIs(t, err, ErrDocNotFound, "the failed commit rolled back")
		stats, err := coll.Stats(ctx)
		require.NoError(t, err)
		assert.Equal(t, 1, stats.FtsIndexes[0].DocCount)
		assert.Equal(t, 1, ftsDF(t, ctx, coll, "alpha"), "the failed commit rolled back")
		require.NoError(t, coll.Insert(ctx, ftsDoc(3, "alpha")), "the next transaction starts clean")
		assert.Equal(t, 2, ftsDF(t, ctx, coll, "alpha"))
	})
}

// ftsIDs returns the ids of the documents a $text search finds, ascending.
func ftsIDs(t *testing.T, c context.Context, coll Collection, search string) []int {
	t.Helper()
	it, err := coll.Find(fmt.Sprintf(`{"$text":{"$search":%q}}`, search)).Iter(c)
	require.NoError(t, err)
	defer func() { _ = it.Close() }()
	ids := []int{}
	for it.Next() {
		d, err := it.Doc()
		require.NoError(t, err)
		ids = append(ids, d.Value().GetInt("id"))
	}
	require.NoError(t, it.Err())
	slices.Sort(ids)
	return ids
}

// countFtsFlushes counts the non-empty buffers written into the B-tree
// until the test ends.
func countFtsFlushes(t *testing.T) *int {
	n := new(int)
	testHookFtsFlush = func(*ftsIndex) { *n++ }
	t.Cleanup(func() { testHookFtsFlush = nil })
	return n
}

// lowerFtsSpillCap makes a buffer spill at n posting ops until the test ends.
func lowerFtsSpillCap(t *testing.T, n int) {
	ftsSpillCap = n
	t.Cleanup(func() { ftsSpillCap = ftsSpillPostings })
}

// A transaction that writes N documents one call at a time flushed the
// postings before the savepoint of every call. It flushes them once, at the
// commit.
func TestFtsPending_OneFlushPerTransaction(t *testing.T) {
	for _, n := range []int{1, 25, 250} {
		t.Run(fmt.Sprintf("%d upserts", n), func(t *testing.T) {
			fx := newFixture(t)
			coll := ftsPendingColl(t, fx, "docs")
			flushes := countFtsFlushes(t)

			tx, err := fx.WriteTx(ctx)
			require.NoError(t, err)
			for i := 0; i < n; i++ {
				require.NoError(t, coll.UpsertOne(tx.Context(), ftsDoc(i, fmt.Sprintf("shared word%d", i))))
			}
			assert.Equal(t, 0, *flushes, "nothing is flushed before the commit")
			require.NoError(t, tx.Commit())
			assert.Equal(t, 1, *flushes, "one flush, at the commit")
			t.Logf("%d upserts in one transaction: %d flushes", n, *flushes)

			assert.Equal(t, n, ftsCount(t, ctx, coll, "shared"))
			assert.Equal(t, n, ftsDF(t, ctx, coll, "shared"))
			assert.Equal(t, []int{n - 1}, ftsIDs(t, ctx, coll, fmt.Sprintf("word%d", n-1)))
		})
	}
}

// The postings a write buffered go with the rollback of its savepoint, and
// the ones buffered before it stay: the B-tree reverts the docmap and the
// IntDocID sequence the write advanced, and a later document that gets the
// same IntDocID must not inherit postings.
func TestFtsPending_SavepointRollback(t *testing.T) {
	pendingOf := func(coll *collection) *ftsPending { return &coll.loadFtsIndexes()[0].pending }

	t.Run("a failed write, then a document reusing its IntDocID", func(t *testing.T) {
		fx := newFixture(t)
		coll := ftsPendingColl(t, fx, "docs")
		flushes := countFtsFlushes(t)
		tx, err := fx.WriteTx(ctx)
		require.NoError(t, err)
		c := tx.Context()
		require.NoError(t, coll.Insert(c, ftsDoc(1, "alpha one")))
		// Document 2 is indexed, then the duplicate fails the call.
		err = coll.Insert(c, ftsDoc(2, "beta two alpha"), ftsDoc(1, "dup"))
		require.ErrorIs(t, err, ErrDocExists)
		assert.False(t, pendingOf(coll).empty(), "document 1 is still buffered")
		require.NoError(t, coll.Insert(c, ftsDoc(3, "gamma three")))
		assert.Equal(t, 0, *flushes)

		check := func(c context.Context) {
			assert.Equal(t, []int{1}, ftsIDs(t, c, coll, "alpha"))
			assert.Equal(t, []int{1}, ftsIDs(t, c, coll, "one"))
			assert.Equal(t, []int{}, ftsIDs(t, c, coll, "beta"))
			assert.Equal(t, []int{}, ftsIDs(t, c, coll, "two"))
			assert.Equal(t, []int{}, ftsIDs(t, c, coll, "dup"))
			assert.Equal(t, []int{3}, ftsIDs(t, c, coll, "gamma three"))
			assert.Equal(t, 1, ftsDF(t, c, coll, "alpha"))
			assert.Equal(t, 0, ftsDF(t, c, coll, "beta"))
		}
		check(c)
		require.NoError(t, tx.Commit())
		check(ctx)
	})

	// The op's savepoint opens over a non-empty buffer, and the $text
	// source of the write flushes it into the op's scope: the rollback
	// un-writes it from the B-tree, and it has to come back.
	t.Run("a $text-driven update fails after its flush", func(t *testing.T) {
		fx := newFixture(t)
		coll := ftsPendingColl(t, fx, "docs")
		tx, err := fx.WriteTx(ctx)
		require.NoError(t, err)
		c := tx.Context()
		require.NoError(t, coll.Insert(c, ftsDoc(1, "alpha one"), ftsDoc(2, "alpha two")))
		p := pendingOf(coll)
		count := p.count

		boom := errors.New("modifier failed")
		calls := 0
		_, err = coll.Find(`{"$text":{"$search":"alpha"}}`).Update(c, query.ModifyFunc(
			func(a *anyenc.Arena, v *anyenc.Value) (*anyenc.Value, bool, error) {
				if calls++; calls == 2 {
					return nil, false, boom
				}
				v.Set("body", a.NewString("omega"))
				return v, true, nil
			}))
		require.ErrorIs(t, err, boom)
		assert.Equal(t, 2, calls)
		assert.Equal(t, count, p.count, "the flushed generation is back")
		assert.Empty(t, p.parked)
		assert.Empty(t, p.marks)

		check := func(c context.Context) {
			assert.Equal(t, []int{1, 2}, ftsIDs(t, c, coll, "alpha"))
			assert.Equal(t, []int{}, ftsIDs(t, c, coll, "omega"))
			assert.Equal(t, 2, ftsDF(t, c, coll, "alpha"))
			assert.Equal(t, 0, ftsDF(t, c, coll, "omega"))
		}
		require.NoError(t, tx.Commit())
		check(ctx)
	})

	t.Run("$text-driven update and delete over a non-empty buffer", func(t *testing.T) {
		fx := newFixture(t)
		coll := ftsPendingColl(t, fx, "docs")
		tx, err := fx.WriteTx(ctx)
		require.NoError(t, err)
		c := tx.Context()
		require.NoError(t, coll.Insert(c, ftsDoc(1, "alpha one"), ftsDoc(2, "alpha two"), ftsDoc(3, "beta three")))
		res, err := coll.Find(`{"$text":{"$search":"one"}}`).Update(c, `{"$set":{"body":"omega one"}}`)
		require.NoError(t, err)
		assert.Equal(t, 1, res.Modified)
		p := pendingOf(coll)
		assert.Empty(t, p.parked, "the op's release drops the generation parked for it")
		assert.Empty(t, p.marks)
		res, err = coll.Find(`{"$text":{"$search":"two"}}`).Delete(c)
		require.NoError(t, err)
		assert.Equal(t, 1, res.Modified)
		assert.Empty(t, p.parked)

		check := func(c context.Context) {
			assert.Equal(t, []int{}, ftsIDs(t, c, coll, "alpha"))
			assert.Equal(t, []int{1}, ftsIDs(t, c, coll, "omega"))
			assert.Equal(t, []int{1}, ftsIDs(t, c, coll, "one"))
			assert.Equal(t, []int{}, ftsIDs(t, c, coll, "two"))
			assert.Equal(t, []int{3}, ftsIDs(t, c, coll, "beta"))
			assert.Equal(t, 0, ftsDF(t, c, coll, "alpha"))
			assert.Equal(t, 1, ftsDF(t, c, coll, "omega"))
		}
		check(c)
		require.NoError(t, tx.Commit())
		check(ctx)
	})

	// Savepoints handed out: the buffer is flushed before each, and writes
	// inside them are journaled under the marks of the writes' own scopes.
	for _, tc := range []struct {
		name string
		// end ends the inner and the outer savepoint.
		end  func(t *testing.T, outer, inner WriteTx)
		want map[string][]int
	}{
		{"the inner one rolled back", func(t *testing.T, outer, inner WriteTx) {
			require.NoError(t, inner.Rollback())
			require.NoError(t, outer.Commit())
		}, map[string][]int{"before": {1}, "outer": {2}, "inner": {}, "after": {4}, "all": {1, 2, 4}}},
		{"the outer one rolled back", func(t *testing.T, outer, inner WriteTx) {
			require.NoError(t, outer.Rollback())
		}, map[string][]int{"before": {1}, "outer": {}, "inner": {}, "after": {4}, "all": {1, 4}}},
		{"the inner one released, the outer one rolled back", func(t *testing.T, outer, inner WriteTx) {
			require.NoError(t, inner.Commit())
			require.NoError(t, outer.Rollback())
		}, map[string][]int{"before": {1}, "outer": {}, "inner": {}, "after": {4}, "all": {1, 4}}},
		{"both released", func(t *testing.T, outer, inner WriteTx) {
			require.NoError(t, inner.Commit())
			require.NoError(t, outer.Commit())
		}, map[string][]int{"before": {1}, "outer": {2}, "inner": {3}, "after": {4}, "all": {1, 2, 3, 4}}},
	} {
		for _, read := range []bool{false, true} {
			name := "nested savepoints: " + tc.name
			if read {
				// A $text read inside the inner savepoint flushes what was
				// buffered in it into its scope.
				name += ", after a $text read"
			}
			t.Run(name, func(t *testing.T) {
				fx := newFixture(t)
				coll := ftsPendingColl(t, fx, "docs")
				tx, err := fx.WriteTx(ctx)
				require.NoError(t, err)
				require.NoError(t, coll.Insert(tx.Context(), ftsDoc(1, "all before")))
				outer, err := fx.WriteTx(tx.Context())
				require.NoError(t, err)
				require.NoError(t, coll.Insert(outer.Context(), ftsDoc(2, "all outer")))
				inner, err := fx.WriteTx(outer.Context())
				require.NoError(t, err)
				require.NoError(t, coll.Insert(inner.Context(), ftsDoc(3, "all inner")))
				// A failed write inside the inner savepoint, over its buffer.
				require.ErrorIs(t, coll.Insert(inner.Context(), ftsDoc(9, "all ghost"), ftsDoc(3, "dup")), ErrDocExists)
				if read {
					assert.Equal(t, []int{1, 2, 3}, ftsIDs(t, inner.Context(), coll, "all"))
					require.NoError(t, coll.Insert(inner.Context(), ftsDoc(8, "ghost")))
					require.NoError(t, coll.DeleteId(inner.Context(), 8))
				}
				tc.end(t, outer, inner)
				require.NoError(t, coll.Insert(tx.Context(), ftsDoc(4, "all after")))

				check := func(c context.Context) {
					for search, ids := range tc.want {
						assert.Equal(t, ids, ftsIDs(t, c, coll, search), search)
						assert.Equal(t, len(ids), ftsDF(t, c, coll, search), search)
					}
					assert.Equal(t, []int{}, ftsIDs(t, c, coll, "ghost"))
				}
				check(tx.Context())
				require.NoError(t, tx.Commit())
				check(ctx)
			})
		}
	}
}

// When a flush parks the generation it wrote, and for how long (the rule
// is at ftsPending.flushed and savepointReleased).
func TestFtsPending_ParkedGenerations(t *testing.T) {
	type env struct {
		fx   *fixture
		a, b *collection
		tx   WriteTx
		pb   *ftsPending
	}
	// collection "a" holds two documents; "b" has one buffered in the
	// transaction, in the generation the savepoint of a's update opens over.
	setup := func(t *testing.T) *env {
		e := &env{fx: newFixture(t)}
		e.a, e.b = ftsPendingColl(t, e.fx, "a"), ftsPendingColl(t, e.fx, "b")
		require.NoError(t, e.a.Insert(ctx, ftsDoc(1, "one"), ftsDoc(2, "two")))
		var err error
		e.tx, err = e.fx.WriteTx(ctx)
		require.NoError(t, err)
		require.NoError(t, e.b.Insert(e.tx.Context(), ftsDoc(1, "kept before")))
		e.pb = &e.b.loadFtsIndexes()[0].pending
		return e
	}
	boom := errors.New("modifier failed")
	// update runs a's update over both documents: the modifier calls first
	// for the first, then fails (fail) or goes on for the second.
	update := func(e *env, fail bool, first func(c context.Context)) error {
		calls := 0
		_, err := e.a.Find(nil).Update(e.tx.Context(), query.ModifyFunc(
			func(ar *anyenc.Arena, v *anyenc.Value) (*anyenc.Value, bool, error) {
				if calls++; calls == 1 {
					first(e.tx.Context())
				} else if fail {
					return nil, false, boom
				}
				v.Set("body", ar.NewString("changed"))
				return v, true, nil
			}))
		return err
	}
	checkKept := func(t *testing.T, e *env) {
		t.Helper()
		assert.Contains(t, e.fx.DB.(*db).ftsDirty, e.b, "b stays listed for the commit's flush")
		require.NoError(t, e.tx.Commit())
		assert.Equal(t, []int{1}, ftsIDs(t, ctx, e.b, "kept"))
		assert.Equal(t, []int{1}, ftsIDs(t, ctx, e.b, "before"))
		assert.Equal(t, 1, ftsDF(t, ctx, e.b, "kept"))
		assert.Equal(t, []int{}, ftsIDs(t, ctx, e.b, "inside"))
		assert.Equal(t, 0, ftsDF(t, ctx, e.b, "inside"))
		assert.Equal(t, []int{}, ftsIDs(t, ctx, e.a, "changed"))
	}

	// The modifier's read flushes b's generation inside the scope of a's
	// update, whose savepoint found it non-empty; nothing touches b again.
	t.Run("a modifier's $text read, then the update fails", func(t *testing.T) {
		e := setup(t)
		count := e.pb.count
		err := update(e, true, func(c context.Context) {
			assert.Equal(t, []int{1}, ftsIDs(t, c, e.b, "kept"))
			require.Len(t, e.pb.parked, 1, "parked for the update's savepoint")
			assert.True(t, e.pb.empty())
		})
		require.ErrorIs(t, err, boom)
		assert.Empty(t, e.pb.parked)
		assert.Equal(t, count, e.pb.count, "the generation is live again")
		checkKept(t, e)
	})

	// The modifier's write to b runs in a savepoint nested in the update's
	// and releases: the generation parked by its spill must outlive that
	// release, for the update's rollback.
	t.Run("a modifier's spilling write, then the update fails", func(t *testing.T) {
		e := setup(t)
		lowerFtsSpillCap(t, 4)
		err := update(e, true, func(c context.Context) {
			require.NoError(t, e.b.Insert(c, ftsDoc(2, "inside w1 w2 w3 w4 w5 w6")))
			require.Len(t, e.pb.parked, 1, "the nested savepoint's release keeps it")
		})
		require.ErrorIs(t, err, boom)
		assert.Empty(t, e.pb.parked)
		checkKept(t, e)
	})

	t.Run("a modifier's flush, then the update succeeds", func(t *testing.T) {
		e := setup(t)
		err := update(e, false, func(c context.Context) {
			require.NoError(t, e.b.Insert(c, ftsDoc(2, "inside")))
			assert.Equal(t, []int{2}, ftsIDs(t, c, e.b, "inside"))
			require.Len(t, e.pb.parked, 1)
		})
		require.NoError(t, err)
		assert.Empty(t, e.pb.parked, "dropped with the last savepoint that held it")
		assert.Empty(t, e.pb.marks)
		require.NoError(t, e.tx.Commit())
		assert.Equal(t, []int{1}, ftsIDs(t, ctx, e.b, "kept"))
		assert.Equal(t, []int{2}, ftsIDs(t, ctx, e.b, "inside"))
		assert.Equal(t, []int{1, 2}, ftsIDs(t, ctx, e.a, "changed"))
	})

	// One write that spills many times over a non-empty buffer parks the
	// generation it found, and none of the ones it fills itself.
	t.Run("several spills inside one failing insert", func(t *testing.T) {
		fx := newFixture(t)
		coll := ftsPendingColl(t, fx, "docs")
		p := &coll.loadFtsIndexes()[0].pending
		const spillCap = 16
		lowerFtsSpillCap(t, spillCap)
		tx, err := fx.WriteTx(ctx)
		require.NoError(t, err)
		c := tx.Context()
		require.NoError(t, coll.Insert(c, ftsDoc(1, "kept before")))
		count := p.count

		flushes, maxParked, maxOps := 0, 0, 0
		testHookFtsFlush = func(fx *ftsIndex) {
			flushes++
			ops := fx.pending.count
			for _, g := range fx.pending.parked {
				ops += g.count
			}
			maxParked, maxOps = max(maxParked, len(fx.pending.parked)), max(maxOps, ops)
		}
		t.Cleanup(func() { testHookFtsFlush = nil })
		// 10 documents of 8 distinct terms: 80 posting ops, 5 times the cap.
		docs := make([]*anyenc.Value, 0, 11)
		for i := 0; i < 10; i++ {
			body := "ghost"
			for j := 0; j < 7; j++ {
				body += fmt.Sprintf(" g%dx%d", i, j)
			}
			docs = append(docs, ftsDoc(10+i, body))
		}
		docs = append(docs, ftsDoc(1, "dup"))
		require.ErrorIs(t, coll.Insert(c, docs...), ErrDocExists)
		assert.GreaterOrEqual(t, flushes, 4, "setup: the insert spilled several times")
		assert.Equal(t, 1, maxParked, "one generation parked")
		assert.Less(t, maxOps, 2*spillCap+8, "the peak is two caps and a document")
		assert.Empty(t, p.parked)
		assert.Equal(t, count, p.count)

		require.NoError(t, coll.Insert(c, ftsDoc(2, "after")))
		check := func(c context.Context) {
			assert.Equal(t, []int{1}, ftsIDs(t, c, coll, "kept"))
			assert.Equal(t, []int{2}, ftsIDs(t, c, coll, "after"))
			assert.Equal(t, []int{}, ftsIDs(t, c, coll, "ghost"))
			assert.Equal(t, []int{}, ftsIDs(t, c, coll, "g0x0"))
			assert.Equal(t, 0, ftsDF(t, c, coll, "ghost"))
			assert.Equal(t, 1, ftsDF(t, c, coll, "kept"))
		}
		check(c)
		require.NoError(t, tx.Commit())
		check(ctx)
	})

	// A document larger than the cap, written over a pinned generation:
	// the generation is spilled before the document, so what is parked is
	// what the write found, not that and the document.
	t.Run("a document over the cap is not parked with the generation it found", func(t *testing.T) {
		fx := newFixture(t)
		coll := ftsPendingColl(t, fx, "docs")
		p := &coll.loadFtsIndexes()[0].pending
		const spillCap, docTerms = 16, 40
		lowerFtsSpillCap(t, spillCap)
		big := func(id int) *anyenc.Value {
			body := "big"
			for j := 1; j < docTerms; j++ {
				body += fmt.Sprintf(" b%dx%d", id, j)
			}
			return ftsDoc(id, body)
		}
		tx, err := fx.WriteTx(ctx)
		require.NoError(t, err)
		c := tx.Context()
		require.NoError(t, coll.Insert(c, ftsDoc(1, "kept before")))

		maxParked, maxOps := 0, 0
		testHookFtsFlush = func(fx *ftsIndex) {
			parked := 0
			for _, g := range fx.pending.parked {
				parked += g.count
			}
			maxParked, maxOps = max(maxParked, parked), max(maxOps, parked+fx.pending.count)
		}
		t.Cleanup(func() { testHookFtsFlush = nil })
		require.ErrorIs(t, coll.Insert(c, big(2), big(3), ftsDoc(1, "dup")), ErrDocExists)
		assert.Equal(t, 2, maxParked, "the parked generation holds what the write found")
		assert.LessOrEqual(t, maxOps, 2+docTerms, "and the peak is that and one document")
		assert.Equal(t, 2, p.count)
		assert.Empty(t, p.parked)

		require.NoError(t, coll.Insert(c, big(4)))
		require.NoError(t, tx.Commit())
		assert.Equal(t, []int{1}, ftsIDs(t, ctx, coll, "kept"))
		assert.Equal(t, []int{4}, ftsIDs(t, ctx, coll, "big"))
		assert.Equal(t, 1, ftsDF(t, ctx, coll, "big"))
		assert.Equal(t, 0, ftsDF(t, ctx, coll, "b2x1"))
	})

	// The removals of a document are buffered as its postings are: a
	// delete, or an update to no text, of a document over the cap does not
	// park it with the generation the write found either.
	for _, op := range []string{"a delete", "an update to no text"} {
		t.Run(op+" over the cap is not parked with the generation it found", func(t *testing.T) {
			fx := newFixture(t)
			coll := ftsPendingColl(t, fx, "docs")
			p := &coll.loadFtsIndexes()[0].pending
			const spillCap, docTerms = 4, 12
			body := func(id int) string {
				words := make([]string, docTerms)
				for j := range words {
					words[j] = fmt.Sprintf("d%dx%d", id, j)
				}
				return strings.Join(words, " ")
			}
			require.NoError(t, coll.Insert(ctx, ftsDoc(1, body(1)), ftsDoc(2, body(2))))
			lowerFtsSpillCap(t, spillCap)
			tx, err := fx.WriteTx(ctx)
			require.NoError(t, err)
			c := tx.Context()
			require.NoError(t, coll.Insert(c, ftsDoc(3, "seed")))

			maxParked, maxOps := 0, 0
			testHookFtsFlush = func(fx *ftsIndex) {
				parked := 0
				for _, g := range fx.pending.parked {
					parked += g.count
				}
				maxParked, maxOps = max(maxParked, parked), max(maxOps, parked+fx.pending.count)
			}
			t.Cleanup(func() { testHookFtsFlush = nil })
			// By primary key: the plan reads no full-text statistics and
			// flushes nothing, and the write opens over the seed.
			q := coll.Find(`{"id":{"$in":[1,2]}}`)
			var res ModifyResult
			if op == "a delete" {
				res, err = q.Delete(c)
			} else {
				res, err = q.Update(c, `{"$set":{"body":""}}`)
			}
			require.NoError(t, err)
			require.Equal(t, 2, res.Modified)
			assert.Equal(t, 1, maxParked, "the parked generation holds what the write found")
			assert.LessOrEqual(t, maxOps, 2*spillCap+docTerms, "two caps and one document at most")
			assert.Empty(t, p.parked)

			require.NoError(t, tx.Commit())
			assert.Equal(t, []int{3}, ftsIDs(t, ctx, coll, "seed"))
			assert.Equal(t, []int{}, ftsIDs(t, ctx, coll, "d1x0"))
			assert.Equal(t, 0, ftsDF(t, ctx, coll, "d2x11"))
			stats, err := coll.Stats(ctx)
			require.NoError(t, err)
			assert.Equal(t, 1, stats.FtsIndexes[0].DocCount)
		})
	}

	// A savepoint that opened over an empty buffer parks nothing: all a
	// spill inside it writes was buffered inside it.
	t.Run("spills over an empty buffer park nothing", func(t *testing.T) {
		fx := newFixture(t)
		coll := ftsPendingColl(t, fx, "docs")
		lowerFtsSpillCap(t, 4)
		parked := 0
		testHookFtsFlush = func(fx *ftsIndex) { parked += len(fx.pending.parked) }
		t.Cleanup(func() { testHookFtsFlush = nil })
		tx, err := fx.WriteTx(ctx)
		require.NoError(t, err)
		sp, err := fx.WriteTx(tx.Context())
		require.NoError(t, err)
		require.NoError(t, coll.Insert(sp.Context(), ftsDoc(1, "a b c d e f g h i j")))
		// A write over an empty buffer that spills twice.
		require.ErrorIs(t, coll.Insert(sp.Context(),
			ftsDoc(2, "k l m n o p q r s t"), ftsDoc(3, "k l m n o p q r s t"), ftsDoc(1, "dup")), ErrDocExists)
		assert.Equal(t, 0, parked)
		// A write over a non-empty buffer of a generation begun inside the
		// savepoint handed out, which a flush before it did not empty: the
		// write's own savepoint parks it, for its own rollback.
		require.NoError(t, coll.Insert(sp.Context(), ftsDoc(4, "u")))
		require.ErrorIs(t, coll.Insert(sp.Context(),
			ftsDoc(5, "k l m n o p q r s t"), ftsDoc(6, "k l m n o p q r s t"), ftsDoc(1, "dup")), ErrDocExists)
		assert.Equal(t, 2, parked, "parked before the first document, seen by the spill after each")
		assert.Equal(t, []int{4}, ftsIDs(t, sp.Context(), coll, "u"))
		assert.Empty(t, coll.loadFtsIndexes()[0].pending.parked)
		require.NoError(t, sp.Rollback())
		require.NoError(t, coll.Insert(tx.Context(), ftsDoc(3, "z")))
		require.NoError(t, tx.Commit())
		assert.Equal(t, []int{}, ftsIDs(t, ctx, coll, "a"))
		assert.Equal(t, []int{}, ftsIDs(t, ctx, coll, "k"))
		assert.Equal(t, []int{3}, ftsIDs(t, ctx, coll, "z"))
	})
}

// The buffer is bounded in bytes as well as in ops, and its arena offsets
// cannot wrap.
func TestFtsPending_ByteBound(t *testing.T) {
	// A document that repeats one term adds one op and as many positions
	// as it has tokens: the op cap never sees it.
	t.Run("documents that repeat a term spill by bytes", func(t *testing.T) {
		fx := newFixture(t)
		coll := ftsPendingColl(t, fx, "docs")
		p := &coll.loadFtsIndexes()[0].pending
		const byteCap = 16 << 10
		ftsSpillBytesCap = byteCap
		t.Cleanup(func() { ftsSpillBytesCap = ftsSpillBytes })
		body := strings.Repeat("echo ", 1000) // 4 KB of positions
		flushes, maxBytes, maxOps := 0, 0, 0
		testHookFtsFlush = func(fx *ftsIndex) {
			flushes++
			maxBytes, maxOps = max(maxBytes, fx.pending.bytes), max(maxOps, fx.pending.count)
		}
		t.Cleanup(func() { testHookFtsFlush = nil })

		tx, err := fx.WriteTx(ctx)
		require.NoError(t, err)
		for i := 0; i < 40; i++ {
			require.NoError(t, coll.UpsertOne(tx.Context(), ftsDoc(i, body)))
			require.Less(t, p.bytes, byteCap, "the buffer is under the cap after every write")
		}
		assert.GreaterOrEqual(t, flushes, 8, "spilled, with 40 ops buffered at most")
		assert.Less(t, maxOps, 10)
		assert.Less(t, maxBytes, byteCap+len(body)+1024, "the peak is the cap and a document")
		require.NoError(t, tx.Commit())
		assert.Equal(t, 40, ftsCount(t, ctx, coll, "echo"))
		assert.Equal(t, 40, ftsDF(t, ctx, coll, "echo"))
		assert.Zero(t, p.bytes)
	})

	// A term's bytes are charged twice, to its chunk and to its vocab
	// entry, and an update's old terms as its new ones: the spill before a
	// document that could take a pinned generation past the byte cap counts
	// them so, or a document of long words is parked with the generation it
	// found. A word of 1,600 bytes over the seed fits the cap counted once,
	// and crosses it counted twice, as the buffer charges it.
	const byteCap, wordLen = 4 << 10, 1600
	word := func(c byte) string { return strings.Repeat(string(c), wordLen) }
	// What one document is charged at most, journaled: a posting op (with
	// one position and one field TF for an add), a new chunk and vocab
	// entry with their copies of the term, and the journal of both.
	most := func(add bool, term string) int {
		n := ftsOpBytes + ftsChunkBytes + ftsVocabBytes + 2*len(term) + ftsPostUndo + ftsVocabUndo
		if add {
			n += 8
		}
		return n
	}
	for _, op := range []string{"an insert", "an update from a long word to a short one"} {
		t.Run(op+" of long words over the byte cap is not parked with the generation it found", func(t *testing.T) {
			fx := newFixture(t)
			coll := ftsPendingColl(t, fx, "docs")
			p := &coll.loadFtsIndexes()[0].pending
			insert := op == "an insert"
			if !insert {
				require.NoError(t, coll.Insert(ctx, ftsDoc(2, word('a')), ftsDoc(3, word('b'))))
			}
			ftsSpillBytesCap = byteCap
			t.Cleanup(func() { ftsSpillBytesCap = ftsSpillBytes })
			tx, err := fx.WriteTx(ctx)
			require.NoError(t, err)
			c := tx.Context()
			require.NoError(t, coll.Insert(c, ftsDoc(1, "seed")))
			seed := p.bytes
			require.Less(t, seed+most(true, word('a'))-wordLen, byteCap, "setup: one copy of the word fits")
			require.GreaterOrEqual(t, seed+most(true, word('a')), byteCap, "setup: two cross the cap")

			maxParked, maxBytes := 0, 0
			testHookFtsFlush = func(fx *ftsIndex) {
				parked := 0
				for _, g := range fx.pending.parked {
					parked += g.bytes
				}
				maxParked, maxBytes = max(maxParked, parked), max(maxBytes, parked+fx.pending.bytes)
			}
			t.Cleanup(func() { testHookFtsFlush = nil })
			doc := most(true, word('a'))
			if insert {
				require.ErrorIs(t, coll.Insert(c, ftsDoc(2, word('a')), ftsDoc(3, word('b')), ftsDoc(1, "dup")), ErrDocExists)
			} else {
				// By primary key: the plan flushes nothing, and the update
				// opens over the seed.
				res, err := coll.Find(`{"id":{"$in":[2,3]}}`).Update(c, `{"$set":{"body":"short"}}`)
				require.NoError(t, err)
				require.Equal(t, 2, res.Modified)
				doc = most(false, word('a')) + most(true, "short")
			}
			assert.Equal(t, seed, maxParked, "the parked generation holds what the write found")
			assert.LessOrEqual(t, maxBytes, 2*byteCap+doc, "two caps and one document at most")
			assert.Empty(t, p.parked)

			if insert {
				require.NoError(t, coll.Insert(c, ftsDoc(4, word('c'))))
			}
			require.NoError(t, tx.Commit())
			assert.Equal(t, []int{1}, ftsIDs(t, ctx, coll, "seed"))
			assert.Equal(t, []int{}, ftsIDs(t, ctx, coll, word('a')))
			assert.Equal(t, 0, ftsDF(t, ctx, coll, word('a')))
			if insert {
				assert.Equal(t, []int{4}, ftsIDs(t, ctx, coll, word('c')))
			} else {
				assert.Equal(t, []int{2, 3}, ftsIDs(t, ctx, coll, "short"))
			}
		})
	}

	t.Run("the estimate follows the buffer", func(t *testing.T) {
		fx := newFixture(t)
		coll := ftsPendingColl(t, fx, "docs")
		p := &coll.loadFtsIndexes()[0].pending
		tx, err := fx.WriteTx(ctx)
		require.NoError(t, err)
		require.NoError(t, coll.Insert(tx.Context(), ftsDoc(1, "alpha beta")))
		one := p.bytes
		assert.Positive(t, one)
		require.ErrorIs(t, coll.Insert(tx.Context(), ftsDoc(2, "gamma delta epsilon"), ftsDoc(1, "dup")), ErrDocExists)
		assert.Equal(t, one, p.bytes, "a failed write leaves the estimate as it found it")
		require.NoError(t, coll.Insert(tx.Context(), ftsDoc(3, "alpha beta")))
		// Two postings into the chunks and vocab entries of document 1:
		// an op and a position and a field TF each, and no journal.
		assert.Equal(t, one+2*(ftsOpBytes+8), p.bytes, "a released write's journal is not counted")
		assert.Equal(t, 1, ftsCount(t, tx.Context(), coll, "alpha")-1)
		assert.Zero(t, p.bytes, "a flush empties it")
		require.NoError(t, tx.Rollback())
	})

	// An arena is addressed with 32 bits: a document that would take an
	// offset past that spills the buffer first, and one that fits no arena
	// at all is refused.
	t.Run("the arenas never outgrow their offsets", func(t *testing.T) {
		fx := newFixture(t)
		coll := ftsPendingColl(t, fx, "docs")
		p := &coll.loadFtsIndexes()[0].pending
		ftsArenaMax = 100
		t.Cleanup(func() { ftsArenaMax = math.MaxUint32 })
		flushes := countFtsFlushes(t)
		tx, err := fx.WriteTx(ctx)
		require.NoError(t, err)
		c := tx.Context()
		require.NoError(t, coll.Insert(c, ftsDoc(1, strings.Repeat("echo ", 60))))
		assert.Equal(t, 0, *flushes)
		require.NoError(t, coll.Insert(c, ftsDoc(2, strings.Repeat("echo ", 60))))
		assert.Equal(t, 1, *flushes, "the second document did not fit")
		assert.Len(t, p.posArena, 60)
		// An update of a buffered document.
		require.NoError(t, coll.UpdateOne(c, ftsDoc(2, strings.Repeat("echo ", 50)+"tail")))
		assert.Equal(t, 2, *flushes)
		assert.LessOrEqual(t, len(p.posArena), 100)

		err = coll.Insert(c, ftsDoc(3, strings.Repeat("echo ", 150)))
		require.ErrorIs(t, err, errFtsDocTooLong)
		require.NoError(t, tx.Commit())
		assert.Equal(t, []int{1, 2}, ftsIDs(t, ctx, coll, "echo"))
		assert.Equal(t, []int{2}, ftsIDs(t, ctx, coll, "tail"))
		assert.Equal(t, 2, ftsDF(t, ctx, coll, "echo"))
	})

	// The merge scratch of a flush holds postings whose positions point
	// into the buffer's arena; a parked generation takes its arena along,
	// and the scratch must not keep it reachable.
	t.Run("a flush leaves no arena pointers in its scratch", func(t *testing.T) {
		fx := newFixture(t)
		coll := ftsPendingColl(t, fx, "docs")
		tx, err := fx.WriteTx(ctx)
		require.NoError(t, err)
		for i := 0; i < 20; i++ {
			require.NoError(t, coll.Insert(tx.Context(), ftsDoc(i, "echo echo echo")))
		}
		require.NoError(t, tx.Commit())
		idx := coll.loadFtsIndexes()[0]
		require.NotZero(t, cap(idx.mergeBuf), "setup: the flush merged")
		for _, posting := range idx.mergeBuf[:cap(idx.mergeBuf)] {
			require.Nil(t, posting.Positions)
			require.Nil(t, posting.FieldTF)
		}
	})
}

// The analyzer hands out terms as substrings of the whole normalized field.
// The buffer keeps a term for as long as the transaction buffers — in the
// chunk, in the vocab map, in the journal — and must keep its own copy, or
// every buffered document keeps its text alive, unseen by the size estimate.
func TestFtsPending_TermsAreOwned(t *testing.T) {
	fx := newFixture(t)
	coll := ftsPendingColl(t, fx, "docs")
	idx := coll.loadFtsIndexes()[0]
	p := &idx.pending
	tx, err := fx.WriteTx(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	c := tx.Context()
	// A document of a megabyte and three words; the second write is
	// journaled, and updates a vocab entry and creates others.
	pad := strings.Repeat(" ", 1<<20)
	require.NoError(t, coll.Insert(c, ftsDoc(1, "alpha"+pad+"beta")))
	require.NoError(t, coll.Insert(c, ftsDoc(2, "alpha"+pad+"gamma")))
	require.NoError(t, coll.UpdateOne(c, ftsDoc(1, "delta"+pad+"beta")))

	// A term is the buffer's own when it lies inside the key string of a
	// chunk, which is a few bytes longer than the term.
	owned := func(term string) bool {
		at := uintptr(unsafe.Pointer(unsafe.StringData(term)))
		for key := range p.chunks {
			base := uintptr(unsafe.Pointer(unsafe.StringData(key)))
			if at >= base && at+uintptr(len(term)) <= base+uintptr(len(key)) {
				return true
			}
		}
		return false
	}
	require.Len(t, p.chunks, 4)
	for key, pc := range p.chunks {
		assert.Less(t, len(key), 32)
		assert.True(t, owned(pc.term), "chunk term %q", pc.term)
	}
	require.Len(t, p.vocab, 4)
	for term := range p.vocab {
		assert.True(t, owned(term), "vocab key %q", term)
	}
	assert.Less(t, p.bytes, 8<<10, "the estimate, for comparison")

	// The journal of a write in progress.
	terms := 0
	idx.pending.savepointOpened(1 << 60)
	require.True(t, p.journaled())
	fields := "omega" + pad + "alpha"
	idx.vocabDeltaPending(idx.addPostingPending(fields[:5], 7, []uint32{0}, []uint32{1}), +1)
	idx.vocabDeltaPending(idx.removePostingPending(fields[len(fields)-5:], 1), -1)
	for _, u := range p.vocabLog {
		terms++
		assert.True(t, owned(u.term), "journal term %q", u.term)
	}
	assert.Equal(t, 2, terms)
	require.True(t, p.savepointRolledBack(1<<60))
}

// A removal from a chunk the buffer does not hold — a delete, in a fresh
// transaction, of a committed document — creates the chunk and a first,
// negative vocab delta: their terms are the buffer's own, and the
// journal's, a term too long for a one-byte key-length prefix included.
func TestFtsPending_FirstRemovalTermsAreOwned(t *testing.T) {
	fx := newFixture(t)
	coll := ftsPendingColl(t, fx, "docs")
	idx := coll.loadFtsIndexes()[0]
	p := &idx.pending
	long := strings.Repeat("l", 200)
	doc := ftsDoc(1, "remove"+strings.Repeat(" ", 1<<20)+long)
	require.NoError(t, coll.Insert(ctx, doc))
	tx, err := fx.WriteTx(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	require.NoError(t, coll.Insert(tx.Context(), ftsDoc(2, "seed")))

	// The delete as a write over the seed: journaled.
	p.savepointOpened(1 << 60)
	require.True(t, p.journaled())
	require.NoError(t, idx.deleteDoc(tx.btreeWriteTx(), item{val: doc}))

	owned := func(term string) bool {
		at := uintptr(unsafe.Pointer(unsafe.StringData(term)))
		for key := range p.chunks {
			base := uintptr(unsafe.Pointer(unsafe.StringData(key)))
			if at >= base && at+uintptr(len(term)) <= base+uintptr(len(key)) {
				return true
			}
		}
		return false
	}
	require.Greater(t, len(postingsKey(nil, long, 0))-8-len(long), 1, "setup: a key-length prefix of two bytes")
	require.Len(t, p.chunks, 3)
	for _, pc := range p.chunks {
		assert.True(t, owned(pc.term), "chunk term %q", pc.term)
	}
	assert.Equal(t, map[string]int64{"seed": 1, "remove": -1, long: -1}, p.vocab)
	for term := range p.vocab {
		assert.True(t, owned(term), "vocab key %q", term)
	}
	require.Len(t, p.vocabLog, 2)
	for _, u := range p.vocabLog {
		assert.False(t, u.had, "a first delta")
		assert.True(t, owned(u.term), "journal term %q", u.term)
	}
	require.True(t, p.savepointRolledBack(1<<60))
}

// A write nested in another — made by its modifier — over a buffer that
// already has a generation parked for the outer write would pin a second
// one: the buffer is flushed before the nested write's savepoint opens.
func TestFtsPending_NeverTwoParkedGenerations(t *testing.T) {
	for _, fail := range []bool{true, false} {
		name := "the outer update succeeds"
		if fail {
			name = "the outer update fails"
		}
		t.Run(name, func(t *testing.T) {
			fx := newFixture(t)
			a, b := ftsPendingColl(t, fx, "a"), ftsPendingColl(t, fx, "b")
			require.NoError(t, a.Insert(ctx, ftsDoc(1, "one")))
			pb := &b.loadFtsIndexes()[0].pending
			const spillCap = 16
			lowerFtsSpillCap(t, spillCap)
			tx, err := fx.WriteTx(ctx)
			require.NoError(t, err)
			c := tx.Context()
			// The generation a's update opens over.
			require.NoError(t, b.Insert(c, ftsDoc(1, "kept before")))

			// The last insert: 10 documents of 8 terms, 5 times the cap.
			docs := make([]*anyenc.Value, 0, 10)
			for i := 0; i < 10; i++ {
				body := "last"
				for j := 0; j < 7; j++ {
					body += fmt.Sprintf(" l%dx%d", i, j)
				}
				docs = append(docs, ftsDoc(100+i, body))
			}
			boom := errors.New("modifier failed")
			flushes, maxParked, maxOps := 0, 0, 0
			_, err = a.UpdateId(c, 1, query.ModifyFunc(
				func(ar *anyenc.Arena, v *anyenc.Value) (*anyenc.Value, bool, error) {
					// Parks the first generation for a's update.
					_, err := b.Stats(c)
					require.NoError(t, err)
					require.Len(t, pb.parked, 1)
					// A second generation, under the cap.
					require.NoError(t, b.Insert(c, ftsDoc(2, "second w1 w2 w3")))
					require.Len(t, pb.parked, 1)
					require.Positive(t, pb.count)

					testHookFtsFlush = func(fx *ftsIndex) {
						flushes++
						ops := fx.pending.count
						for _, g := range fx.pending.parked {
							ops += g.count
						}
						maxParked, maxOps = max(maxParked, len(fx.pending.parked)), max(maxOps, ops)
					}
					defer func() { testHookFtsFlush = nil }()
					require.NoError(t, b.Insert(c, docs...))
					// During the insert, not after it: its release would
					// drop a generation parked for it.
					assert.GreaterOrEqual(t, flushes, 5, "setup: the insert spilled several times")
					assert.Equal(t, 1, maxParked, "one generation parked at any time")
					assert.Less(t, maxOps, 2*spillCap+8, "two caps and a document at most")
					if fail {
						return nil, false, boom
					}
					v.Set("body", ar.NewString("changed"))
					return v, true, nil
				}))
			t.Cleanup(func() { testHookFtsFlush = nil })
			if fail {
				require.ErrorIs(t, err, boom)
			} else {
				require.NoError(t, err)
			}
			assert.Empty(t, pb.parked)
			assert.Empty(t, pb.marks)

			want := map[string][]int{"kept": {1}, "second": {2}, "last": {100, 101, 102, 103, 104, 105, 106, 107, 108, 109}, "l9x6": {109}}
			if fail {
				want = map[string][]int{"kept": {1}, "second": {}, "last": {}, "l9x6": {}}
			}
			check := func(c context.Context) {
				for search, ids := range want {
					assert.Equal(t, ids, ftsIDs(t, c, b, search), search)
					assert.Equal(t, len(ids), ftsDF(t, c, b, search), search)
				}
			}
			require.NoError(t, tx.Commit())
			check(ctx)
		})
	}
}

// A collection closed and opened again inside a write transaction must not
// get a second buffer for its index: a flush of one buffer alone — a spill —
// would write the later ops before the earlier ones they undo. The
// transaction pins the handle at its first use, so the Close() waits and
// the open returns the same handle.
func TestFtsPending_OneBufferAcrossCloseAndReopen(t *testing.T) {
	for _, tc := range []struct {
		name  string
		write func(t *testing.T, c context.Context, coll Collection)
		want  map[string][]string
	}{
		{"an update", func(t *testing.T, c context.Context, coll Collection) {
			require.NoError(t, coll.UpdateOne(c, anyenc.MustParseJson(`{"id":"a","body":"omega zeta"}`)))
		}, map[string][]string{"alpha": {}, "omega": {"a"}, "zeta": {"a"}}},
		{"a delete", func(t *testing.T, c context.Context, coll Collection) {
			require.NoError(t, coll.DeleteId(c, "a"))
		}, map[string][]string{"alpha": {}, "omega": {}, "zeta": {}}},
	} {
		t.Run(tc.name+" through the reopened handle, then a spill", func(t *testing.T) {
			fx := newFixture(t)
			first := ftsPendingColl(t, fx, "docs")
			lowerFtsSpillCap(t, 8)
			tx, err := fx.WriteTx(ctx)
			require.NoError(t, err)
			c := tx.Context()
			require.NoError(t, first.Insert(c, anyenc.MustParseJson(`{"id":"a","body":"alpha zeta"}`)))
			require.NoError(t, first.Close())
			second, err := fx.OpenCollection(c, "docs")
			require.NoError(t, err)
			require.Same(t, first, second.(*collection), "one handle, so one buffer")
			tc.write(t, c, second)
			// Past the cap: the buffer these go to spills.
			for i := 0; i < 6; i++ {
				require.NoError(t, second.Insert(c, anyenc.MustParseJson(fmt.Sprintf(`{"id":"f%d","body":"filler w%da w%db"}`, i, i, i))))
			}
			require.NoError(t, tx.Commit())

			coll, err := fx.OpenCollection(ctx, "docs")
			require.NoError(t, err)
			// The ids a search finds. Its iterator holds a reader of its
			// own, closed on a failed requirement too: the fixture's
			// Close waits for every reader.
			ids := func(search string) []string {
				it, err := coll.Find(fmt.Sprintf(`{"$text":{"$search":%q}}`, search)).Iter(ctx)
				require.NoError(t, err)
				defer func() { _ = it.Close() }()
				got := []string{}
				for it.Next() {
					d, err := it.Doc()
					require.NoError(t, err)
					got = append(got, d.Value().GetString("id"))
				}
				require.NoError(t, it.Err())
				return got
			}
			for search, want := range tc.want {
				assert.Equal(t, want, ids(search), "search %q", search)
				assert.Equal(t, len(want), ftsDF(t, ctx, coll.(*collection), search), "df of %q", search)
			}
			assert.Equal(t, 6, ftsCount(t, ctx, coll, "filler"))
		})
	}
}

// A collection first used inside a savepoint that is rolled back loses its
// pin with the rollback, so a Close() inside it evicts the handle and the
// next open makes another. Each such handle must leave the transaction's
// full-text list with the rollback that empties it.
func TestFtsPending_RolledBackFirstUsesLeaveNothingListed(t *testing.T) {
	fx := newFixture(t)
	dbi := fx.DB.(*db)
	ftsPendingColl(t, fx, "docs")
	other := ftsPendingColl(t, fx, "other")
	tx, err := fx.WriteTx(ctx)
	require.NoError(t, err)
	require.NoError(t, other.Insert(tx.Context(), ftsDoc(1, "kept")))
	for i := 0; i < 5; i++ {
		sp, err := fx.WriteTx(tx.Context())
		require.NoError(t, err)
		coll, err := fx.OpenCollection(sp.Context(), "docs")
		require.NoError(t, err)
		require.NoError(t, coll.Insert(sp.Context(), ftsDoc(i, "ghost")))
		require.NoError(t, coll.Close())
		require.NoError(t, sp.Rollback())
		// "other" was flushed before the savepoint opened and holds
		// nothing either.
		require.Empty(t, dbi.ftsDirty, "no collection is left with a buffer")
		assert.False(t, coll.(*collection).ftsDirty)
	}
	coll, err := fx.OpenCollection(tx.Context(), "docs")
	require.NoError(t, err)
	require.NoError(t, coll.Insert(tx.Context(), ftsDoc(7, "after")))
	require.NoError(t, tx.Commit())
	assert.Equal(t, []int{1}, ftsIDs(t, ctx, other, "kept"))
	assert.Equal(t, []int{7}, ftsIDs(t, ctx, coll, "after"))
	assert.Equal(t, []int{}, ftsIDs(t, ctx, coll, "ghost"))
	assert.Empty(t, dbi.ftsDirty)
}

// An index whose build fails inside a transaction is reachable from nothing
// but the list of the indexes the transaction buffered into; it leaves the
// list with the rollback of the failed call, and the list is emptied by a
// commit that wrote nothing.
func TestFtsPending_FailedBuildLeavesNoIndexListed(t *testing.T) {
	fx := newFixture(t)
	dbi := fx.DB.(*db)
	c, err := fx.CreateCollection(ctx, "docs")
	require.NoError(t, err)
	coll := c.(*collection)
	for i := 0; i < 20; i++ {
		require.NoError(t, coll.Insert(ctx, ftsDoc(i, "alpha beta")))
	}
	tx, err := fx.WriteTx(ctx)
	require.NoError(t, err)
	for i := 0; i < 3; i++ {
		err = coll.CreateIndex(tx.Context(),
			IndexInfo{Name: "ft1", Kind: IndexKindFulltext, Fields: []string{"body"}},
			IndexInfo{Name: "ft2", Kind: IndexKindFulltext, Fields: []string{"body"}})
		require.ErrorIs(t, err, ErrMultipleFulltextIndexes)
		assert.Empty(t, coll.ftsTouched, "the index of the failed build is not kept")
		assert.Empty(t, dbi.ftsDirty, "nor its collection")
		assert.False(t, coll.ftsDirty)
	}
	require.NoError(t, tx.Commit())

	// An index that keeps state across a rolled-back scope stays listed.
	require.NoError(t, coll.EnsureIndex(ctx, IndexInfo{Name: "ft", Kind: IndexKindFulltext, Fields: []string{"body"}}))
	tx, err = fx.WriteTx(ctx)
	require.NoError(t, err)
	require.NoError(t, coll.Insert(tx.Context(), ftsDoc(100, "gamma")))
	require.ErrorIs(t, coll.Insert(tx.Context(), ftsDoc(101, "delta"), ftsDoc(100, "dup")), ErrDocExists)
	assert.Len(t, coll.ftsTouched, 1)
	require.NoError(t, tx.Commit())
	assert.Equal(t, []int{100}, ftsIDs(t, ctx, coll, "gamma"))
	assert.Equal(t, []int{}, ftsIDs(t, ctx, coll, "delta"))
}

// The commit of a transaction that modified nothing drops what is listed —
// here an index listed with an empty buffer — under the write lock, rather
// than leaving it to the next writer's begin.
func TestFtsPending_UnmodifiedCommitEmptiesTheList(t *testing.T) {
	fx := newFixture(t)
	dbi := fx.DB.(*db)
	coll := ftsPendingColl(t, fx, "docs")
	idx := coll.loadFtsIndexes()[0]
	tx, err := fx.WriteTx(ctx)
	require.NoError(t, err)
	idx.markDirty()
	require.Len(t, dbi.ftsDirty, 1, "setup: the index is listed")
	require.True(t, idx.pending.empty(), "setup: with nothing buffered")
	require.NoError(t, tx.Commit())
	assert.Empty(t, dbi.ftsDirty)
	assert.Empty(t, coll.ftsTouched)
	assert.False(t, coll.ftsDirty)
	assert.False(t, idx.touched)
}

// A schema change flushes the buffers before its savepoint opens, as a
// savepoint handed out does, in a flush that is undone whole if it fails.
func TestFtsPending_SchemaChangeFlushesFirst(t *testing.T) {
	ftsInfo := IndexInfo{Kind: IndexKindFulltext, Fields: []string{"body"}}
	setup := func(t *testing.T) (*fixture, *collection, WriteTx, *ftsPending) {
		fx := newFixture(t)
		coll := ftsPendingColl(t, fx, "docs")
		other := ftsPendingColl(t, fx, "other")
		require.NoError(t, other.Insert(ctx, ftsDoc(1, "one")))
		_, err := fx.CreateCollection(ctx, "taken")
		require.NoError(t, err)
		tx, err := fx.WriteTx(ctx)
		require.NoError(t, err)
		require.NoError(t, coll.Insert(tx.Context(), ftsDoc(1, "kept before")))
		return fx, coll, tx, &coll.loadFtsIndexes()[0].pending
	}

	// The change fails and its savepoint is rolled back: the flush stays,
	// because it was written before the savepoint.
	for _, tc := range []struct {
		name string
		ddl  func(coll *collection, c context.Context) error
		want error
	}{
		{"Rename", func(coll *collection, c context.Context) error { return coll.Rename(c, "taken") }, ErrCollectionExists},
		{"CompactVectorIndex", func(coll *collection, c context.Context) error { return coll.CompactVectorIndex(c, "none") }, ErrIndexNotFound},
		{"DropIndex", func(coll *collection, c context.Context) error { return coll.DropIndex(c, "none") }, ErrIndexNotFound},
	} {
		t.Run("a failed "+tc.name+" leaves its flush in place", func(t *testing.T) {
			_, coll, tx, p := setup(t)
			flushes := countFtsFlushes(t)
			require.ErrorIs(t, tc.ddl(coll, tx.Context()), tc.want)
			assert.Equal(t, 1, *flushes, "the change flushed the buffer")
			assert.True(t, p.empty())
			assert.Empty(t, p.parked, "flushed outside the change's savepoint")
			assert.Equal(t, 1, ftsDF(t, tx.Context(), coll, "kept"), "and the flush outlived its rollback")
			require.NoError(t, tx.Commit())
			assert.Equal(t, 1, *flushes)
			assert.Equal(t, []int{1}, ftsIDs(t, ctx, coll, "kept"))
			assert.Equal(t, 1, ftsDF(t, ctx, coll, "kept"))
		})
	}

	for _, tc := range []struct {
		name string
		ddl  func(t *testing.T, fx *fixture, coll *collection, c context.Context)
	}{
		{"DropIndex", func(t *testing.T, fx *fixture, coll *collection, c context.Context) {
			require.NoError(t, coll.DropIndex(c, coll.loadFtsIndexes()[0].info.Name))
		}},
		{"Rename", func(t *testing.T, fx *fixture, coll *collection, c context.Context) {
			require.NoError(t, coll.Rename(c, "renamed"))
			require.NoError(t, coll.Insert(c, ftsDoc(7, "ghost")))
		}},
		{"Drop", func(t *testing.T, fx *fixture, coll *collection, c context.Context) {
			require.NoError(t, coll.Drop(c))
		}},
		{"CreateIndex", func(t *testing.T, fx *fixture, coll *collection, c context.Context) {
			require.NoError(t, coll.EnsureIndex(c, IndexInfo{Fields: []string{"n"}}))
			require.NoError(t, coll.Insert(c, ftsDoc(7, "ghost")))
		}},
	} {
		t.Run(tc.name+" in a savepoint that is rolled back", func(t *testing.T) {
			fx, coll, tx, p := setup(t)
			sp, err := fx.WriteTx(tx.Context())
			require.NoError(t, err)
			require.NoError(t, coll.Insert(sp.Context(), ftsDoc(2, "ghost inside")))
			tc.ddl(t, fx, coll, sp.Context())
			require.NoError(t, sp.Rollback())
			assert.True(t, p.empty())
			assert.Empty(t, p.parked)
			require.NoError(t, coll.Insert(tx.Context(), ftsDoc(3, "kept after")))
			require.NoError(t, tx.Commit())
			assert.Equal(t, []int{1, 3}, ftsIDs(t, ctx, coll, "kept"))
			assert.Equal(t, []int{}, ftsIDs(t, ctx, coll, "ghost"))
			assert.Equal(t, 2, ftsDF(t, ctx, coll, "kept"))
			assert.Equal(t, 0, ftsDF(t, ctx, coll, "ghost"))
		})

		// The change runs from a modifier, inside the scope of an update
		// whose savepoint found the buffer non-empty: its flush is parked,
		// on an index the change may then take out of the schema, and the
		// update's rollback brings both back.
		t.Run(tc.name+" from a modifier whose update fails", func(t *testing.T) {
			fx, coll, tx, p := setup(t)
			o, err := fx.OpenCollection(tx.Context(), "other")
			require.NoError(t, err)
			other := o.(*collection)
			boom := errors.New("modifier failed")
			_, err = other.UpdateId(tx.Context(), 1, query.ModifyFunc(
				func(a *anyenc.Arena, v *anyenc.Value) (*anyenc.Value, bool, error) {
					tc.ddl(t, fx, coll, tx.Context())
					return nil, false, boom
				}))
			require.ErrorIs(t, err, boom)
			assert.False(t, p.empty(), "the flushed generation is back")
			assert.Empty(t, p.parked)
			assert.Empty(t, p.marks)
			require.NoError(t, coll.Insert(tx.Context(), ftsDoc(3, "kept after")))
			require.NoError(t, tx.Commit())
			assert.Equal(t, []int{1, 3}, ftsIDs(t, ctx, coll, "kept"))
			assert.Equal(t, []int{}, ftsIDs(t, ctx, coll, "ghost"))
			assert.Equal(t, 2, ftsDF(t, ctx, coll, "kept"))
		})
	}

	// The shape of an index rewrite: drop and recreate inside one
	// transaction that also writes documents.
	t.Run("DropIndex and EnsureIndex between writes", func(t *testing.T) {
		_, coll, tx, _ := setup(t)
		c := tx.Context()
		require.NoError(t, coll.DropIndex(c, coll.loadFtsIndexes()[0].info.Name))
		require.NoError(t, coll.Insert(c, ftsDoc(2, "kept unindexed")))
		require.NoError(t, coll.EnsureIndex(c, ftsInfo))
		require.NoError(t, coll.Insert(c, ftsDoc(3, "kept after")))
		assert.Equal(t, []int{1, 2, 3}, ftsIDs(t, c, coll, "kept"))
		require.NoError(t, tx.Commit())
		assert.Equal(t, []int{1, 2, 3}, ftsIDs(t, ctx, coll, "kept"))
		assert.Equal(t, 3, ftsDF(t, ctx, coll, "kept"))
	})

	t.Run("a dropped collection's buffer is not flushed into its dropped trees", func(t *testing.T) {
		fx, coll, tx, p := setup(t)
		require.NoError(t, coll.Drop(tx.Context()))
		assert.True(t, p.empty())
		require.NoError(t, tx.Commit())
		assert.Empty(t, fx.DB.(*db).ftsDirty)
		assert.Empty(t, coll.ftsTouched)
		_, err := fx.OpenCollection(ctx, "docs")
		require.ErrorIs(t, err, ErrCollectionNotFound)
	})
}

// The journal's pre-images: a posting op finds, for its chunk and document,
// no buffered op, a buffered removal, or a buffered posting, and its undo
// puts exactly that back; the undo of an op that created a chunk or a vocab
// entry removes the key.
func TestFtsPending_UndoPreImages(t *testing.T) {
	type posting struct {
		pos, tf []uint32
		mask    uint64
	}
	type snapshot struct {
		adds  map[string]posting
		dels  map[string]bool
		vocab map[string]int64
		count int
	}
	snap := func(p *ftsPending) snapshot {
		s := snapshot{adds: map[string]posting{}, dels: map[string]bool{}, vocab: map[string]int64{}, count: p.count}
		for key, pc := range p.chunks {
			for id, a := range pc.adds {
				s.adds[fmt.Sprintf("%q/%d", key, id)] = posting{
					pos: slices.Clone(p.positions(a.pos)), tf: slices.Clone(p.fieldTFs(a.tf)), mask: a.mask}
			}
			for id := range pc.dels {
				s.dels[fmt.Sprintf("%q/%d", key, id)] = true
			}
			// A chunk with neither is still a key of the map.
			s.dels[fmt.Sprintf("%q", key)] = true
		}
		for term, d := range p.vocab {
			s.vocab[term] = d
		}
		return s
	}
	newIndex := func() *ftsIndex { return &ftsIndex{c: &collection{db: &db{}}} }
	add := func(fx *ftsIndex, term string, id uint64, pos ...uint32) {
		fx.addPostingPending(term, id, pos, []uint32{uint32(len(pos))})
		fx.vocabDeltaPending(term, +1)
	}
	remove := func(fx *ftsIndex, term string, id uint64) {
		fx.removePostingPending(term, id)
		fx.vocabDeltaPending(term, -1)
	}

	// before puts (t, 1) into each of the three states; under the mark, op
	// then replaces it.
	befores := map[string]func(fx *ftsIndex){
		"none": func(fx *ftsIndex) {},
		"del":  func(fx *ftsIndex) { remove(fx, "t", 1) },
		"add":  func(fx *ftsIndex) { add(fx, "t", 1, 3, 5) },
	}
	ops := map[string]func(fx *ftsIndex){
		"add":            func(fx *ftsIndex) { add(fx, "t", 1, 7, 8, 9) },
		"remove":         func(fx *ftsIndex) { remove(fx, "t", 1) },
		"remove and add": func(fx *ftsIndex) { remove(fx, "t", 1); add(fx, "t", 1, 2) },
		"add and remove": func(fx *ftsIndex) { add(fx, "t", 1, 2); remove(fx, "t", 1) },
		"add twice":      func(fx *ftsIndex) { add(fx, "t", 1, 2); add(fx, "t", 1, 4, 6) },
	}
	for bn, before := range befores {
		for on, op := range ops {
			t.Run(fmt.Sprintf("%s, then %s", bn, on), func(t *testing.T) {
				fx := newIndex()
				// Another posting, so the mark finds the buffer non-empty
				// and the ops under it are journaled.
				add(fx, "other", 2, 1)
				before(fx)
				want := snap(&fx.pending)
				arenas := []int{len(fx.pending.posArena), len(fx.pending.tfArena), fx.pending.bytes}
				fx.pending.savepointOpened(1)
				require.True(t, fx.pending.journaled())
				op(fx)
				// A chunk and a term the scope creates.
				add(fx, "fresh", 1<<40, 1)
				require.NotEqual(t, want, snap(&fx.pending))
				require.True(t, fx.pending.savepointRolledBack(1))
				assert.Equal(t, want, snap(&fx.pending))
				assert.Equal(t, arenas, []int{len(fx.pending.posArena), len(fx.pending.tfArena), fx.pending.bytes},
					"the arenas and the size estimate are cut back")
				assert.Empty(t, fx.pending.postLog)
				assert.Empty(t, fx.pending.vocabLog)
			})
		}
	}

	t.Run("nested rollbacks cut the maps and the arenas back to each mark", func(t *testing.T) {
		fx := newIndex()
		p := &fx.pending
		add(fx, "a", 1, 1)
		p.savepointOpened(1)
		add(fx, "b", 1, 2, 3)
		remove(fx, "c", 2)
		pos, tf, bytes := len(p.posArena), len(p.tfArena), p.bytes
		p.savepointOpened(2)
		add(fx, "d", 1, 4, 5, 6)
		require.True(t, p.savepointRolledBack(2))
		assert.Len(t, p.chunks, 3)
		assert.Equal(t, []int{pos, tf}, []int{len(p.posArena), len(p.tfArena)})
		assert.Equal(t, bytes, p.bytes+ftsPostUndo*0, "the estimate follows the undo")
		require.True(t, p.savepointRolledBack(1))
		assert.Len(t, p.chunks, 1, "the op before the first mark stays")
		assert.Len(t, p.vocab, 1)
		assert.Equal(t, []int{1, 1, 1}, []int{len(p.posArena), len(p.tfArena), p.count})
		assert.Empty(t, p.postLog)
		assert.False(t, p.empty())
	})

	// The chunks an undo takes out of the buffer are recycled without
	// their terms, and no more of them than a reset would keep.
	t.Run("an undo recycles its chunks bounded and without their terms", func(t *testing.T) {
		fx := newIndex()
		p := &fx.pending
		add(fx, "a", 1, 1)
		p.savepointOpened(1)
		for i := 0; i < ftsPendingShrink+500; i++ {
			add(fx, fmt.Sprintf("term%d", i), 1, 1)
		}
		require.True(t, p.savepointRolledBack(1))
		assert.Len(t, p.chunks, 1)
		assert.Len(t, p.free, ftsPendingShrink)
		for _, pc := range p.free {
			require.Empty(t, pc.term)
			require.Empty(t, pc.adds)
		}
		assert.Equal(t, ftsOpBytes+ftsChunkBytes+ftsVocabBytes+2*len("a")+8, p.bytes, "one op is left in the estimate")
	})

	// A Go map keeps the buckets of its largest size: after an undo of
	// many created keys the maps are small in length only, and the reset
	// that goes by their length would keep them.
	t.Run("maps that an undo emptied of many keys are dropped", func(t *testing.T) {
		fx := newIndex()
		p := &fx.pending
		add(fx, "a", 1, 1)
		p.savepointOpened(1)
		for i := 0; i < ftsPendingShrink+500; i++ {
			add(fx, fmt.Sprintf("term%d", i), 1, 1)
		}
		require.True(t, p.savepointRolledBack(1))
		require.Len(t, p.chunks, 1)
		p.reset()
		assert.Nil(t, p.chunks, "dropped, not cleared")
		assert.Nil(t, p.vocab)
		assert.Len(t, p.free, 0)

		// A buffer that stayed small keeps its maps and its chunks.
		add(fx, "a", 1, 1)
		p.reset()
		assert.NotNil(t, p.chunks)
		assert.Len(t, p.free, 1)
	})

	// A chunk taken from the recycler must not stay reachable from the
	// recycler's backing array: it may go away with a parked generation.
	t.Run("the recycler forgets the chunks it hands out", func(t *testing.T) {
		fx := newIndex()
		p := &fx.pending
		add(fx, "a", 1, 1)
		add(fx, "b", 1, 1)
		p.reset()
		require.Len(t, p.free, 2)
		add(fx, "c", 1, 1) // takes one back
		p.savepointOpened(1)
		add(fx, "d", 1, 1) // and the other
		p.flushed()        // parks both
		require.Len(t, p.parked, 1)
		p.savepointReleased(1)
		require.Empty(t, p.parked)
		for _, pc := range p.free[:cap(p.free)] {
			require.Nil(t, pc)
		}
	})

	t.Run("a reset drops oversized mark storage and undo scratch", func(t *testing.T) {
		fx := newIndex()
		p := &fx.pending
		for i := 0; i < ftsPendingShrink+1; i++ {
			p.savepointOpened(uint64(i + 1))
		}
		add(fx, "a", 1, 1)
		p.savepointOpened(1 << 40)
		add(fx, strings.Repeat("x", 64<<10), 1, 1)
		require.True(t, p.savepointRolledBack(1<<40))
		require.Greater(t, cap(p.keyBuf), 64<<10)
		p.resetAll()
		assert.Zero(t, cap(p.marks))
		assert.Zero(t, cap(p.keyBuf))

		// Small ones are kept.
		p.savepointOpened(1)
		p.resetAll()
		assert.NotZero(t, cap(p.marks))
	})

	// The same through a flush that parks the generation and a rollback
	// that brings it back: the record of the maps' largest size goes with
	// the maps both ways.
	t.Run("the maps' high-water size follows a parked generation back", func(t *testing.T) {
		fx := newIndex()
		p := &fx.pending
		add(fx, "a", 1, 1)
		p.savepointOpened(1)
		for i := 0; i < ftsPendingShrink+500; i++ {
			add(fx, fmt.Sprintf("term%d", i), 1, 1)
		}
		p.flushed() // a spill inside the write: parked
		require.Len(t, p.parked, 1)
		add(fx, "later", 2, 1)
		require.True(t, p.savepointRolledBack(1)) // the write fails
		require.Empty(t, p.parked)
		require.Len(t, p.chunks, 1, "the op before the write")
		p.flushed() // the commit's flush of the small buffer that is left
		assert.Nil(t, p.chunks, "the maps that held the write are dropped")
		assert.Nil(t, p.vocab)
	})

	t.Run("a mark over an empty buffer journals nothing and resets", func(t *testing.T) {
		fx := newIndex()
		fx.pending.savepointOpened(1)
		add(fx, "a", 1, 1)
		assert.False(t, fx.pending.journaled())
		assert.Empty(t, fx.pending.postLog)
		require.True(t, fx.pending.savepointRolledBack(1))
		assert.True(t, fx.pending.empty())
		assert.Equal(t, 0, fx.pending.count)
	})

	t.Run("a release hands the journal to the enclosing savepoint", func(t *testing.T) {
		fx := newIndex()
		add(fx, "a", 1, 1)
		want := snap(&fx.pending)
		fx.pending.savepointOpened(1)
		add(fx, "b", 1, 2)
		fx.pending.savepointOpened(2)
		add(fx, "c", 1, 3)
		remove(fx, "a", 1)
		fx.pending.savepointReleased(2)
		assert.NotEmpty(t, fx.pending.postLog)
		require.True(t, fx.pending.savepointRolledBack(1))
		assert.Equal(t, want, snap(&fx.pending))

		fx.pending.savepointOpened(3)
		add(fx, "d", 1, 4)
		fx.pending.savepointReleased(3)
		assert.Empty(t, fx.pending.postLog, "no savepoint left: the journal is dropped")
		assert.Empty(t, fx.pending.marks)
	})
}

// ftsDiffWords is the vocabulary of the differential test: few words, so
// the documents share chunks and vocab entries.
var ftsDiffWords = []string{"apple", "birch", "cedar", "delta", "ember", "fjord", "grove", "heron", "ivory", "jetty"}

func ftsDiffBody(r *rand.Rand) string {
	n := 1 + r.Intn(6)
	words := make([]string, n)
	for i := range words {
		words[i] = ftsDiffWords[r.Intn(len(ftsDiffWords))]
	}
	return strings.Join(words, " ")
}

// ftsDiffMatch are the ids of the model's documents holding the phrase.
func ftsDiffMatch(model map[int]string, phrase ...string) []int {
	ids := []int{}
	for id, body := range model {
		words := strings.Fields(body)
		for i := 0; i+len(phrase) <= len(words); i++ {
			if slices.Equal(words[i:i+len(phrase)], phrase) {
				ids = append(ids, id)
				break
			}
		}
	}
	slices.Sort(ids)
	return ids
}

// ftsDiffScores are the scores of a search by document id.
func ftsDiffScores(t *testing.T, coll Collection, search string) map[int]float64 {
	it, err := coll.Find(fmt.Sprintf(`{"$text":{"$search":%q}}`, search)).Iter(ctx)
	require.NoError(t, err)
	defer func() { _ = it.Close() }()
	scores := map[int]float64{}
	for it.Next() {
		d, err := it.Doc()
		require.NoError(t, err)
		scores[d.Value().GetInt("id")] = it.Score()
	}
	require.NoError(t, it.Err())
	return scores
}

// Random transactions — inserts, upserts, updates, deletes, writes that
// fail part way, $text-driven writes, updates whose modifier writes to and
// reads a second collection, savepoints released and rolled back, index
// rebuilds, reads inside the transaction, with and without a low spill
// cap — against a model of the documents that survive. After every
// transaction the indexes must find exactly the model's documents for
// every word, with the model's document frequencies; at the end their
// scores must equal those of a database that was given the surviving
// documents one per transaction.
func TestFtsPending_Differential(t *testing.T) {
	seeds := 24
	if testing.Short() {
		seeds = 6
	}
	// The model: the bodies by id, of the collection "docs" and of "side".
	type state [2]map[int]string
	clone := func(m state) state { return state{maps.Clone(m[0]), maps.Clone(m[1])} }
	search := func(w string) string { return fmt.Sprintf(`{"$text":{"$search":%q}}`, w) }
	for seed := 1; seed <= seeds; seed++ {
		t.Run(fmt.Sprintf("seed %d", seed), func(t *testing.T) {
			r := rand.New(rand.NewSource(int64(seed)))
			if seed%3 != 0 {
				lowerFtsSpillCap(t, 3+r.Intn(12))
			}
			word := func() string { return ftsDiffWords[r.Intn(len(ftsDiffWords))] }
			fx := newFixture(t)
			colls := [2]*collection{ftsPendingColl(t, fx, "docs"), ftsPendingColl(t, fx, "side")}
			coll := colls[0]
			model := state{{}, {}}
			nextID := 0
			var trace []string
			logf := func(format string, args ...any) { trace = append(trace, fmt.Sprintf(format, args...)) }
			defer func() {
				if t.Failed() {
					t.Logf("trace:\n%s", strings.Join(trace, "\n"))
				}
			}()

			verify := func(c context.Context, full bool) {
				t.Helper()
				for i, coll := range colls {
					for _, w := range ftsDiffWords {
						if !full && r.Intn(3) != 0 {
							continue
						}
						want := ftsDiffMatch(model[i], w)
						require.Equal(t, want, ftsIDs(t, c, coll, w), "search %q in %d", w, i)
						require.Equal(t, len(want), ftsDF(t, c, coll, w), "df of %q in %d", w, i)
					}
					a, b := word(), word()
					require.Equal(t, ftsDiffMatch(model[i], a, b), ftsIDs(t, c, coll, `"`+a+` `+b+`"`), "phrase %q %q in %d", a, b, i)
					stats, err := coll.Stats(c)
					require.NoError(t, err)
					require.Len(t, stats.FtsIndexes, 1)
					require.Equal(t, len(model[i]), stats.FtsIndexes[0].DocCount)
					tokens := 0
					for _, body := range model[i] {
						tokens += len(strings.Fields(body))
					}
					require.Equal(t, tokens, stats.FtsIndexes[0].TotalTokens)
				}
			}
			sortedIDs := func(m map[int]string) []int {
				ids := make([]int, 0, len(m))
				for id := range m {
					ids = append(ids, id)
				}
				slices.Sort(ids)
				return ids
			}
			existing := func() (int, bool) {
				if len(model[0]) == 0 {
					return 0, false
				}
				ids := sortedIDs(model[0])
				return ids[r.Intn(len(ids))], true
			}
			// update runs a write over the documents filter selects, in
			// ascending id order — match is their ids: each gets body,
			// after the modifier ran each for its document; the write
			// fails at a random document, or not. A failed write changes
			// nothing, in either collection.
			update := func(c context.Context, filter any, match []int, body string, each func(c context.Context)) {
				failAt := -1
				if len(match) > 0 && r.Intn(2) == 0 {
					failAt = r.Intn(len(match))
				}
				logf("  %d documents to %q, failing at %d", len(match), body, failAt)
				before := clone(model)
				boom, calls := errors.New("modifier failed"), 0
				_, err := coll.Find(filter).Update(c, query.ModifyFunc(
					func(a *anyenc.Arena, v *anyenc.Value) (*anyenc.Value, bool, error) {
						if each != nil {
							each(c)
						}
						if calls++; calls-1 == failAt {
							return nil, false, boom
						}
						v.Set("body", a.NewString(body))
						return v, true, nil
					}))
				if failAt >= 0 {
					require.ErrorIs(t, err, boom)
					model = before
					return
				}
				require.NoError(t, err)
				for _, id := range match {
					model[0][id] = body
				}
			}

			type scope struct {
				tx   WriteTx
				snap state
			}
			for txN := 0; txN < 30; txN++ {
				tx, err := fx.WriteTx(ctx)
				require.NoError(t, err)
				logf("begin")
				scopes := []scope{{tx, clone(model)}}
				for op, ops := 0, 1+r.Intn(14); op < ops; op++ {
					c := scopes[len(scopes)-1].tx.Context()
					switch k := r.Intn(100); {
					case k < 18: // insert
						body := ftsDiffBody(r)
						logf("insert %d %q", nextID, body)
						require.NoError(t, coll.Insert(c, ftsDoc(nextID, body)))
						model[0][nextID] = body
						nextID++
					case k < 30: // upsert, new or existing
						id, body := r.Intn(nextID+1), ftsDiffBody(r)
						logf("upsert %d %q", id, body)
						require.NoError(t, coll.UpsertOne(c, ftsDoc(id, body)))
						model[0][id] = body
						nextID = max(nextID, id+1)
					case k < 38: // update
						if id, ok := existing(); ok {
							body := ftsDiffBody(r)
							logf("update %d %q", id, body)
							require.NoError(t, coll.UpdateOne(c, ftsDoc(id, body)))
							model[0][id] = body
						}
					case k < 46: // delete
						if id, ok := existing(); ok {
							logf("delete %d", id)
							require.NoError(t, coll.DeleteId(c, id))
							delete(model[0], id)
						}
					case k < 54: // an insert of several documents that fails on the last
						if id, ok := existing(); ok {
							n := 1 + r.Intn(4)
							docs := make([]*anyenc.Value, 0, n+1)
							for i := 0; i < n; i++ {
								docs = append(docs, ftsDoc(nextID+i, ftsDiffBody(r)))
							}
							docs = append(docs, ftsDoc(id, "dup"))
							logf("failing insert of %d", n)
							require.ErrorIs(t, coll.Insert(c, docs...), ErrDocExists)
						}
					case k < 60: // $text-driven update
						w := word()
						logf("update where %q", w)
						update(c, search(w), ftsDiffMatch(model[0], w), ftsDiffBody(r), nil)
					case k < 67: // update of every document: journaled, no flush
						logf("update all")
						update(c, nil, sortedIDs(model[0]), ftsDiffBody(r), nil)
					case k < 75: // update whose modifier writes to and reads "side"
						logf("update all, writing side")
						update(c, nil, sortedIDs(model[0]), ftsDiffBody(r), func(c context.Context) {
							switch r.Intn(4) {
							case 0:
								w := word()
								require.Equal(t, ftsDiffMatch(model[1], w), ftsIDs(t, c, colls[1], w))
							case 1:
								if ids := sortedIDs(model[1]); len(ids) > 0 {
									id := ids[r.Intn(len(ids))]
									require.NoError(t, colls[1].DeleteId(c, id))
									delete(model[1], id)
								}
							default:
								id, body := r.Intn(8), ftsDiffBody(r)
								require.NoError(t, colls[1].UpsertOne(c, ftsDoc(id, body)))
								model[1][id] = body
							}
						})
					case k < 79: // $text-driven delete
						w := word()
						logf("delete where %q", w)
						_, err := coll.Find(search(w)).Delete(c)
						require.NoError(t, err)
						for _, id := range ftsDiffMatch(model[0], w) {
							delete(model[0], id)
						}
					case k < 87: // savepoint
						if len(scopes) < 4 {
							logf("savepoint")
							sp, err := fx.WriteTx(c)
							require.NoError(t, err)
							scopes = append(scopes, scope{sp, clone(model)})
						}
					case k < 93: // end the innermost savepoint
						if n := len(scopes); n > 1 {
							sp := scopes[n-1]
							scopes = scopes[:n-1]
							if r.Intn(2) == 0 {
								logf("release")
								require.NoError(t, sp.tx.Commit())
							} else {
								logf("rollback to")
								require.NoError(t, sp.tx.Rollback())
								model = sp.snap
							}
						}
					case k < 96: // rebuild the index
						logf("rebuild")
						require.NoError(t, coll.DropIndex(c, "body"))
						require.NoError(t, coll.EnsureIndex(c, IndexInfo{Kind: IndexKindFulltext, Fields: []string{"body"}}))
					default: // read inside the transaction
						logf("verify")
						verify(c, false)
					}
				}
				if r.Intn(5) == 0 {
					logf("rollback")
					require.NoError(t, tx.Rollback())
					model = scopes[0].snap
				} else {
					logf("commit")
					require.NoError(t, tx.Commit())
				}
				verify(ctx, true)
			}

			ref := newFixture(t)
			for i, name := range []string{"docs", "side"} {
				refColl := ftsPendingColl(t, ref, name)
				for _, id := range sortedIDs(model[i]) {
					require.NoError(t, refColl.Insert(ctx, ftsDoc(id, model[i][id])))
				}
				for _, w := range ftsDiffWords {
					want, got := ftsDiffScores(t, refColl, w), ftsDiffScores(t, colls[i], w)
					require.Equal(t, len(want), len(got), "scores of %q in %s", w, name)
					for id, score := range want {
						require.InDelta(t, score, got[id], 1e-9, "score of %d for %q in %s", id, w, name)
					}
				}
			}
		})
	}
}

// ftsLazyPlans are the plans a $text iterator can run: the driver's search,
// and the probe of the rows another index yields — ranking them, or
// streaming them in that index's order with no sort above. chain is what
// the iterator chain of Explain must hold, and must not.
var ftsLazyPlans = []struct {
	name            string
	chain, notChain string
	query           func(coll Collection) Query
}{
	{"driver", "FtsSearch", "FtsProbe", func(coll Collection) Query {
		return coll.Find(`{"$text":{"$search":"quantum"}}`)
	}},
	{"probe, rank", "FtsProbe(rank)", "FtsSearch", func(coll Collection) Query {
		return coll.Find(`{"$text":{"$search":"quantum"},"n":{"$in":[2,3,4,5]}}`).
			IndexHint(IndexHint{IndexName: "n", Boost: ftsProbeBoost})
	}},
	{"probe, stream", "FtsProbe ", "Sort", func(coll Collection) Query {
		return coll.Find(`{"$text":{"$search":"quantum"},"n":{"$gte":2,"$lte":5}}`).Sort("n").
			IndexHint(IndexHint{IndexName: "n", Boost: ftsProbeBoost})
	}},
}

// ftsLazyColl is a collection with a full-text index on "body" and a range
// index on "n", holding three documents; n is the id.
func ftsLazyColl(t *testing.T, fx *fixture) *collection {
	coll := ftsPendingColl(t, fx, "articles")
	require.NoError(t, coll.EnsureIndex(ctx, IndexInfo{Name: "n", Fields: []string{"n"}}))
	require.NoError(t, coll.Insert(ctx, ftsLazyDoc(1, "classical mechanics"), ftsLazyDoc(2, "quantum field"), ftsLazyDoc(4, "quantum quantum theory")))
	return coll
}

func ftsLazyDoc(id int, body string) *anyenc.Value {
	return anyenc.MustParseJson(fmt.Sprintf(`{"id":%d,"n":%d,"body":%q}`, id, id, body))
}

type ftsHitScore struct {
	id    int
	score float64
}

// ftsLazyRest drains it into the rows it yields, in order, with scores.
func ftsLazyRest(t *testing.T, it Iterator, rows []ftsHitScore) []ftsHitScore {
	for it.Next() {
		d, err := it.Doc()
		require.NoError(t, err)
		rows = append(rows, ftsHitScore{d.Value().GetInt("id"), it.Score()})
	}
	return rows
}

// A $text iterator runs its search when it first moves, not when it is
// made. The buffer was flushed for it as it was made only: a document the
// transaction wrote in between had its counters in the B-tree and its
// postings in the buffer, and the search missed it (and scored the others
// with the new document count and the old document frequencies). The
// search and the probe flush as they start.
func TestFtsRead_LazyIterSeesLaterWrites(t *testing.T) {
	for _, p := range ftsLazyPlans {
		for _, cancelled := range []bool{false, true} {
			name := p.name
			if cancelled {
				// The context the iterator was made with is derived from
				// the transaction's and cancelled before the first Next:
				// the flush must not depend on it.
				name += ", its context cancelled"
			}
			t.Run(name, func(t *testing.T) {
				fx := newFixture(t)
				coll := ftsLazyColl(t, fx)
				ex, err := p.query(coll).Explain(ctx)
				require.NoError(t, err)
				// The chosen plan's iterator chain, not the candidates.
				_, chain, _ := strings.Cut(ex.Plan, "Iterator:")
				chain, _, _ = strings.Cut(chain, "\n")
				require.Contains(t, chain+" ", p.chain, "setup: the plan under test")
				require.NotContains(t, chain, p.notChain, "setup: the plan under test")

				wtx, err := fx.WriteTx(ctx)
				require.NoError(t, err)
				defer func() { _ = wtx.Rollback() }()
				iterCtx, cancel := context.WithCancel(wtx.Context())
				defer cancel()
				it, err := p.query(coll).Iter(iterCtx)
				require.NoError(t, err)
				defer func() { _ = it.Close() }()
				if cancelled {
					cancel()
				}

				// Written between Iter and the first Next: the corpus grows
				// from 3 documents to 7, the term's df from 2 to 4, and the
				// average length changes, so a search over the new postings
				// with the statistics of Iter's time would score differently.
				c := wtx.Context()
				require.NoError(t, coll.Insert(c, ftsLazyDoc(6, "a long text about something else entirely with many words")))
				require.NoError(t, coll.Insert(c, ftsLazyDoc(7, "unrelated")))
				require.NoError(t, coll.Insert(c, ftsLazyDoc(5, "quantum")))
				require.NoError(t, coll.Insert(c, ftsLazyDoc(3, "quantum entanglement")))
				pending := &coll.loadFtsIndexes()[0].pending
				require.False(t, pending.empty(), "setup: the last writes are buffered")

				// The first step flushes, whatever it goes on to return.
				var got []ftsHitScore
				if it.Next() {
					d, err := it.Doc()
					require.NoError(t, err)
					got = append(got, ftsHitScore{d.Value().GetInt("id"), it.Score()})
				}
				require.True(t, pending.empty(), "the first Next flushed")
				if cancelled && errors.Is(it.Err(), context.Canceled) {
					// An iterator that reads through its context ends with
					// the context's error; it must not end silently short.
					return
				}
				require.Len(t, got, 1)
				// Another read of the transaction between two yields, and
				// a write before it for it to flush: one that changes no
				// statistic of the query — N, the term's df, the average
				// length — and no row a plan scans.
				require.NoError(t, coll.UpdateOne(c, ftsLazyDoc(7, "different")))
				flushes := countFtsFlushes(t)
				stats, err := coll.Stats(c)
				require.NoError(t, err)
				require.Equal(t, 1, *flushes, "the read flushed the write")
				require.Equal(t, 7, stats.FtsIndexes[0].DocCount)
				require.Equal(t, 4, ftsCount(t, c, coll, "quantum"))
				got = ftsLazyRest(t, it, got)
				require.NoError(t, it.Err())

				// A query made now, with everything flushed.
				fresh, err := p.query(coll).Iter(c)
				require.NoError(t, err)
				defer func() { _ = fresh.Close() }()
				want := ftsLazyRest(t, fresh, nil)
				require.NoError(t, fresh.Err())
				require.Len(t, want, 4, "setup: documents 2, 3, 4 and 5 match")
				scores := map[float64]bool{}
				for _, row := range want {
					scores[row.score] = true
				}
				require.Greater(t, len(scores), 1, "setup: the scores tell documents apart")
				assert.Equal(t, want, got, "the rows, their order and their scores, as the transaction was at the first Next")
			})
		}
	}
}

// The flush at an iterator's first step fails: the step fails with the
// flush's error, the transaction is as it was, and its commit writes the
// buffer.
func TestFtsRead_FirstStepFlushFailure(t *testing.T) {
	for _, p := range ftsLazyPlans {
		t.Run(p.name, func(t *testing.T) {
			fx := newFixture(t)
			coll := ftsLazyColl(t, fx)
			wtx, err := fx.WriteTx(ctx)
			require.NoError(t, err)
			defer func() { _ = wtx.Rollback() }()
			c := wtx.Context()
			it, err := p.query(coll).Iter(c)
			require.NoError(t, err)
			require.NoError(t, coll.Insert(c, ftsLazyDoc(3, "quantum entanglement")))

			injected, stop := failFtsVocab(t, "quantum")
			require.False(t, it.Next())
			require.ErrorIs(t, it.Err(), injected)
			require.NoError(t, it.Close())
			stop()
			// "entanglement" sorts first: its delta was written before the
			// flush failed on "quantum".
			assert.Equal(t, 0, ftsDF(t, c, coll, "entanglement"), "the failed flush is undone")
			assert.Equal(t, 2, ftsDF(t, c, coll, "quantum"))
			assert.False(t, coll.loadFtsIndexes()[0].pending.empty())

			require.NoError(t, wtx.Commit())
			assert.Equal(t, []int{2, 3, 4}, ftsIDs(t, ctx, coll, "quantum"))
			assert.Equal(t, 3, ftsDF(t, ctx, coll, "quantum"))
			assert.Equal(t, 1, ftsDF(t, ctx, coll, "entanglement"))
		})
	}
}

// The flush at an iterator's first step panics, and the caller recovers:
// the flush is undone, and the iterator's next step fails — it neither
// panics nor ends as if nothing matched. SQLite aborts the statement whose
// xFilter fails.
func TestFtsRead_FirstStepFlushPanic(t *testing.T) {
	for _, p := range ftsLazyPlans {
		t.Run(p.name, func(t *testing.T) {
			fx := newFixture(t)
			coll := ftsLazyColl(t, fx)
			wtx, err := fx.WriteTx(ctx)
			require.NoError(t, err)
			defer func() { _ = wtx.Rollback() }()
			c := wtx.Context()
			it, err := p.query(coll).Iter(c)
			require.NoError(t, err)
			defer func() { _ = it.Close() }()
			require.NoError(t, coll.Insert(c, ftsLazyDoc(3, "quantum entanglement")))

			testHookFtsFlushVocab = func(term string) error {
				if term == "quantum" {
					panic("injected flush panic")
				}
				return nil
			}
			t.Cleanup(func() { testHookFtsFlushVocab = nil })
			require.PanicsWithValue(t, "injected flush panic", func() { it.Next() })
			testHookFtsFlushVocab = nil
			assert.Equal(t, 0, ftsDF(t, c, coll, "entanglement"), "the flush is undone")

			require.NotPanics(t, func() { assert.False(t, it.Next()) }, "the next step")
			require.ErrorContains(t, it.Err(), "first step did not complete")
			require.NoError(t, it.Close())

			again, err := p.query(coll).Iter(c)
			require.NoError(t, err)
			defer func() { _ = again.Close() }()
			rows := ftsLazyRest(t, again, nil)
			require.NoError(t, again.Err())
			assert.Len(t, rows, 3, "a query made again finds documents 2, 3 and 4")
			require.NoError(t, wtx.Commit())
			assert.Equal(t, []int{2, 3, 4}, ftsIDs(t, ctx, coll, "quantum"))
			assert.Equal(t, 3, ftsDF(t, ctx, coll, "quantum"))
			assert.Equal(t, 1, ftsDF(t, ctx, coll, "entanglement"))
		})
	}
}

// The flush before a read is the writing transaction's alone: a read of
// another transaction, at its own snapshot, flushes nothing and sees
// nothing of the buffer; a transaction of another database is refused.
func TestFtsRead_OtherTransactionsDoNotFlush(t *testing.T) {
	fx := newFixture(t)
	coll := ftsLazyColl(t, fx)
	pending := &coll.loadFtsIndexes()[0].pending
	wtx, err := fx.WriteTx(ctx)
	require.NoError(t, err)
	defer func() { _ = wtx.Rollback() }()
	require.NoError(t, coll.Insert(wtx.Context(), ftsLazyDoc(3, "quantum entanglement")))
	count := pending.count
	flushes := countFtsFlushes(t)

	rtx, err := fx.ReadTx(ctx)
	require.NoError(t, err)
	// Released on a failed requirement too: the fixture's Close waits for
	// every reader.
	defer func() { _ = rtx.Commit() }()
	for _, c := range []context.Context{rtx.Context(), ctx} {
		for _, p := range ftsLazyPlans {
			func() {
				it, err := p.query(coll).Iter(c)
				require.NoError(t, err)
				defer func() { _ = it.Close() }()
				rows := ftsLazyRest(t, it, nil)
				require.NoError(t, it.Err())
				ids := []int{}
				for _, row := range rows {
					ids = append(ids, row.id)
				}
				slices.Sort(ids)
				assert.Equal(t, []int{2, 4}, ids, p.name)
			}()
		}
		stats, err := coll.Stats(c)
		require.NoError(t, err)
		assert.Equal(t, 3, stats.FtsIndexes[0].DocCount)
		assert.Equal(t, 2, ftsDF(t, c, coll, "quantum"))
	}
	require.NoError(t, rtx.Commit())
	assert.Equal(t, 0, *flushes, "no read of another transaction flushed")
	assert.Equal(t, count, pending.count, "the writer's buffer is as it was")

	other := newFixture(t)
	otx, err := other.WriteTx(ctx)
	require.NoError(t, err)
	defer func() { _ = otx.Rollback() }()
	_, err = coll.Find(`{"$text":{"$search":"quantum"}}`).Iter(otx.Context())
	require.ErrorIs(t, err, ErrTxOtherInstance)
	_, err = coll.Stats(otx.Context())
	require.ErrorIs(t, err, ErrTxOtherInstance)
	assert.Equal(t, count, pending.count)

	require.NoError(t, wtx.Commit())
	assert.Equal(t, []int{2, 3, 4}, ftsIDs(t, ctx, coll, "quantum"))
}

// Collection.Stats inside a write transaction read the full-text counters
// of the documents written so far next to the vocabulary and the postings
// of the last flush.
func TestFtsRead_StatsInWriteTxAreConsistent(t *testing.T) {
	fx := newFixture(t)
	coll := ftsPendingColl(t, fx, "articles")
	wtx, err := fx.WriteTx(ctx)
	require.NoError(t, err)
	defer func() { _ = wtx.Rollback() }()
	require.NoError(t, coll.Insert(wtx.Context(), ftsDoc(1, "quantum entanglement")))

	stats, err := coll.Stats(wtx.Context())
	require.NoError(t, err)
	require.Len(t, stats.FtsIndexes, 1)
	fs := stats.FtsIndexes[0]
	assert.Equal(t, 1, fs.DocCount)
	assert.Equal(t, 2, fs.TotalTokens)
	assert.Equal(t, 2, fs.VocabSize, "the vocabulary of the documents counted")

	require.NoError(t, wtx.Commit())
	committed, err := coll.Stats(ctx)
	require.NoError(t, err)
	assert.Equal(t, fs, committed.FtsIndexes[0], "what the transaction saw is what it committed")
}
