package anystore

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-store/v2/internal/btree"
	"github.com/anyproto/any-store/v2/internal/fts"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// ftsTestColl creates a collection with a full-text index over the given fields.
func ftsTestColl(t *testing.T, fields ...string) (*fixture, *collection) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "docs")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, IndexInfo{
		Kind:   IndexKindFulltext,
		Fields: fields,
	}))
	return fx, coll.(*collection)
}

func insertJSON(t *testing.T, coll Collection, jsons ...string) {
	for _, j := range jsons {
		require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(j)))
	}
}

// readMeta reads a meta counter from the fts index.
func ftsReadMeta(t *testing.T, c *collection, key []byte) uint64 {
	fxs := c.loadFtsIndexes()
	require.Len(t, fxs, 1)
	fx := fxs[0]
	var n uint64
	require.NoError(t, c.db.doReadTx(ctx, func(tx *btree.ReadTx) error {
		v, err := tx.Get(fx.nsMeta, key)
		if err != nil {
			if err == btree.ErrKeyNotFound {
				return nil
			}
			return err
		}
		n, _ = binary.Uvarint(v)
		return nil
	}))
	return n
}

// ftsVocabDF reads the document frequency of a term, 0 if absent.
func ftsVocabDF(t *testing.T, c *collection, term string) uint64 {
	fx := c.loadFtsIndexes()[0]
	var df uint64
	require.NoError(t, c.db.doReadTx(ctx, func(tx *btree.ReadTx) error {
		v, err := tx.Get(fx.nsVocab, []byte(term))
		if err != nil {
			if err == btree.ErrKeyNotFound {
				return nil
			}
			return err
		}
		df, _ = binary.Uvarint(v)
		return nil
	}))
	return df
}

// ftsTermDocIDs returns the sorted DocIDs in a term's chunk(s). Single chunk
// assumed (small tests).
func ftsTermDocIDs(t *testing.T, c *collection, term string) []uint64 {
	fx := c.loadFtsIndexes()[0]
	var ids []uint64
	require.NoError(t, c.db.doReadTx(ctx, func(tx *btree.ReadTx) error {
		cur := tx.NewCursor(fx.nsPost)
		defer cur.Close()
		prefix := postingsKey(nil, term, 0)
		prefix = prefix[:len(prefix)-8] // strip the chunkID suffix → term prefix
		if err := cur.Seek(prefix); err != nil {
			return err
		}
		for cur.Valid() {
			k, err := cur.Key()
			if err != nil {
				return err
			}
			if len(k) < len(prefix) || string(k[:len(prefix)]) != string(prefix) {
				break
			}
			v, err := cur.Value()
			if err != nil {
				return err
			}
			ps, err := fts.DecodeChunk(nil, v)
			if err != nil {
				return err
			}
			for _, p := range ps {
				ids = append(ids, p.DocID)
			}
			if err := cur.Next(); err != nil {
				return err
			}
		}
		return nil
	}))
	return ids
}

func TestFts_InsertPopulatesIndex(t *testing.T) {
	fx, coll := ftsTestColl(t, "title", "body")
	defer fx.finish()

	insertJSON(t, coll,
		`{"id":"a","title":"Hello World","body":"the quick brown fox"}`,
		`{"id":"b","title":"Hello again","body":"lazy dog sleeps"}`,
	)

	// N = 2 documents indexed
	assert.Equal(t, uint64(2), ftsReadMeta(t, coll, ftsMetaCount))
	// seq advanced to 2
	assert.Equal(t, uint64(2), ftsReadMeta(t, coll, ftsMetaSeq))

	// "hello" appears in both docs → df 2
	assert.Equal(t, uint64(2), ftsVocabDF(t, coll, "hello"))
	// "fox" only in doc a → df 1
	assert.Equal(t, uint64(1), ftsVocabDF(t, coll, "fox"))
	// stop words are indexed (not removed)
	assert.Equal(t, uint64(1), ftsVocabDF(t, coll, "the"))

	// "hello" postings reference both IntDocIDs (1 and 2)
	assert.Equal(t, []uint64{1, 2}, ftsTermDocIDs(t, coll, "hello"))
	assert.Equal(t, []uint64{1}, ftsTermDocIDs(t, coll, "fox"))
}

func TestFts_GetIndexesIncludesFulltext(t *testing.T) {
	fx, coll := ftsTestColl(t, "title", "body")
	defer fx.finish()
	require.NoError(t, coll.EnsureIndex(ctx, IndexInfo{Fields: []string{"year"}}))

	insertJSON(t, coll,
		`{"id":"a","title":"Hello World","body":"the quick brown fox","year":2001}`,
		`{"id":"b","year":2002}`, // no indexable text — excluded from the fts corpus
	)

	indexes := coll.GetIndexes()
	require.Len(t, indexes, 2)
	// Range indexes first, then full-text.
	assert.Equal(t, IndexKindRange, indexes[0].Info().Kind)
	rangeLen, err := indexes[0].Len(ctx)
	require.NoError(t, err)
	assert.Equal(t, 2, rangeLen)

	info := indexes[1].Info()
	assert.Equal(t, IndexKindFulltext, info.Kind)
	assert.Equal(t, []string{"title", "body"}, info.Fields)
	ftsLen, err := indexes[1].Len(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, ftsLen)
}

func TestFts_DeleteRemovesPostings(t *testing.T) {
	fx, coll := ftsTestColl(t, "body")
	defer fx.finish()

	insertJSON(t, coll,
		`{"id":"a","body":"shared token alpha"}`,
		`{"id":"b","body":"shared token beta"}`,
	)
	require.NoError(t, coll.DeleteId(ctx, "a"))

	assert.Equal(t, uint64(1), ftsReadMeta(t, coll, ftsMetaCount))
	// "alpha" was only in a → vocab key gone
	assert.Equal(t, uint64(0), ftsVocabDF(t, coll, "alpha"))
	// "shared" still in b → df 1, postings has only b's id (2)
	assert.Equal(t, uint64(1), ftsVocabDF(t, coll, "shared"))
	assert.Equal(t, []uint64{2}, ftsTermDocIDs(t, coll, "shared"))
	// seq is monotonic — never reused even though a was deleted
	assert.Equal(t, uint64(2), ftsReadMeta(t, coll, ftsMetaSeq))
}

func TestFts_UpdateReindexes(t *testing.T) {
	fx, coll := ftsTestColl(t, "body")
	defer fx.finish()

	insertJSON(t, coll, `{"id":"a","body":"original content here"}`)
	assert.Equal(t, uint64(1), ftsVocabDF(t, coll, "original"))

	// Replace the document's body.
	require.NoError(t, coll.UpsertOne(ctx, anyenc.MustParseJson(`{"id":"a","body":"replaced text entirely"}`)))

	// Old terms gone, new terms present.
	assert.Equal(t, uint64(0), ftsVocabDF(t, coll, "original"))
	assert.Equal(t, uint64(0), ftsVocabDF(t, coll, "content"))
	assert.Equal(t, uint64(1), ftsVocabDF(t, coll, "replaced"))
	assert.Equal(t, uint64(1), ftsVocabDF(t, coll, "entirely"))
	// still exactly one indexed document
	assert.Equal(t, uint64(1), ftsReadMeta(t, coll, ftsMetaCount))
	// Delta-update keeps the IntDocID STABLE across edits (id 1, not a fresh 2)
	// and does NOT advance the seq counter.
	assert.Equal(t, []uint64{1}, ftsTermDocIDs(t, coll, "replaced"))
	assert.Equal(t, uint64(1), ftsReadMeta(t, coll, ftsMetaSeq))
}

func TestFts_DeltaUpdateKeepsChunksDense(t *testing.T) {
	fx, coll := ftsTestColl(t, "body")
	defer fx.finish()

	require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":"x","body":"alpha beta gamma"}`)))
	// Edit the doc many times. The delta-update must keep IntDocID stable, never
	// advance seq, and never accrete tombstones in the term chunks.
	for i := 0; i < 50; i++ {
		body := fmt.Sprintf("alpha beta gamma rev%d", i)
		require.NoError(t, coll.UpsertOne(ctx, anyenc.MustParseJson(fmt.Sprintf(`{"id":"x","body":%q}`, body))))
	}
	assert.Equal(t, uint64(1), ftsReadMeta(t, coll, ftsMetaSeq), "seq must not grow with edits")
	assert.Equal(t, uint64(1), ftsReadMeta(t, coll, ftsMetaCount))
	// Terms present in every revision keep a single live posting (docID 1) — the
	// chunk is dense, not 50 tombstones + 1 live.
	assert.Equal(t, []uint64{1}, ftsTermDocIDs(t, coll, "alpha"))
	assert.Equal(t, []uint64{1}, ftsTermDocIDs(t, coll, "gamma"))
	// Per-revision unique terms: only the latest survives.
	assert.Equal(t, uint64(0), ftsVocabDF(t, coll, "rev0"))
	assert.Equal(t, uint64(0), ftsVocabDF(t, coll, "rev48"))
	assert.Equal(t, uint64(1), ftsVocabDF(t, coll, "rev49"))
}

func TestFts_CJKBigramsIndexed(t *testing.T) {
	fx, coll := ftsTestColl(t, "body")
	defer fx.finish()

	insertJSON(t, coll, `{"id":"a","body":"東京都"}`)
	// 東京都 → bigrams 東京, 京都
	assert.Equal(t, uint64(1), ftsVocabDF(t, coll, "東京"))
	assert.Equal(t, uint64(1), ftsVocabDF(t, coll, "京都"))
}

// ftsSearchIDs runs a $text query and returns the matched ids in result order.
func ftsSearchIDs(t *testing.T, coll Collection, search string, opts ...func(Query) Query) []string {
	q := coll.Find(map[string]any{"$text": map[string]any{"$search": search}})
	for _, o := range opts {
		q = o(q)
	}
	iter, err := q.Iter(ctx)
	require.NoError(t, err)
	defer iter.Close()
	var ids []string
	for iter.Next() {
		doc, derr := iter.Doc()
		require.NoError(t, derr)
		ids = append(ids, doc.Value().GetString("id"))
	}
	require.NoError(t, iter.Err())
	return ids
}

func TestFtsSearch_BasicMatchAndMiss(t *testing.T) {
	fx, coll := ftsTestColl(t, "body")
	defer fx.finish()
	insertJSON(t, coll,
		`{"id":"a","body":"the quick brown fox"}`,
		`{"id":"b","body":"lazy dog sleeps"}`,
		`{"id":"c","body":"quick green turtle"}`,
	)
	assert.ElementsMatch(t, []string{"a", "c"}, ftsSearchIDs(t, coll, "quick"))
	assert.ElementsMatch(t, []string{"b"}, ftsSearchIDs(t, coll, "dog"))
	assert.Empty(t, ftsSearchIDs(t, coll, "nonexistent"))
}

func TestFtsSearch_RanksByRelevance(t *testing.T) {
	fx, coll := ftsTestColl(t, "body")
	defer fx.finish()
	insertJSON(t, coll,
		`{"id":"low","body":"apple orange banana grape melon kiwi"}`,
		`{"id":"high","body":"apple apple apple"}`,
		`{"id":"mid","body":"apple apple pear"}`,
	)
	// "high" (tf=3, short doc) should outrank "mid" (tf=2) and "low" (tf=1, long doc).
	got := ftsSearchIDs(t, coll, "apple")
	require.Equal(t, []string{"high", "mid", "low"}, got)
}

func TestFtsSearch_MultiTermOr(t *testing.T) {
	fx, coll := ftsTestColl(t, "body")
	defer fx.finish()
	insertJSON(t, coll,
		`{"id":"a","body":"london fog"}`,
		`{"id":"b","body":"paris sun"}`,
		`{"id":"c","body":"london and paris"}`,
	)
	// bag-of-words OR: all docs containing london OR paris; c matches both → ranks first.
	got := ftsSearchIDs(t, coll, "london paris")
	require.Len(t, got, 3)
	assert.Equal(t, "c", got[0])
	assert.ElementsMatch(t, []string{"a", "b", "c"}, got)
}

func TestFtsSearch_ResidualFilter(t *testing.T) {
	fx, coll := ftsTestColl(t, "body")
	defer fx.finish()
	insertJSON(t, coll,
		`{"id":"a","body":"crash report","year":1920}`,
		`{"id":"b","body":"crash report","year":1937}`,
	)
	// $text combined with a normal predicate via implicit AND.
	q := coll.Find(map[string]any{
		"$text": map[string]any{"$search": "crash"},
		"year":  1937,
	})
	iter, err := q.Iter(ctx)
	require.NoError(t, err)
	defer iter.Close()
	var ids []string
	for iter.Next() {
		doc, _ := iter.Doc()
		ids = append(ids, doc.Value().GetString("id"))
	}
	require.NoError(t, iter.Err())
	assert.Equal(t, []string{"b"}, ids)
}

func TestFtsSearch_SortByTextScore(t *testing.T) {
	fx, coll := ftsTestColl(t, "body")
	defer fx.finish()
	insertJSON(t, coll,
		`{"id":"low","body":"apple orange banana grape"}`,
		`{"id":"high","body":"apple apple apple"}`,
	)
	// The documented Mongo-style relevance sort must parse and keep score order.
	iter, err := coll.Find(`{"$text":{"$search":"apple"}}`).
		Sort(`{"score":{"$meta":"textScore"}}`).Iter(ctx)
	require.NoError(t, err)
	defer iter.Close()
	var ids []string
	for iter.Next() {
		doc, _ := iter.Doc()
		ids = append(ids, doc.Value().GetString("id"))
	}
	require.Equal(t, []string{"high", "low"}, ids)
}

func TestFtsSearch_LimitOffset(t *testing.T) {
	fx, coll := ftsTestColl(t, "body")
	defer fx.finish()
	insertJSON(t, coll,
		`{"id":"a","body":"term term term term"}`,
		`{"id":"b","body":"term term term"}`,
		`{"id":"c","body":"term term"}`,
		`{"id":"d","body":"term"}`,
	)
	full := ftsSearchIDs(t, coll, "term")
	require.Equal(t, []string{"a", "b", "c", "d"}, full)
	top2 := ftsSearchIDs(t, coll, "term", func(q Query) Query { return q.Limit(2) })
	assert.Equal(t, []string{"a", "b"}, top2)
	skip := ftsSearchIDs(t, coll, "term", func(q Query) Query { return q.Offset(1).Limit(2) })
	assert.Equal(t, []string{"b", "c"}, skip)
}

func TestFtsSearch_Count(t *testing.T) {
	fx, coll := ftsTestColl(t, "body")
	defer fx.finish()
	insertJSON(t, coll,
		`{"id":"a","body":"alpha beta"}`,
		`{"id":"b","body":"beta gamma"}`,
		`{"id":"c","body":"gamma delta"}`,
	)
	n, err := coll.Find(`{"$text":{"$search":"beta"}}`).Count(ctx)
	require.NoError(t, err)
	assert.Equal(t, 2, n)
}

func TestFtsSearch_CJKQuery(t *testing.T) {
	fx, coll := ftsTestColl(t, "body")
	defer fx.finish()
	insertJSON(t, coll,
		`{"id":"a","body":"東京都に住んでいる"}`,
		`{"id":"b","body":"大阪は良い街です"}`,
	)
	// Query 東京 (a bigram) should find doc a.
	assert.Equal(t, []string{"a"}, ftsSearchIDs(t, coll, "東京"))
}

func TestFtsSearch_NoIndexError(t *testing.T) {
	fx := newFixture(t)
	defer fx.finish()
	coll, err := fx.CreateCollection(ctx, "plain")
	require.NoError(t, err)
	_, err = coll.Find(`{"$text":{"$search":"x"}}`).Iter(ctx)
	assert.ErrorIs(t, err, ErrNoFulltextIndex)
}

func TestFtsSearch_RejectsTextUnderOr(t *testing.T) {
	fx, coll := ftsTestColl(t, "body")
	defer fx.finish()
	insertJSON(t, coll, `{"id":"a","body":"hello"}`)
	_, err := coll.Find(map[string]any{
		"$or": []any{
			map[string]any{"$text": map[string]any{"$search": "hello"}},
			map[string]any{"body": "world"},
		},
	}).Iter(ctx)
	require.Error(t, err)
}

func TestFts_SurvivesReopen(t *testing.T) {
	tmpDir := t.TempDir()
	func() {
		fxLocal := newFixturePath(t, tmpDir)
		coll, err := fxLocal.CreateCollection(ctx, "docs")
		require.NoError(t, err)
		require.NoError(t, coll.EnsureIndex(ctx, IndexInfo{Kind: IndexKindFulltext, Fields: []string{"body"}}))
		insertJSON(t, coll, `{"id":"a","body":"persisted across reopen"}`)
		require.NoError(t, fxLocal.Close())
	}()

	// Reopen and confirm the index is reconstructed as full-text and still queries.
	db, err := Open(ctx, tmpDir+"/any-store-test.db", nil)
	require.NoError(t, err)
	defer db.Close()
	collI, err := db.OpenCollection(ctx, "docs")
	require.NoError(t, err)
	c := collI.(*collection)

	fxs := c.loadFtsIndexes()
	require.Len(t, fxs, 1, "fts index should be rebuilt on reopen")
	assert.Equal(t, uint64(1), ftsVocabDF(t, c, "persisted"))

	// A further insert must keep allocating monotonic ids from persisted seq.
	insertJSON(t, c, `{"id":"b","body":"another persisted doc"}`)
	assert.Equal(t, uint64(2), ftsReadMeta(t, c, ftsMetaSeq))
	assert.Equal(t, uint64(2), ftsVocabDF(t, c, "persisted"))
}

// A savepoint rollback (an op failing inside an outer WriteTx) must not leak
// buffered postings from the rolled-back op: the seq/docmap writes it depends
// on are reverted, so leaked postings would attach to whichever document later
// reuses the IntDocID.
func TestFtsSavepointRollbackDiscardsPending(t *testing.T) {
	fx, coll := ftsTestColl(t, "text")
	defer fx.finish()

	insertJSON(t, coll, `{"id":"a","text":"hello"}`)

	tx, err := fx.WriteTx(ctx)
	require.NoError(t, err)
	// second doc duplicates "a" → whole Insert call rolls back its savepoint
	err = coll.Insert(tx.Context(),
		anyenc.MustParseJson(`{"id":"b","text":"ghostterm"}`),
		anyenc.MustParseJson(`{"id":"a","text":"dup"}`))
	require.ErrorIs(t, err, ErrDocExists)
	// a successful op afterwards reuses the rolled-back IntDocID
	require.NoError(t, coll.Insert(tx.Context(), anyenc.MustParseJson(`{"id":"c","text":"celery"}`)))
	require.NoError(t, tx.Commit())

	_, err = coll.FindId(ctx, "b")
	assert.ErrorIs(t, err, ErrDocNotFound)

	ids, _ := collectIter(t, coll.Find(`{"$text":{"$search":"ghostterm"}}`))
	assert.Empty(t, ids, "rolled-back postings leaked: %v", ids)
	assert.EqualValues(t, 0, ftsVocabDF(t, coll, "ghostterm"))

	ids, _ = collectIter(t, coll.Find(`{"$text":{"$search":"celery"}}`))
	assert.Equal(t, []string{"c"}, ids)
}

// The inverse leak: a delete inside a rolled-back savepoint must not strip
// postings from a document that stays live.
func TestFtsSavepointRollbackKeepsLiveDocPostings(t *testing.T) {
	fx, coll := ftsTestColl(t, "text")
	defer fx.finish()

	insertJSON(t, coll, `{"id":"a","text":"alpha keeper"}`)

	tx, err := fx.WriteTx(ctx)
	require.NoError(t, err)
	// delete succeeds, then the same op's tx is rolled back by the caller
	sp, err := fx.WriteTx(tx.Context())
	require.NoError(t, err)
	require.NoError(t, coll.DeleteId(sp.Context(), "a"))
	require.NoError(t, sp.Rollback())
	require.NoError(t, tx.Commit())

	ids, _ := collectIter(t, coll.Find(`{"$text":{"$search":"keeper"}}`))
	assert.Equal(t, []string{"a"}, ids, "postings of a live doc were stripped by a rolled-back delete")
	assert.EqualValues(t, 1, ftsVocabDF(t, coll, "keeper"))
}

// Ops buffered BEFORE a savepoint must survive that savepoint's rollback (they
// are flushed outside its scope at creation).
func TestFtsSavepointRollbackKeepsEarlierPending(t *testing.T) {
	fx, coll := ftsTestColl(t, "text")
	defer fx.finish()

	tx, err := fx.WriteTx(ctx)
	require.NoError(t, err)
	require.NoError(t, coll.Insert(tx.Context(), anyenc.MustParseJson(`{"id":"a","text":"early bird"}`)))
	// failing op after the buffered one
	err = coll.Insert(tx.Context(), anyenc.MustParseJson(`{"id":"a","text":"dup"}`))
	require.ErrorIs(t, err, ErrDocExists)
	require.NoError(t, tx.Commit())

	ids, _ := collectIter(t, coll.Find(`{"$text":{"$search":"early"}}`))
	assert.Equal(t, []string{"a"}, ids, "pre-savepoint buffered postings were lost")
	assert.EqualValues(t, 1, ftsVocabDF(t, coll, "early"))
}

// TestFtsPendingSurvivesCollectionCloseMidTx:
// closing a collection between Insert and Commit removed it from
// openedCollections, so the commit-time flushAllFtsPending never saw its
// pending buffer — the document committed but its postings were silently
// dropped, leaving it permanently invisible to $text.
func TestFtsPendingSurvivesCollectionCloseMidTx(t *testing.T) {
	t.Run("close then commit flushes postings", func(t *testing.T) {
		fx := newFixture(t)
		coll, err := fx.CreateCollection(ctx, "docs")
		require.NoError(t, err)
		require.NoError(t, coll.EnsureIndex(ctx, IndexInfo{Kind: IndexKindFulltext, Fields: []string{"body"}}))

		tx, err := fx.WriteTx(ctx)
		require.NoError(t, err)
		require.NoError(t, coll.Insert(tx.Context(), anyenc.MustParseJson(`{"id":"a","body":"needleterm here"}`)))
		require.NoError(t, coll.Close())
		require.NoError(t, tx.Commit())

		coll2, err := fx.OpenCollection(ctx, "docs")
		require.NoError(t, err)
		count, err := coll2.Find(`{"$text":{"$search":"needleterm"}}`).Count(ctx)
		require.NoError(t, err)
		assert.Equal(t, 1, count, "postings buffered before Close must flush at Commit")
	})

	t.Run("close then rollback discards postings", func(t *testing.T) {
		fx := newFixture(t)
		coll, err := fx.CreateCollection(ctx, "docs")
		require.NoError(t, err)
		require.NoError(t, coll.EnsureIndex(ctx, IndexInfo{Kind: IndexKindFulltext, Fields: []string{"body"}}))

		tx, err := fx.WriteTx(ctx)
		require.NoError(t, err)
		require.NoError(t, coll.Insert(tx.Context(), anyenc.MustParseJson(`{"id":"a","body":"needleterm here"}`)))
		require.NoError(t, coll.Close())
		require.NoError(t, tx.Rollback())

		coll2, err := fx.OpenCollection(ctx, "docs")
		require.NoError(t, err)
		count, err := coll2.Find(`{"$text":{"$search":"needleterm"}}`).Count(ctx)
		require.NoError(t, err)
		assert.Equal(t, 0, count, "orphaned buffer of a rolled-back tx must be discarded")
	})

	t.Run("drop mid-tx discards postings and commit succeeds", func(t *testing.T) {
		fx := newFixture(t)
		coll, err := fx.CreateCollection(ctx, "docs")
		require.NoError(t, err)
		require.NoError(t, coll.EnsureIndex(ctx, IndexInfo{Kind: IndexKindFulltext, Fields: []string{"body"}}))

		tx, err := fx.WriteTx(ctx)
		require.NoError(t, err)
		require.NoError(t, coll.Insert(tx.Context(), anyenc.MustParseJson(`{"id":"a","body":"needleterm here"}`)))
		require.NoError(t, coll.Drop(tx.Context()))
		require.NoError(t, tx.Commit(), "flushing into dropped namespaces must not fail the commit")
	})

	t.Run("reopen after close in same tx keeps both writes searchable", func(t *testing.T) {
		fx := newFixture(t)
		coll, err := fx.CreateCollection(ctx, "docs")
		require.NoError(t, err)
		require.NoError(t, coll.EnsureIndex(ctx, IndexInfo{Kind: IndexKindFulltext, Fields: []string{"body"}}))

		tx, err := fx.WriteTx(ctx)
		require.NoError(t, err)
		require.NoError(t, coll.Insert(tx.Context(), anyenc.MustParseJson(`{"id":"a","body":"needleterm here"}`)))
		require.NoError(t, coll.Close())
		collB, err := fx.OpenCollection(tx.Context(), "docs")
		require.NoError(t, err)
		require.NoError(t, collB.EnsureIndex(tx.Context(), IndexInfo{Kind: IndexKindFulltext, Fields: []string{"body"}}))
		require.NoError(t, collB.Insert(tx.Context(), anyenc.MustParseJson(`{"id":"b","body":"otherterm here"}`)))
		require.NoError(t, tx.Commit())

		count, err := collB.Find(`{"$text":{"$search":"needleterm"}}`).Count(ctx)
		require.NoError(t, err)
		assert.Equal(t, 1, count, "orphaned buffer must flush")
		count, err = collB.Find(`{"$text":{"$search":"otherterm"}}`).Count(ctx)
		require.NoError(t, err)
		assert.Equal(t, 1, count, "reopened collection's buffer must flush")
	})
}

// A $text clause names no index. So if a collection carried two full-text
// indexes, detectFtsQuery's `fxs[0]` would search whichever one came first in
// the collection's slice — creation order in the session that created them,
// catalog (name) order after a reopen. The same query then returned different
// rows before and after a restart, and a term that WAS indexed could come back
// empty with no error:
//
//	LIVE      order=[zbody atitle]   $text "alpha" -> 0    $text "beta" -> 50
//	REOPENED  order=[atitle zbody]   $text "alpha" -> 50   $text "beta" -> 0
//
// The ambiguity is now unrepresentable: a second full-text index is rejected at
// creation. Multiple fields belong in ONE full-text index, with per-field
// Weights — which is what BM25F is for.

func TestFts_SecondIndexRejected(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "docs")
	require.NoError(t, err)

	require.NoError(t, coll.EnsureIndex(ctx, IndexInfo{
		Name: "zbody", Fields: []string{"body"}, Kind: IndexKindFulltext}))

	err = coll.EnsureIndex(ctx, IndexInfo{
		Name: "atitle", Fields: []string{"title"}, Kind: IndexKindFulltext})
	require.ErrorIs(t, err, ErrMultipleFulltextIndexes)

	// Rejected, not half-created: the collection still has exactly one.
	var fts []string
	for _, idx := range coll.GetIndexes() {
		if idx.Info().Kind == IndexKindFulltext {
			fts = append(fts, idx.Info().Name)
		}
	}
	assert.Equal(t, []string{"zbody"}, fts)
}

// Two full-text indexes in a single EnsureIndex call are rejected too — the
// second is not yet published to the collection when the first is created.
func TestFts_SecondIndexRejectedInSameBatch(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "docs")
	require.NoError(t, err)

	err = coll.EnsureIndex(ctx,
		IndexInfo{Name: "zbody", Fields: []string{"body"}, Kind: IndexKindFulltext},
		IndexInfo{Name: "atitle", Fields: []string{"title"}, Kind: IndexKindFulltext})
	require.ErrorIs(t, err, ErrMultipleFulltextIndexes)
}

// The guard must not break the idempotent and conflicting redefinition paths,
// which are about ONE index, not two.
func TestFts_SameNameRedefinitionUnaffected(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "docs")
	require.NoError(t, err)

	info := IndexInfo{Name: "ft", Fields: []string{"title", "body"}, Kind: IndexKindFulltext}
	require.NoError(t, coll.EnsureIndex(ctx, info))
	// Same name, same definition: idempotent.
	require.NoError(t, coll.EnsureIndex(ctx, info))
	// Same name, different definition: still a mismatch, not an ambiguity.
	err = coll.EnsureIndex(ctx, IndexInfo{
		Name: "ft", Fields: []string{"title"}, Kind: IndexKindFulltext})
	require.ErrorIs(t, err, ErrIndexMismatch)

	// Dropping frees the slot.
	require.NoError(t, coll.DropIndex(ctx, "ft"))
	require.NoError(t, coll.EnsureIndex(ctx, IndexInfo{
		Name: "other", Fields: []string{"body"}, Kind: IndexKindFulltext}))
}

// One full-text index over several fields is the supported way to search more
// than one field, and it finds terms from every field it covers.
func TestFts_OneIndexCoversSeveralFields(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "docs")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, IndexInfo{
		Name: "ft", Fields: []string{"title", "body"}, Kind: IndexKindFulltext}))
	for i := range 50 {
		require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(fmt.Sprintf(
			`{"id":%d,"title":"alpha doc %d","body":"beta text %d"}`, i, i, i))))
	}

	for _, search := range []string{"alpha", "beta"} {
		count, err := coll.Find(fmt.Sprintf(`{"$text":{"$search":%q}}`, search)).Count(ctx)
		require.NoError(t, err)
		assert.Equalf(t, 50, count, "$text %q", search)
	}
}

// A database written before the guard can still carry two full-text indexes.
// Opening it must keep working, but a $text query must refuse rather than
// silently search whichever index load order puts first.
func TestFts_LegacyTwoIndexesRefuseQuery(t *testing.T) {
	skipIfInMemory(t, "a legacy on-disk database is written and reopened")
	tmpDir, err := os.MkdirTemp("", "fts-legacy-*")
	require.NoError(t, err)
	defer os.RemoveAll(tmpDir)

	fx1 := newFixturePath(t, tmpDir)
	coll, err := fx1.CreateCollection(ctx, "docs")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, IndexInfo{
		Name: "zbody", Fields: []string{"body"}, Kind: IndexKindFulltext}))
	// Skip the DDL check to create the on-disk state from before that check.
	require.NoError(t, forceSecondFtsIndex(t, coll))
	require.NoError(t, fx1.Close())

	fx2 := newFixturePath(t, tmpDir)
	coll2, err := fx2.OpenCollection(ctx, "docs")
	require.NoError(t, err)

	_, err = coll2.Find(`{"$text":{"$search":"alpha"}}`).Count(ctx)
	require.ErrorIs(t, err, ErrMultipleFulltextIndexes)

	// Non-$text queries on such a collection keep working.
	count, err := coll2.Find(`{}`).Count(ctx)
	require.NoError(t, err)
	assert.Equal(t, 0, count)
}

// forceSecondFtsIndex creates a second full-text index without
// checkSingleFulltextIndex, to reproduce the on-disk state a database written
// before that guard can have. Test-only.
func forceSecondFtsIndex(t *testing.T, coll Collection) error {
	t.Helper()
	c := coll.(*collection)
	return c.db.doWriteTxW(ctx, func(wtx WriteTx, tx *btree.WriteTx) error {
		s, err := c.beginDDL(wtx)
		if err != nil {
			return err
		}
		fx, err := c.createFtsIndex(tx, s, IndexInfo{
			Name: "atitle", Fields: []string{"title"}, Kind: IndexKindFulltext})
		if err != nil {
			return err
		}
		next := s.clone()
		next.ftsIndexes = append(s.ftsIndexes[:len(s.ftsIndexes):len(s.ftsIndexes)], fx)
		c.logVersion(wtx, s, next)
		return nil
	})
}

func TestFtsBM25_ParamsSurviveReopen(t *testing.T) {
	tmpDir := t.TempDir()
	func() {
		fxLocal := newFixturePath(t, tmpDir)
		coll, err := fxLocal.CreateCollection(ctx, "docs")
		require.NoError(t, err)
		require.NoError(t, coll.EnsureIndex(ctx, IndexInfo{
			Kind: IndexKindFulltext, Fields: []string{"body"}, Fulltext: &FulltextParams{B: 0.33, K1: 1.7},
		}))
		insertJSON(t, coll, `{"id":"a","body":"alpha beta"}`)
		require.NoError(t, fxLocal.Close())
	}()

	db, err := Open(ctx, tmpDir+"/any-store-test.db", nil)
	require.NoError(t, err)
	defer db.Close()
	collI, err := db.OpenCollection(ctx, "docs")
	require.NoError(t, err)
	c := collI.(*collection)

	fxs := c.loadFtsIndexes()
	require.Len(t, fxs, 1)
	assert.Equal(t, 0.33, fxs[0].info.Fulltext.B)
	assert.Equal(t, 1.7, fxs[0].info.Fulltext.K1)
}

func TestFtsWeights_SurviveReopen(t *testing.T) {
	tmpDir := t.TempDir()
	func() {
		fxLocal := newFixturePath(t, tmpDir)
		coll, err := fxLocal.CreateCollection(ctx, "docs")
		require.NoError(t, err)
		require.NoError(t, coll.EnsureIndex(ctx, IndexInfo{
			Kind: IndexKindFulltext, Fields: []string{"title", "body"},
			Fulltext: &FulltextParams{Weights: map[string]float64{"title": 4, "body": 1}},
		}))
		insertJSON(t, coll, `{"id":"a","title":"alpha","body":"beta"}`)
		require.NoError(t, fxLocal.Close())
	}()

	db, err := Open(ctx, tmpDir+"/any-store-test.db", nil)
	require.NoError(t, err)
	defer db.Close()
	collI, err := db.OpenCollection(ctx, "docs")
	require.NoError(t, err)
	c := collI.(*collection)
	fxs := c.loadFtsIndexes()
	require.Len(t, fxs, 1)
	assert.Equal(t, 4.0, fxs[0].info.Fulltext.Weights["title"])
	assert.Equal(t, 1.0, fxs[0].info.Fulltext.Weights["body"])
}

func ftsPipelineColl(t *testing.T) (*fixture, Collection) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "p")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, IndexInfo{Kind: IndexKindFulltext, Fields: []string{"body"}}))
	insertJSON(t, coll,
		`{"id":"a","body":"london crash report","year":1920,"status":"open"}`,
		`{"id":"b","body":"london fog landing","year":1937,"status":"closed"}`,
		`{"id":"c","body":"london london tower","year":1950,"status":"open"}`,
		`{"id":"d","body":"paris sunshine","year":1960,"status":"open"}`,
	)
	return fx, coll
}

// collectIter runs a query and returns (ids, scores) in result order.
func collectIter(t *testing.T, q Query) ([]string, []float64) {
	iter, err := q.Iter(ctx)
	require.NoError(t, err)
	defer iter.Close()
	var ids []string
	var scores []float64
	for iter.Next() {
		doc, derr := iter.Doc()
		require.NoError(t, derr)
		ids = append(ids, doc.Value().GetString("id"))
		scores = append(scores, iter.Score())
	}
	require.NoError(t, iter.Err())
	return ids, scores
}

// A reader that verifies the handle against its own snapshot while a local
// write tx has uncommitted index DDL finds the committed head and leaves
// the writer's version alone: the index is in the transaction's log, which
// the same tx keeps writing through, and the commit installs it.
func TestOlderReaderLeavesUncommittedIndexDDLAlone(t *testing.T) {
	skipIfInMemory(t, "staleness counters model cross-process commits; not applicable in-memory")
	fx := newFixture(t)
	dbi := fx.DB.(*db)
	collIface, err := fx.CreateCollection(ctx, "docs")
	require.NoError(t, err)
	coll := collIface.(*collection)
	require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":1,"text":"alpha"}`)))

	rtx, err := dbi.btreeDB.BeginRead()
	require.NoError(t, err)
	sc := rtx.DiskSchemaCookie()
	require.NoError(t, rtx.Rollback())

	committed := coll.cur()
	wtx, err := fx.WriteTx(ctx)
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(wtx.Context(), IndexInfo{Name: "ft", Fields: []string{"text"}, Kind: IndexKindFulltext}))
	withIndex, err := coll.resolve(wtx.btreeReadTx())
	require.NoError(t, err)
	require.Len(t, withIndex.ftsIndexes, 1)
	require.True(t, committed == coll.cur(), "the index is the transaction's own until the commit")

	// Another process's schema change, noticed by a reader while the DDL is
	// in flight: the reader resolves the handle for its snapshot.
	modelPeerSchemaChange(dbi, sc)
	n, err := coll.Count(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, n)
	_, err = coll.Find(`{"$text":{"$search":"alpha"}}`).Count(ctx)
	assert.ErrorIs(t, err, ErrNoFulltextIndex, "the reader's snapshot has no full-text index yet")
	assert.True(t, committed == coll.cur(), "the reader replaced the committed head")

	// The writer keeps maintaining its index, and the commit makes it everyone's.
	require.NoError(t, coll.Insert(wtx.Context(), anyenc.MustParseJson(`{"id":2,"text":"alpha beta"}`)))
	require.NoError(t, wtx.Commit())
	assert.True(t, withIndex == coll.cur(), "the commit installed the writer's version")
	n, err = coll.Find(`{"$text":{"$search":"alpha"}}`).Count(ctx)
	require.NoError(t, err)
	assert.Equal(t, 2, n)
}

// TestFtsUpdate_LegacyLeadingGapLayout pins the upgrade path for a document
// whose first tokens come from an array element preceded by token-less
// elements: earlier builds shifted its positions by a gap per such element.
// An update of such a document rewrites it whole under the current layout —
// stored positions of the two layouts never mix — so phrases neither cross
// an element or field boundary nor go missing, and ^ anchors it afterwards.
// Untouched documents keep the old layout and merely fail to anchor.
func TestFtsUpdate_LegacyLeadingGapLayout(t *testing.T) {
	fx, c := ftsTestColl(t, "names", "body")
	defer fx.finish()
	fxi := c.loadFtsIndexes()[0]
	fxi.legacyLeadingGap = true
	insertJSON(t, c,
		`{"id":"u2","names":["","mario kart"],"body":"x"}`,
		`{"id":"u5","names":["","k"],"body":"m"}`,
		`{"id":"u6","names":["","a","b"],"body":"x"}`,
		`{"id":"u7","names":["","peach"],"body":"daisy"}`,
		`{"id":"keep","names":["","mario kart"],"body":"x"}`,
	)
	fxi.legacyLeadingGap = false

	find := func(search string) []string {
		ids, _ := collectIter(t, c.Find(map[string]any{"$text": map[string]any{"$search": search}}))
		return ids
	}
	// Old layout: the first token sits at position 100, so nothing anchors.
	assert.Empty(t, find("^mario"))
	assert.ElementsMatch(t, []string{"u2", "keep"}, find(`"mario kart"`))

	for _, j := range []string{
		`{"id":"u2","names":["","luigi kart"],"body":"x"}`,
		`{"id":"u5","names":["","k"],"body":"n"}`,
		`{"id":"u6","names":["","a","q"],"body":"x"}`,
		`{"id":"u7","names":["peach"],"body":"daisy bowser"}`,
	} {
		require.NoError(t, c.UpsertOne(ctx, anyenc.MustParseJson(j)))
	}
	assert.Equal(t, []string{"u2"}, find(`"luigi kart"`), "the phrase is whole after the rewrite")
	assert.Equal(t, []string{"u2"}, find("^luigi"))
	assert.Empty(t, find(`"k n"`), "no phrase across the field boundary")
	assert.Equal(t, []string{"u5"}, find("^k"))
	assert.Empty(t, find(`"a q"`), "no phrase across array elements")
	assert.Equal(t, []string{"u6"}, find("^a"))
	assert.Equal(t, []string{"u7"}, find("^peach"), "rewritten though the new version has no such array")
	assert.Equal(t, []string{"u7"}, find(`"daisy bowser"`), "the other fields too")
	assert.Equal(t, []string{"keep"}, find(`"mario kart"`))
	assert.Empty(t, find("^mario"), "an untouched old-layout document still does not anchor")
}

// TestFtsLeadingTokenlessFlag pins the shape that forces a whole rewrite on
// update: the document's first token from an array element preceded, in the
// same array, by token-less elements. Shapes earlier builds laid out the same
// way are not flagged, so their updates keep the cheap diff.
func TestFtsLeadingTokenlessFlag(t *testing.T) {
	fx, c := ftsTestColl(t, "title", "names", "body")
	defer fx.finish()
	fxi := c.loadFtsIndexes()[0]
	cases := []struct {
		doc  string
		want bool
	}{
		{`{"names":["","mario"]}`, true},
		{`{"title":"","names":["!!","","mario"]}`, true},
		{`{"title":"x","names":["","mario"]}`, false}, // tokens before the array
		{`{"names":[""],"body":"mario"}`, false},      // no later element yields tokens
		{`{"names":["",""],"body":"mario"}`, false},
		{`{"names":["mario",""]}`, false},
		{`{"names":[7,"mario"]}`, false}, // a number is skipped before the gap logic
		{`{"body":"mario"}`, false},
	}
	for _, tc := range cases {
		fxi.analyzeInto(nil, item{val: anyenc.MustParseJson(tc.doc)})
		assert.Equal(t, tc.want, fxi.leadingTokenless, tc.doc)
	}
}

// ftsPendingTerms are the terms whose postings the open write transaction has
// buffered: the ones its flush rewrites.
func ftsPendingTerms(fx *ftsIndex) []string {
	terms := []string{}
	for _, pc := range fx.pending.chunks {
		if len(pc.adds)+len(pc.dels) > 0 {
			terms = append(terms, pc.term)
		}
	}
	slices.Sort(terms)
	return slices.Compact(terms)
}

// ftsContents is what a full-text index stores, with the internal document ids
// replaced by the documents' own, so that two indexes can be compared.
type ftsContents struct {
	postings      map[string]fts.Posting // by term and document
	docLens       map[string]uint64
	docFreqs      map[string]uint64
	count, tokens uint64
}

// ftsReadContents reads the index whole. It fails on what no index may hold: a
// posting in the wrong chunk, out of order, twice, or of no document, an empty
// chunk, a document whose two mappings disagree, and lengths, frequencies and
// counters that are not what the postings add up to.
func ftsReadContents(t *testing.T, c *collection) ftsContents {
	fx := c.loadFtsIndexes()[0]
	res := ftsContents{postings: map[string]fts.Posting{}, docLens: map[string]uint64{}, docFreqs: map[string]uint64{}}
	docLens, docFreqs := map[string]uint64{}, map[string]uint64{} // counted in the postings
	require.NoError(t, c.db.doReadTx(ctx, func(tx *btree.ReadTx) error {
		scan := func(ns *btree.Namespace, f func(k, v []byte) error) error {
			cur := tx.NewCursor(ns)
			defer cur.Close()
			for err := cur.First(); ; err = cur.Next() {
				if err != nil || !cur.Valid() {
					return err
				}
				k, err := cur.Key()
				if err != nil {
					return err
				}
				v, err := cur.Value()
				if err != nil {
					return err
				}
				if err = f(k, v); err != nil {
					return err
				}
			}
		}
		docs := map[uint64]string{}
		if err := scan(fx.nsDocinfo, func(k, v []byte) error {
			if len(k) != 8 {
				return fmt.Errorf("document length under %x", k)
			}
			docID := binary.BigEndian.Uint64(k)
			id, err := tx.Get(fx.nsMap, ftsMapReverseKey(nil, docID))
			if err != nil {
				return fmt.Errorf("document %d has no id: %w", docID, err)
			}
			id = slices.Clone(id)
			fwd, err := tx.Get(fx.nsMap, ftsMapForwardKey(nil, id))
			if err != nil {
				return fmt.Errorf("document %x has no mapping: %w", id, err)
			}
			if n, _ := binary.Uvarint(fwd); n != docID {
				return fmt.Errorf("document %x maps to %d, not %d", id, n, docID)
			}
			docs[docID] = string(id)
			res.docLens[string(id)], _ = binary.Uvarint(v)
			return nil
		}); err != nil {
			return err
		}
		mappings := 0
		if err := scan(fx.nsMap, func(_, _ []byte) error { mappings++; return nil }); err != nil {
			return err
		}
		if mappings != 2*len(docs) {
			return fmt.Errorf("%d mappings for %d documents", mappings, len(docs))
		}
		if err := scan(fx.nsVocab, func(k, v []byte) error {
			res.docFreqs[string(k)], _ = binary.Uvarint(v)
			return nil
		}); err != nil {
			return err
		}
		var last uint64
		return scan(fx.nsPost, func(k, v []byte) error {
			ps, err := fts.DecodeChunk(nil, v)
			if err != nil {
				return err
			}
			if len(k) <= 8 || len(ps) == 0 {
				return fmt.Errorf("%d postings under %x", len(ps), k)
			}
			term, chunk := k[:len(k)-8], binary.BigEndian.Uint64(k[len(k)-8:])
			for i, p := range ps {
				id, ok := docs[p.DocID]
				if !ok || fts.ChunkID(p.DocID) != chunk || i > 0 && p.DocID <= last {
					return fmt.Errorf("posting of %q in chunk %d: document %d after %d, known %v", term, chunk, p.DocID, last, ok)
				}
				last = p.DocID
				p.DocID = 0
				res.postings[fmt.Sprintf("%q %x", term, id)] = p
				docLens[string(id)] += uint64(len(p.Positions))
				_, n := binary.Uvarint(term) // the key has the term's length first
				docFreqs[string(term[n:])]++
			}
			return nil
		})
	}))
	res.count, res.tokens = ftsReadMeta(t, c, ftsMetaCount), ftsReadMeta(t, c, ftsMetaTokens)

	var tokens uint64
	for _, n := range docLens {
		tokens += n
	}
	require.Equal(t, docLens, res.docLens, "the document lengths")
	require.Equal(t, docFreqs, res.docFreqs, "the document frequencies")
	require.Equal(t, uint64(len(docLens)), res.count, "the document count")
	require.Equal(t, tokens, res.tokens, "the token total")
	return res
}

// TestFtsUpdate_RewritesOnlyChangedTerms pins what an update costs: it rewrites
// the postings of the terms that came, went, moved or changed field, and leaves
// the others alone, whether or not the end of the text or the start of a later
// field moves. The exception here is the shape earlier builds laid out otherwise;
// TestFtsUpdate_RepairsAnIndexOfAnotherText has the other one.
// Either way the index ends up as a fresh one.
func TestFtsUpdate_RewritesOnlyChangedTerms(t *testing.T) {
	for _, tc := range []struct {
		name     string
		fields   []string
		old, new string
		want     []string
	}{
		{"a word appended", []string{"body"},
			`{"id":1,"body":"alpha beta gamma"}`, `{"id":1,"body":"alpha beta gamma delta"}`, []string{"delta"}},
		{"a word appended to repeated ones", []string{"body"},
			`{"id":1,"body":"alpha alpha"}`, `{"id":1,"body":"alpha alpha beta"}`, []string{"beta"}},
		{"the last word removed", []string{"body"},
			`{"id":1,"body":"alpha beta gamma"}`, `{"id":1,"body":"alpha beta"}`, []string{"gamma"}},
		{"a word replaced", []string{"body"},
			`{"id":1,"body":"alpha beta gamma"}`, `{"id":1,"body":"alpha delta gamma"}`, []string{"beta", "delta"}},
		{"a word inserted: the ones behind it move", []string{"body"},
			`{"id":1,"body":"alpha beta gamma"}`, `{"id":1,"body":"alpha delta beta gamma"}`, []string{"beta", "delta", "gamma"}},
		{"a later field the document does not have", []string{"body", "title"},
			`{"id":1,"body":"alpha beta gamma"}`, `{"id":1,"body":"alpha beta gamma delta"}`, []string{"delta"}},
		{"a middle field grows: only the later field moves", []string{"title", "body", "tags"},
			`{"id":1,"title":"mario kart","body":"alpha beta","tags":["red","blue"]}`,
			`{"id":1,"title":"mario kart","body":"alpha beta gamma","tags":["red","blue"]}`, []string{"blue", "gamma", "red"}},
		{"an array grows", []string{"tags"},
			`{"id":1,"tags":["red","blue"]}`, `{"id":1,"tags":["red","blue","green"]}`, []string{"green"}},
		{"the same position in another field", []string{"title", "body"},
			`{"id":1,"title":"alpha beta"}`, `{"id":1,"body":"alpha beta"}`, []string{"alpha", "beta"}},
		{"the same positions, a later one in another field", []string{"title", "body"},
			`{"id":1,"title":["alpha","alpha"]}`, `{"id":1,"title":"alpha","body":"alpha"}`, []string{"alpha"}},
		{"the same positions and fields, other counts", []string{"title", "body"},
			`{"id":1,"title":["alpha","alpha"],"body":"alpha"}`, `{"id":1,"title":"alpha","body":["alpha","alpha"]}`, []string{"alpha"}},
		{"the same position two fields on", []string{"title", "body", "tags"},
			`{"id":1,"title":"alpha","body":"beta"}`, `{"id":1,"title":"alpha","tags":["beta"]}`, []string{"beta"}},
		{"nothing indexed changed", []string{"body"},
			`{"id":1,"body":"alpha beta","n":1}`, `{"id":1,"body":"alpha beta","n":2}`, []string{}},
		{"the same words, one at another position", []string{"tags"},
			`{"id":1,"tags":["alpha beta","gamma"]}`, `{"id":1,"tags":["alpha","beta gamma"]}`, []string{"beta"}},
		{"a shape earlier builds laid out otherwise is rewritten whole", []string{"tags"},
			`{"id":1,"tags":["","red","blue"]}`, `{"id":1,"tags":["","red","blue","green"]}`, []string{"blue", "green", "red"}},
		{"and by an update of anything else", []string{"tags"},
			`{"id":1,"tags":["","red","blue"],"n":1}`, `{"id":1,"tags":["","red","blue"],"n":2}`, []string{"blue", "red"}},
		{"a document that takes that shape is not", []string{"tags"},
			`{"id":1,"tags":["red","blue"]}`, `{"id":1,"tags":["","red","blue","green"]}`, []string{"green"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fx, c := ftsTestColl(t, tc.fields...)
			defer fx.finish()
			insertJSON(t, c, tc.old)
			tx, err := fx.WriteTx(ctx)
			require.NoError(t, err)
			defer func() { _ = tx.Rollback() }()
			require.NoError(t, c.UpsertOne(tx.Context(), anyenc.MustParseJson(tc.new)))
			assert.Equal(t, tc.want, ftsPendingTerms(c.loadFtsIndexes()[0]))
			require.NoError(t, tx.Commit())

			fresh, fc := ftsTestColl(t, tc.fields...)
			defer fresh.finish()
			insertJSON(t, fc, tc.new)
			assert.Equal(t, ftsReadContents(t, fc), ftsReadContents(t, c))
		})
	}
}

// TestFtsUpdate_MatchesFreshIndex: random writes of documents with several
// indexed fields — words and array elements that come, go and move, fields that
// empty, vanish, fill and trade their text, documents deleted and put back —
// leave the index a fresh one of the same documents has. The documents lie in
// two postings chunks; odd seeds make the writes of a round in one transaction.
func TestFtsUpdate_MatchesFreshIndex(t *testing.T) {
	const docs = 6
	words := []string{"alpha", "beta", "gamma", "delta", "kart", "!!"}
	fields := []string{"title", "body", "tags", "note"}
	for seed := range int64(20) {
		t.Run(fmt.Sprintf("seed %d", seed), func(t *testing.T) {
			r := rand.New(rand.NewSource(seed))
			text := func() string {
				ws := make([]string, r.Intn(5))
				for i := range ws {
					ws[i] = words[r.Intn(len(words))]
				}
				return strings.Join(ws, " ")
			}
			setField := func(doc map[string]any, f string) {
				switch n := r.Intn(8); {
				case n == 0:
					delete(doc, f)
				case f == "tags":
					tags := make([]any, r.Intn(4))
					for i := range tags {
						tags[i] = text()
					}
					doc[f] = tags
				case n < 4 && doc[f] != nil:
					doc[f] = doc[f].(string) + " " + words[r.Intn(len(words))]
				default:
					doc[f] = text()
				}
			}
			put := func(ctx context.Context, c *collection, doc map[string]any) {
				js, err := json.Marshal(doc)
				require.NoError(t, err)
				require.NoError(t, c.UpsertOne(ctx, anyenc.MustParseJson(string(js))))
			}
			newDoc := func(id int) map[string]any {
				doc := map[string]any{"id": id}
				for _, f := range fields {
					setField(doc, f)
				}
				return doc
			}

			fx, c := ftsTestColl(t, fields...)
			defer fx.finish()
			// Move the id sequence up to the end of the first chunk.
			filler := make([]*anyenc.Value, fts.ChunkSize-docs/2)
			for i := range filler {
				filler[i] = anyenc.MustParseJson(fmt.Sprintf(`{"id":"filler %d","note":"filler"}`, i))
			}
			require.NoError(t, c.Insert(ctx, filler...))
			_, err := c.Find(nil).Delete(ctx)
			require.NoError(t, err)

			model := make([]map[string]any, docs)
			for id := range model {
				model[id] = newDoc(id)
				put(ctx, c, model[id])
			}
			write := func(ctx context.Context) {
				id := r.Intn(docs)
				switch n := r.Intn(12); {
				case model[id] == nil:
					model[id] = newDoc(id)
				case n == 0:
					model[id] = nil
					require.NoError(t, c.DeleteId(ctx, id))
					return
				case n < 5:
					// Text that changes field may keep its positions.
					model[id]["title"], model[id]["body"] = model[id]["body"], model[id]["title"]
				default:
					setField(model[id], fields[r.Intn(len(fields))])
				}
				put(ctx, c, model[id])
			}
			for round := range 4 {
				if seed%2 == 0 {
					for range 15 {
						write(ctx)
					}
				} else {
					tx, err := fx.WriteTx(ctx)
					require.NoError(t, err)
					for range 15 {
						write(tx.Context())
					}
					require.NoError(t, tx.Commit())
				}
				coll, err := fx.CreateCollection(ctx, fmt.Sprintf("fresh%d", round))
				require.NoError(t, err)
				require.NoError(t, coll.EnsureIndex(ctx, IndexInfo{Kind: IndexKindFulltext, Fields: fields}))
				for _, doc := range model {
					if doc != nil {
						put(ctx, coll.(*collection), doc)
					}
				}
				require.Equal(t, ftsReadContents(t, coll.(*collection)), ftsReadContents(t, c), "round %d", round)
			}
		})
	}
}

// ftsDocState returns the length the index holds for a document and the number of
// positions in its postings, whatever the terms' frequencies say.
func ftsDocState(t *testing.T, c *collection, docID uint64) (docLen, positions uint64) {
	fx := c.loadFtsIndexes()[0]
	require.NoError(t, c.db.doReadTx(ctx, func(tx *btree.ReadTx) error {
		n, _, err := ftsDocLenBuf(tx, fx.nsDocinfo, docID, nil)
		if err != nil {
			return err
		}
		docLen = uint64(n)
		cur := tx.NewCursor(fx.nsPost)
		defer cur.Close()
		for err = cur.First(); err == nil && cur.Valid(); err = cur.Next() {
			v, err := cur.Value()
			if err != nil {
				return err
			}
			ps, err := fts.DecodeChunk(nil, v)
			if err != nil {
				return err
			}
			for _, p := range ps {
				if p.DocID == docID {
					positions += uint64(len(p.Positions))
				}
			}
		}
		return err
	}))
	return docLen, positions
}

// TestFtsUpdate_RepairsAnIndexOfAnotherText: an index can hold something else
// for a document than the analysis of the stored document gives. A release
// up to v2.5.0 could lose postings when a process was killed, and an analyzer
// with newer Unicode tables finds words where the old one found none. When the
// stored length is another one too, the next update of the text indexes the
// document whole. Lost postings alone, with the length intact, go unnoticed.
func TestFtsUpdate_RepairsAnIndexOfAnotherText(t *testing.T) {
	// indexAs stores doc, and indexes it as if it were indexed.
	indexAs := func(t *testing.T, doc, indexed string) *collection {
		fx, c := ftsTestColl(t, "title", "body")
		t.Cleanup(fx.finish)
		// Another document with the words: the repair does not correct the
		// frequencies, and a term counted in no document is not looked up.
		insertJSON(t, c, doc, `{"id":"2","body":"gamma beta new sea sky"}`)
		wtx, err := fx.WriteTx(ctx)
		require.NoError(t, err)
		defer func() { _ = wtx.Rollback() }()
		require.NoError(t, c.db.doWriteTx(wtx.Context(), func(tx *btree.WriteTx) error {
			return c.loadFtsIndexes()[0].updateDoc(tx, item{val: anyenc.MustParseJson(doc)}, item{val: anyenc.MustParseJson(indexed)})
		}))
		require.NoError(t, wtx.Commit())
		return c
	}
	for _, tc := range []struct {
		name               string
		indexed, doc, next string // next is "" for a delete
		finds, misses      []string
		tokens             uint64
	}{
		{"words the index lost, the length changes",
			`{"id":"1","body":"alpha"}`, `{"id":"1","body":"alpha beta gamma"}`, `{"id":"1","body":"alpha beta gamma delta"}`,
			[]string{"beta", `"alpha beta gamma delta"`}, nil, 4},
		{"a word the index did not know, the length stays",
			`{"id":"1","body":"blue sky"}`, `{"id":"1","title":"new","body":"blue sky"}`, `{"id":"1","title":"new","body":"blue sea"}`,
			[]string{"^new", `"blue sea"`}, []string{"^blue", "sky"}, 3},
		{"a lost word, the same tokens in other fields",
			`{"id":"1","body":"blue sky"}`, `{"id":"1","title":"new","body":"blue sky"}`, `{"id":"1","title":["new","blue sky"]}`,
			[]string{"^new", `"blue sky"`}, []string{"^blue"}, 3},
		{"words the document does not have, the new length is the stored one",
			`{"id":"1","body":"beta alpha beta"}`, `{"id":"1","body":"alpha beta"}`, `{"id":"1","body":"alpha beta beta"}`,
			[]string{`"alpha beta beta"`, "^alpha"}, []string{"^beta"}, 3},
		{"the document loses its text",
			`{"id":"1","body":"alpha"}`, `{"id":"1","body":"alpha beta"}`, `{"id":"1"}`,
			nil, []string{"alpha", "beta"}, 0},
		{"the document is deleted",
			`{"id":"1","body":"alpha"}`, `{"id":"1","body":"alpha beta"}`, "",
			nil, []string{"alpha", "beta"}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := indexAs(t, tc.doc, tc.indexed)

			// An update that leaves the text alone does not hide the difference.
			lenBefore, posBefore := ftsDocState(t, c, 1)
			other := anyenc.MustParseJson(tc.doc)
			other.Set("n", anyenc.MustParseJson("1"))
			require.NoError(t, c.UpsertOne(ctx, other))
			docLen, positions := ftsDocState(t, c, 1)
			require.Equal(t, lenBefore, docLen)
			require.Equal(t, posBefore, positions)

			if tc.next == "" {
				require.NoError(t, c.DeleteId(ctx, "1"))
			} else {
				require.NoError(t, c.UpsertOne(ctx, anyenc.MustParseJson(tc.next)))
			}
			for _, search := range tc.finds {
				assert.Contains(t, ftsSearchIDs(t, c, search), "1", search)
			}
			for _, search := range tc.misses {
				assert.NotContains(t, ftsSearchIDs(t, c, search), "1", search)
			}
			docLen, positions = ftsDocState(t, c, 1)
			assert.Equal(t, tc.tokens, docLen, "the stored length")
			assert.Equal(t, tc.tokens, positions, "the positions in the postings")
			assert.Equal(t, tc.tokens+5, ftsReadMeta(t, c, ftsMetaTokens), "the token total")
		})
	}
	t.Run("a document without words leaves the index on any update", func(t *testing.T) {
		c := indexAs(t, `{"id":"1"}`, `{"id":"1","body":"alpha"}`)
		require.Equal(t, uint64(2), ftsReadMeta(t, c, ftsMetaCount))
		require.NoError(t, c.UpsertOne(ctx, anyenc.MustParseJson(`{"id":"1","n":1}`)))
		assert.Equal(t, uint64(1), ftsReadMeta(t, c, ftsMetaCount))
		assert.Equal(t, uint64(5), ftsReadMeta(t, c, ftsMetaTokens))
	})
}
