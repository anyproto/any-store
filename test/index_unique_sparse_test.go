package test

import (
	"fmt"
	"slices"
	"sort"
	"testing"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-store/v2/query"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestIndex_UniqueSparse_CompoundUnique(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"a", "b"}, Unique: true}))

	// Same a, different b — should succeed
	require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":1,"a":1,"b":1}`)))
	require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":2,"a":1,"b":2}`)))
	// Different a, same b — should succeed
	require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":3,"a":2,"b":1}`)))
	// Same a+b combo — should fail
	err = coll.Insert(ctx, anyenc.MustParseJson(`{"id":4,"a":1,"b":1}`))
	require.ErrorIs(t, err, anystore.ErrUniqueConstraint)

	assertCollCount(t, coll, 3)
	assertIndexLen(t, coll.GetIndexes()[0], 3)
}

func TestIndex_UniqueSparse_UpdateToNewValue(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"a"}, Unique: true}))

	require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":1,"a":1}`)))
	require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":2,"a":2}`)))

	// Update to a completely new unique value — should succeed
	require.NoError(t, coll.UpdateOne(ctx, anyenc.MustParseJson(`{"id":1,"a":99}`)))
	assertIndexLen(t, coll.GetIndexes()[0], 2)

	// Verify the old value is gone and new value is queryable
	count, err := coll.Find(`{"a":1}`).Count(ctx)
	require.NoError(t, err)
	assert.Equal(t, 0, count)

	count, err = coll.Find(`{"a":99}`).Count(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, count)
}

func TestIndex_UniqueSparse_UpdateSameValue(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"a"}, Unique: true}))

	require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":1,"a":1,"b":10}`)))

	// Update same doc keeping same unique value but changing other field — no self-conflict
	require.NoError(t, coll.UpdateOne(ctx, anyenc.MustParseJson(`{"id":1,"a":1,"b":20}`)))

	doc, err := coll.FindId(ctx, 1)
	require.NoError(t, err)
	assert.Equal(t, `{"id":1,"a":1,"b":20}`, doc.Value().String())
	assertIndexLen(t, coll.GetIndexes()[0], 1)
}

func TestIndex_UniqueSparse_UpsertDuplicate(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"a"}, Unique: true}))

	require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":1,"a":10}`)))
	require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":2,"a":20}`)))

	// Upsert existing doc with same id — should update (not conflict)
	require.NoError(t, coll.UpsertOne(ctx, anyenc.MustParseJson(`{"id":1,"a":30}`)))
	doc, err := coll.FindId(ctx, 1)
	require.NoError(t, err)
	assert.Equal(t, `{"id":1,"a":30}`, doc.Value().String())
	assertIndexLen(t, coll.GetIndexes()[0], 2)

	// Upsert new doc with value that conflicts with existing doc — should fail
	err = coll.UpsertOne(ctx, anyenc.MustParseJson(`{"id":3,"a":20}`))
	require.ErrorIs(t, err, anystore.ErrUniqueConstraint)
	assertCollCount(t, coll, 2)
}

func TestIndex_UniqueSparse_SparseQuery(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"a"}, Sparse: true}))

	// Mix of docs with and without the field
	require.NoError(t, coll.Insert(ctx,
		anyenc.MustParseJson(`{"id":1,"a":10}`),
		anyenc.MustParseJson(`{"id":2,"b":20}`),
		anyenc.MustParseJson(`{"id":3,"a":30}`),
		anyenc.MustParseJson(`{"id":4,"c":40}`),
		anyenc.MustParseJson(`{"id":5,"a":50}`),
	))

	// Only 3 docs have field "a"
	assertIndexLen(t, coll.GetIndexes()[0], 3)

	// Query for a specific value — should use index
	count, err := coll.Find(`{"a":10}`).Count(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, count)

	// Total collection count is 5
	assertCollCount(t, coll, 5)
}

func TestIndex_UniqueSparse_SparseUpdateFieldAppears(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"a"}, Sparse: true}))

	// Insert doc without field "a"
	require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":1,"b":5}`)))
	assertIndexLen(t, coll.GetIndexes()[0], 0)

	// Update to add field "a" — index should grow
	require.NoError(t, coll.UpdateOne(ctx, anyenc.MustParseJson(`{"id":1,"a":10,"b":5}`)))
	assertIndexLen(t, coll.GetIndexes()[0], 1)

	// Update to remove field "a" — index should shrink
	require.NoError(t, coll.UpdateOne(ctx, anyenc.MustParseJson(`{"id":1,"b":5}`)))
	assertIndexLen(t, coll.GetIndexes()[0], 0)
}

func TestIndex_UniqueSparse_SparseUniqueNoConflict(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"a"}, Sparse: true, Unique: true}))

	// Multiple docs without field "a" — all succeed (sparse skips them)
	require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":1}`)))
	require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":2}`)))
	require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":3}`)))

	// Doc with field "a" — success
	require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":4,"a":10}`)))
	// Another doc with same "a" value — should fail unique constraint
	err = coll.Insert(ctx, anyenc.MustParseJson(`{"id":5,"a":10}`))
	require.ErrorIs(t, err, anystore.ErrUniqueConstraint)

	// Different "a" value — success
	require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":6,"a":20}`)))

	assertCollCount(t, coll, 5) // 3 without field + 2 with field
	assertIndexLen(t, coll.GetIndexes()[0], 2)
}

func TestIndex_UniqueSparse_UniqueNestedField(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"meta.email"}, Unique: true}))

	require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":1,"meta":{"email":"a@b.com"}}`)))
	require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":2,"meta":{"email":"c@d.com"}}`)))

	// Duplicate nested value — should fail
	err = coll.Insert(ctx, anyenc.MustParseJson(`{"id":3,"meta":{"email":"a@b.com"}}`))
	require.ErrorIs(t, err, anystore.ErrUniqueConstraint)

	assertCollCount(t, coll, 2)
	assertIndexLen(t, coll.GetIndexes()[0], 2)
}

func TestIndex_UniqueSparse_BulkInsertPartialDuplicate(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"a"}, Unique: true}))

	require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":1,"a":1}`)))

	// Bulk insert where one doc duplicates an existing value
	err = coll.Insert(ctx,
		anyenc.MustParseJson(`{"id":2,"a":2}`),
		anyenc.MustParseJson(`{"id":3,"a":1}`), // duplicate of id:1
		anyenc.MustParseJson(`{"id":4,"a":4}`),
	)
	require.Error(t, err)

	// The whole batch should be rejected (transactional)
	assertCollCount(t, coll, 1)
	assertIndexLen(t, coll.GetIndexes()[0], 1)
}

func TestIndex_UniqueSparse_IndexLenMixedMutations(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"a"}}))
	idx := coll.GetIndexes()[0]

	// Insert 5 docs
	for i := 1; i <= 5; i++ {
		require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(fmt.Sprintf(`{"id":%d,"a":%d}`, i, i*10))))
	}
	assertIndexLen(t, idx, 5)

	// Delete 2 docs
	require.NoError(t, coll.DeleteId(ctx, 1))
	require.NoError(t, coll.DeleteId(ctx, 3))
	assertIndexLen(t, idx, 3)

	// Update 1 doc (change a value)
	require.NoError(t, coll.UpdateOne(ctx, anyenc.MustParseJson(`{"id":2,"a":99}`)))
	assertIndexLen(t, idx, 3)

	// Insert 3 more
	for i := 6; i <= 8; i++ {
		require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(fmt.Sprintf(`{"id":%d,"a":%d}`, i, i*10))))
	}
	assertIndexLen(t, idx, 6)

	// Delete all remaining
	for _, id := range []int{2, 4, 5, 6, 7, 8} {
		require.NoError(t, coll.DeleteId(ctx, id))
	}
	assertIndexLen(t, idx, 0)
}

func TestIndex_UniqueSparse_DropUniqueThenInsertDuplicate(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"a"}, Unique: true}))

	require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":1,"a":1}`)))

	// Duplicate fails while index exists
	err = coll.Insert(ctx, anyenc.MustParseJson(`{"id":2,"a":1}`))
	require.ErrorIs(t, err, anystore.ErrUniqueConstraint)

	// Drop the unique index
	require.NoError(t, coll.DropIndex(ctx, "a"))
	assert.Len(t, coll.GetIndexes(), 0)

	// Now the duplicate insert should succeed
	require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":2,"a":1}`)))
	assertCollCount(t, coll, 2)
}

func TestIndex_UniqueSparse_DeleteAndReinsert(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"a"}, Unique: true}))

	require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":1,"a":42}`)))

	// Delete the doc
	require.NoError(t, coll.DeleteId(ctx, 1))
	assertIndexLen(t, coll.GetIndexes()[0], 0)

	// Reinsert with same value — should succeed (slot is free)
	require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":2,"a":42}`)))
	assertIndexLen(t, coll.GetIndexes()[0], 1)
}

func TestIndex_UniqueSparse_CreateUniqueOnExistingDuplicates(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(t, err)

	// Insert docs with duplicate values first
	require.NoError(t, coll.Insert(ctx,
		anyenc.MustParseJson(`{"id":1,"a":5}`),
		anyenc.MustParseJson(`{"id":2,"a":5}`),
	))

	// Attempting to create unique index should fail
	err = coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"a"}, Unique: true})
	require.Error(t, err)

	// No index should have been created
	assert.Len(t, coll.GetIndexes(), 0)

	// Data is intact
	assertCollCount(t, coll, 2)
}

func TestIndex_UniqueSparse_SparseCompoundBothMissing(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"a", "b"}, Sparse: true}))

	// Only "a" present — not indexed (b missing)
	require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":1,"a":1}`)))
	// Only "b" present — not indexed (a missing)
	require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":2,"b":2}`)))
	// Both present — indexed
	require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":3,"a":1,"b":2}`)))
	// a is null — present, so indexed as (null, 2)
	require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":4,"a":null,"b":2}`)))

	assertIndexLen(t, coll.GetIndexes()[0], 2)
	assertCollCount(t, coll, 4)
}

func TestIndex_UniqueSparse_NonSparseNullIndexed(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"a"}}))

	// Non-sparse index indexes everything, including null/missing
	require.NoError(t, coll.Insert(ctx,
		anyenc.MustParseJson(`{"id":1,"a":null}`),
		anyenc.MustParseJson(`{"id":2}`),
		anyenc.MustParseJson(`{"id":3,"a":5}`),
	))

	assertIndexLen(t, coll.GetIndexes()[0], 3)
}

func TestIndex_UniqueSparse_SparseNullField(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"a"}, Sparse: true}))

	require.NoError(t, coll.Insert(ctx,
		anyenc.MustParseJson(`{"id":1,"a":null}`),
		anyenc.MustParseJson(`{"id":2,"a":10}`),
		anyenc.MustParseJson(`{"id":3}`),
	))

	// The missing-field doc is the only one left out
	assertIndexLen(t, coll.GetIndexes()[0], 2)
}

// --- Coverage tests from unique_array_coverage_test.go ---

// TestIndex_UniqueArray_Coverage_WithinDocDuplicates verifies that a single
// document containing duplicate values inside an array (e.g. x:["a","b","a"])
// does not produce a self-collision under a unique index. The within-doc
// dedup path in isUnique() should collapse duplicates before writing, leaving
// one index entry per distinct value.
func TestIndex_UniqueArray_Coverage_WithinDocDuplicates(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{
		Fields: []string{"x"},
		Unique: true,
	}))

	// Single doc with duplicate "a" inside the array — must not self-conflict.
	require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":1,"x":["a","b","a"]}`)))

	assertCollCount(t, coll, 1)
	idx := coll.GetIndexes()[0]

	// Expect exactly 3 entries on a 1-field index for an array of 3 elements
	// after within-doc dedup: "a", "b", and the array itself (serialized).
	// The array-as-a-whole entry is emitted as a canonical key by fillKeysBuf.
	// We only care that there's no unique violation AND that distinct scalar
	// values show up exactly once each.
	count, err := coll.Find(`{"x":"a"}`).Count(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, count, "x=a should match exactly one doc")

	count, err = coll.Find(`{"x":"b"}`).Count(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, count, "x=b should match exactly one doc")

	// And the index length should not blow past what a dedup'd array produces.
	n, err := idx.Len(ctx)
	require.NoError(t, err)
	// Two distinct scalar keys ("a","b") plus the array-as-a-whole canonical key.
	assert.Equal(t, 3, n, "expected 3 unique index entries after within-doc dedup")
}

// TestIndex_UniqueArray_Coverage_ScalarVsArrayCollision verifies MongoDB
// semantics: a unique index applies to every indexed key, so a scalar doc
// with x:"a" and an array doc with x:["a","b"] both produce a key "a"
// and must collide on the second insert.
func TestIndex_UniqueArray_Coverage_ScalarVsArrayCollision(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{
		Fields: []string{"x"},
		Unique: true,
	}))

	// Scalar insert: key "a" is written.
	require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":"d1","x":"a"}`)))

	// Array insert whose elements include "a" — must fail on key "a".
	err = coll.Insert(ctx, anyenc.MustParseJson(`{"id":"d2","x":["a","b"]}`))
	require.ErrorIs(t, err, anystore.ErrUniqueConstraint)

	// Only d1 is in the collection.
	assertCollCount(t, coll, 1)

	// And symmetric: array first, scalar second.
	coll2, err := fx.CreateCollection(ctx, "test2")
	require.NoError(t, err)
	require.NoError(t, coll2.EnsureIndex(ctx, anystore.IndexInfo{
		Fields: []string{"x"},
		Unique: true,
	}))
	require.NoError(t, coll2.Insert(ctx, anyenc.MustParseJson(`{"id":"d1","x":["a","b"]}`)))
	err = coll2.Insert(ctx, anyenc.MustParseJson(`{"id":"d2","x":"b"}`))
	require.ErrorIs(t, err, anystore.ErrUniqueConstraint)
	assertCollCount(t, coll2, 1)
}

// TestIndex_UniqueArray_Coverage_CompoundTrailingField verifies that a
// compound unique index on (a,b) respects the full tuple. Docs that share
// the first field but differ in the second must both be accepted; a
// re-insertion of an exact tuple must then fail.
func TestIndex_UniqueArray_Coverage_CompoundTrailingField(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{
		Fields: []string{"a", "b"},
		Unique: true,
	}))

	require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":1,"a":1,"b":2}`)))
	require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":2,"a":1,"b":3}`)))

	// Different id, but exact same (a,b) tuple as id:1 — must fail.
	err = coll.Insert(ctx, anyenc.MustParseJson(`{"id":3,"a":1,"b":2}`))
	require.ErrorIs(t, err, anystore.ErrUniqueConstraint)

	assertCollCount(t, coll, 2)
	assertIndexLen(t, coll.GetIndexes()[0], 2)
}

// TestIndex_UniqueArray_Coverage_BooleanField verifies that a unique index
// on a boolean field distinguishes TypeTrue from TypeFalse. Two docs with
// active:true must collide; one true + one false are both accepted.
func TestIndex_UniqueArray_Coverage_BooleanField(t *testing.T) {
	fx := newFixture(t)

	t.Run("two trues collide", func(t *testing.T) {
		coll, err := fx.CreateCollection(ctx, "test_bool_collision")
		require.NoError(t, err)
		require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{
			Fields: []string{"active"},
			Unique: true,
		}))

		require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":1,"active":true}`)))
		err = coll.Insert(ctx, anyenc.MustParseJson(`{"id":2,"active":true}`))
		require.ErrorIs(t, err, anystore.ErrUniqueConstraint)

		assertCollCount(t, coll, 1)
	})

	t.Run("true and false both accepted", func(t *testing.T) {
		coll, err := fx.CreateCollection(ctx, "test_bool_mix")
		require.NoError(t, err)
		require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{
			Fields: []string{"active"},
			Unique: true,
		}))

		require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":1,"active":true}`)))
		require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":2,"active":false}`)))

		assertCollCount(t, coll, 2)
		assertIndexLen(t, coll.GetIndexes()[0], 2)
	})
}

// --- Coverage tests from sparse_nested_coverage_test.go ---

// TestIndex_SparseNested_Coverage_MissingIntermediate verifies that when the
// intermediate path (meta) is null, a sparse index on meta.tags.name produces
// no index entries.
func TestIndex_SparseNested_Coverage_MissingIntermediate(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{
		Fields: []string{"meta.tags.name"},
		Sparse: true,
	}))

	// Intermediate path "meta" is null — entire leaf "meta.tags.name" is absent.
	require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":"p1","meta":null}`)))

	// Also try a document where the whole "meta" key is missing.
	require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":"p2"}`)))

	// And one where meta exists but tags is missing.
	require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":"p3","meta":{"x":1}}`)))

	// And one where tags is an array of objects but none have a "name" field.
	require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":"p4","meta":{"tags":[{"other":1}]}}`)))

	// A real hit so we also confirm the index otherwise works.
	require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":"p5","meta":{"tags":{"name":"go"}}}`)))

	assertCollCount(t, coll, 5)

	idx := coll.GetIndexes()[0]
	// Only p5's "go" entry should be in the index; p1..p4 all miss the leaf.
	// Note: p4's tags is an array of objects with only {"other":1} — the leaf
	// path "meta.tags.name" still resolves to nil, which sparse skips.
	n, err := idx.Len(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, n, "only p5 should have an index entry under sparse meta.tags.name")
}

// TestAudit12_SparseEmptyArray_* — focused edge-case audit for the
// interaction between a SPARSE index and an EMPTY ARRAY (e.g. {tags: []}).
//
// A sparse index skips a document only when the indexed field is MISSING
// (index.go writeKey/emitLeaf). An explicit null and an empty array both
// exist: null is written under the null key, the empty array under its
// whole-array key, which makes Find({tags:[]}) work via the index.
//
// These tests pin that: 0 entries for a missing field, exactly 1 entry for
// null and for an empty array.

// TestAudit12_SparseEmptyArray_QueryReturnsZero: per-element queries
// against an empty-array doc return 0 — the stored entry is the
// whole-empty-array key, not any element key. Find({tags:"anything"})
// cannot match. To FIND the empty-array doc, query with the empty
// array directly (Find({tags:[]})) — see the next test.
func TestAudit12_SparseEmptyArray_QueryReturnsZero(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "audit12_empty_arr_query")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{
		Name:   "ix_tags",
		Fields: []string{"tags"},
		Sparse: true,
	}))

	require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":1,"tags":[]}`)))

	assertIndexLen(t, coll.GetIndexes()[0], 1)

	for _, probe := range []string{`"anything"`, `"foo"`, `""`, `null`} {
		count, qerr := coll.Find(`{"tags":` + probe + `}`).Count(ctx)
		require.NoError(t, qerr, "probe %s", probe)
		assert.Equalf(t, 0, count,
			"Find({tags: %s}).Count must be 0 — empty-array doc holds whole-array key, "+
				"not element keys; no element lookup can match it.",
			probe)
	}

	assertCollCount(t, coll, 1)
}

// TestAudit12_SparseEmptyArray_EmptyArrayQueryable verifies the
// positive direction of TestAudit12_SparseEmptyArray_QueryReturnsZero:
// querying with the empty array literally (`Find({tags:[]})`) DOES
// match the empty-array doc via the index entry. This is the
// motivation for indexing empty arrays in the first place — without
// it, this query would never use the index.
func TestAudit12_SparseEmptyArray_EmptyArrayQueryable(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "audit12_empty_arr_findable")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{
		Name:   "ix_tags",
		Fields: []string{"tags"},
		Sparse: true,
	}))

	// Mix: one empty-array doc, one nonempty for contrast.
	require.NoError(t, coll.Insert(ctx,
		anyenc.MustParseJson(`{"id":"empty","tags":[]}`),
		anyenc.MustParseJson(`{"id":"nonempty","tags":["a","b"]}`),
	))

	// Querying for the empty array literally hits the whole-empty-array
	// index entry and returns the empty-array doc.
	n, err := coll.Find(`{"tags":[]}`).Count(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, n,
		"Find({tags:[]}) must find the empty-array doc via the index entry")

	ids := collectField(t, coll.Find(`{"tags":[]}`), "id")
	assert.Equal(t, []string{`"empty"`}, ids,
		"Iter must yield the empty-array doc exactly once")

	// Element queries still match the nonempty doc (sanity check).
	na, err := coll.Find(`{"tags":"a"}`).Count(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, na, "element query for 'a' matches the nonempty doc")
}

// TestAudit13_UniqueCompoundArray_* — focused edge-case audit for the
// most complex insert path: UNIQUE constraint + COMPOUND index + ARRAY
// dimension on the trailing field.
//
// Background — index.go::insertKeys around line 160:
//
//	for _, key := range idx.keysBuf {
//	    idx.fullKeyBuf = append(idx.fullKeyBuf[:0], key...)
//	    idx.fullKeyBuf = append(idx.fullKeyBuf, idKey...)
//
//	    if idx.info.Unique {
//	        var err error
//	        idx.seekBuf, err = tx.AppendSeekKey(idx.ns, key, idx.seekBuf[:0])
//	        if err == nil && bytes.HasPrefix(idx.seekBuf, key) {
//	            if !bytes.Equal(idx.seekBuf, idx.fullKeyBuf) {
//	                return ErrUniqueConstraint
//	            }
//	            continue // same doc, idempotent
//	        }
//	    }
//
//	    if err := tx.Put(idx.ns, idx.fullKeyBuf, entryValue); err != nil {
//	        return err
//	    }
//	    ...
//	}
//
// With a compound index on `Fields:["category","tags"]` where `tags` is an
// array, fillKeysBuf emits one key per array element PLUS a fall-through
// "whole array" key. The unique check above fires per-emitted-key, so a
// collision on ANY of the per-element compound tuples (e.g. (x,b)) rejects
// the whole insert — and because txErr propagates up to db.doWriteTx, the
// surrounding transaction rolls back, erasing any partial Put() from
// earlier in the loop.
//
// These tests pin:
//
//  1. NoCollision: docs whose compound tuples don't share any (cat,tag)
//     pair both insert. Every entry written must be IndexValueMultiKey
//     because the array dimension expands keysBuf > 1.
//  2. CollisionRejected: d2's per-element seek for (x,b) finds d1's
//     existing (x,b,d1) row; the prefix check fires → ErrUniqueConstraint.
//  3. CollisionRollsBack: d2's earlier successful Put for (x,b) — wait,
//     d2 hits the conflict on (x,b) immediately, so its FIRST emitted key
//     (x,b) is the one that errors. But d2 emits keys in array-iteration
//     order: tags=["b","c"] → first key (x,b) collides BEFORE (x,c) is
//     written. Either way, after rollback the namespace must contain ONLY
//     d1's entries — no orphaned d2 partial writes.
//  4. DifferentCategoriesNoCollide: same array element "b" but different
//     leading category — the compound prefix differs so no conflict.
//  5. IdempotentSelfReinsert: re-inserting the SAME (key, docId) tuple
//     hits the `continue` branch (seekBuf == fullKeyBuf). The user-facing
//     UpdateOne(d1) -> d1 short-circuits inside collection.update() via
//     anyencutil.Equal and never reaches insertKeys at all, so we ALSO
//     directly call insertKeys twice in a write-tx to truly exercise the
//     `continue` branch.
//  6. QueryFindByElement: confirms the unique compound + array index is
//     queryable per-element via the standard Find pipeline.

// TestAudit13_UniqueCompoundArray_CollisionRejected: d1 (x,[a,b]) succeeds;
// d2 (x,[b,c]) must fail with ErrUniqueConstraint because d2's per-element
// emit of (x,b,d2) collides with d1's existing (x,b,d1) row on the unique
// (category,tags) tuple.
func TestAudit13_UniqueCompoundArray_CollisionRejected(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "audit13_collision_rejected")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{
		Name:   "ix_cat_tags",
		Fields: []string{"category", "tags"},
		Unique: true,
	}))

	require.NoError(t, coll.Insert(ctx,
		anyenc.MustParseJson(`{"id":"d1","category":"x","tags":["a","b"]}`)))

	// d2 emits (x,b,d2) — seek finds (x,b,d1), prefix matches, docIds
	// differ → ErrUniqueConstraint.
	err = coll.Insert(ctx,
		anyenc.MustParseJson(`{"id":"d2","category":"x","tags":["b","c"]}`))
	require.ErrorIs(t, err, anystore.ErrUniqueConstraint,
		"compound (x,b) tuple must collide with d1 across docIds")
}

// TestAudit13_UniqueCompoundArray_DifferentCategoriesNoCollide: d1 (x,[b])
// + d2 (y,[b]). Different category → the compound prefix differs ((x,b) vs
// (y,b)) so the unique seek for d2's (y,b) finds nothing matching the
// (y,b) prefix → no conflict. Both succeed.
func TestAudit13_UniqueCompoundArray_DifferentCategoriesNoCollide(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "audit13_diff_categories")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{
		Name:   "ix_cat_tags",
		Fields: []string{"category", "tags"},
		Unique: true,
	}))

	// d1: (x, ["b"]) → entries (x,b,d1), (x,["b"],d1) = 2
	require.NoError(t, coll.Insert(ctx,
		anyenc.MustParseJson(`{"id":"d1","category":"x","tags":["b"]}`)))
	// d2: (y, ["b"]) → entries (y,b,d2), (y,["b"],d2) = 2.
	// Same tag value "b" but different leading "y" — unique tuple is the
	// FULL compound (category, tag), so no conflict.
	require.NoError(t, coll.Insert(ctx,
		anyenc.MustParseJson(`{"id":"d2","category":"y","tags":["b"]}`)))

	assertCollCount(t, coll, 2)
	idx := coll.GetIndexes()[0]
	// 2 entries per doc * 2 docs = 4 entries.
	assertIndexLen(t, idx, 4)

	// Verify both docs are queryable by the shared tag value, distinguished
	// by category.
	count, err := coll.Find(`{"category":"x","tags":"b"}`).Count(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, count, "(category=x, tags=b) must match only d1")
	count, err = coll.Find(`{"category":"y","tags":"b"}`).Count(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, count, "(category=y, tags=b) must match only d2")
}

// TestAudit13_UniqueCompoundArray_QueryFindByElement: insert d1, query
// Find({category:"x", tags:"a"}) → 1 doc; Find({category:"x", tags:"b"}) →
// 1 doc (same d1). Confirms the unique compound + array index is queryable
// per-element via the standard Find pipeline.
func TestAudit13_UniqueCompoundArray_QueryFindByElement(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "audit13_query")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{
		Name:   "ix_cat_tags",
		Fields: []string{"category", "tags"},
		Unique: true,
	}))

	require.NoError(t, coll.Insert(ctx,
		anyenc.MustParseJson(`{"id":"d1","category":"x","tags":["a","b"]}`)))

	// Query by first array element.
	count, err := coll.Find(`{"category":"x","tags":"a"}`).Count(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, count,
		"Find({category:x, tags:a}) must match d1 via the (x,a,d1) index entry")

	// Query by second array element — must match the SAME d1.
	count, err = coll.Find(`{"category":"x","tags":"b"}`).Count(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, count,
		"Find({category:x, tags:b}) must match d1 via the (x,b,d1) index entry")

	// Query by tag NOT present on d1 — must match nothing.
	count, err = coll.Find(`{"category":"x","tags":"z"}`).Count(ctx)
	require.NoError(t, err)
	assert.Equal(t, 0, count, "no doc has tags='z'")

	// Query by present tag but wrong category — compound prefix mismatch.
	count, err = coll.Find(`{"category":"y","tags":"a"}`).Count(ctx)
	require.NoError(t, err)
	assert.Equal(t, 0, count,
		"compound (category=y, tags=a) does not match d1's (x,a) tuple")
}

// ── Unique/sparse audit (act-05..12) ──
// act-05: Find().Update() enforces the unique constraint and rolls back.
// A matched doc whose indexed value is driven onto another doc's existing
// unique value funnels through collection.update -> insertBuf, whose unique
// check fires, returning ErrUniqueConstraint and rolling back the whole tx.
// ModifyResult is {Matched:1, Modified:0}; both old values stay queryable.
//
// REVEALS BUG: ErrUniqueConstraint IS returned (Matched==1, Modified==0), but
// the doc's DATA ROW write is partially committed instead of rolled back. Root
// cause: query.Update's deferred iterator.Close() calls tx.Commit() on the
// shared write tx before the error-path tx.Rollback() can run, committing the
// half-applied update (data row changed to a:1, index insert failed) and
// leaving data+index inconsistent. The asserted behavior below is the correct
// (rollback) behavior; it fails against the current code.
func TestIndex_Maintenance_FindUpdateUniqueConstraintEnforced(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"a"}, Unique: true}))
	require.NoError(t, coll.Insert(ctx,
		anyenc.MustParseJson(`{"id":1,"a":1}`),
		anyenc.MustParseJson(`{"id":2,"a":2}`),
	))

	res, err := coll.Find(`{"a":2}`).Update(ctx, `{"$set":{"a":1}}`)
	require.ErrorIs(t, err, anystore.ErrUniqueConstraint)
	// matched before the constraint check fired; nothing committed.
	assert.Equal(t, 1, res.Matched)
	assert.Equal(t, 0, res.Modified)

	// doc 2 byte-for-byte unchanged.
	doc2, err := coll.FindId(ctx, 2)
	require.NoError(t, err)
	assert.Equal(t, `{"id":2,"a":2}`, doc2.Value().String())

	// both old values still queryable through the index.
	assertQueryCount(t, coll.Find(`{"a":1}`), 1)
	assertQueryCount(t, coll.Find(`{"a":2}`), 1)
	assertIndexLen(t, coll.GetIndexes()[0], 2)
}

// act-06: Non-sparse UNIQUE index: a second missing/null-field doc collides on
// the shared 'null' key; the sparse+unique variant allows multiple missing docs.
func TestIndex_UniqueSparse_NonSparseUniqueNullCollision(t *testing.T) {
	fx := newFixture(t)

	t.Run("non-sparse collides on null", func(t *testing.T) {
		coll, err := fx.CreateCollection(ctx, "nonsparse")
		require.NoError(t, err)
		require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"a"}, Unique: true}))

		require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":1,"a":5}`)))
		// first missing-field doc -> first 'null' key, ok.
		require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":2,"b":1}`)))
		// second missing-field doc -> collides on the shared 'null' key.
		require.ErrorIs(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":3,"c":1}`)), anystore.ErrUniqueConstraint)
		// explicit null also marshals to the same 'null' key -> collides.
		require.ErrorIs(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":4,"a":null}`)), anystore.ErrUniqueConstraint)

		assertCollCount(t, coll, 2)
		assertIndexLen(t, coll.GetIndexes()[0], 2)
	})

	t.Run("sparse-unique allows multiple missing, holds null unique", func(t *testing.T) {
		coll, err := fx.CreateCollection(ctx, "sparse")
		require.NoError(t, err)
		require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"a"}, Sparse: true, Unique: true}))

		// missing-field docs emit no entry and coexist freely.
		require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":2,"b":1}`)))
		require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":3,"c":1}`)))
		// an explicit null is a value: the first takes the 'null' key, the
		// second collides on it.
		require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":4,"a":null}`)))
		require.ErrorIs(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":5,"a":null}`)), anystore.ErrUniqueConstraint)

		assertCollCount(t, coll, 3)
		assertIndexLen(t, coll.GetIndexes()[0], 1)
	})
}

// act-07: EnsureIndex unique backfill fails on pre-existing missing-field
// duplicates (non-sparse), but the sparse variant succeeds with an empty index.
func TestIndex_UniqueSparse_CreateUniqueOnNullDuplicatesFailsButSparseSucceeds(t *testing.T) {
	fx := newFixture(t)

	t.Run("non-sparse backfill fails and registers no index", func(t *testing.T) {
		coll, err := fx.CreateCollection(ctx, "nonsparse")
		require.NoError(t, err)
		// neither doc has field "a".
		require.NoError(t, coll.Insert(ctx,
			anyenc.MustParseJson(`{"id":1,"b":1}`),
			anyenc.MustParseJson(`{"id":2,"c":2}`),
		))

		err = coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"a"}, Unique: true})
		require.ErrorIs(t, err, anystore.ErrUniqueConstraint)
		// backfill rolled back fully: no index registered, data intact.
		assert.Len(t, coll.GetIndexes(), 0)
		assertCollCount(t, coll, 2)
	})

	t.Run("sparse-unique backfill succeeds empty", func(t *testing.T) {
		coll, err := fx.CreateCollection(ctx, "sparse")
		require.NoError(t, err)
		require.NoError(t, coll.Insert(ctx,
			anyenc.MustParseJson(`{"id":1,"b":1}`),
			anyenc.MustParseJson(`{"id":2,"c":2}`),
		))

		require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"a"}, Sparse: true, Unique: true}))
		require.Len(t, coll.GetIndexes(), 1)
		// missing fields write zero 'null' keys -> empty index.
		assertIndexLen(t, coll.GetIndexes()[0], 0)
	})
}

// act-08: Compound UNIQUE update-to-duplicate fails and rolls back the doc and
// both index entries, restoring the (1,2,id2) entry with no orphan (1,1,id2).
func TestIndex_UniqueSparse_CompoundUpdateToDuplicateRollback(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"a", "b"}, Unique: true}))
	require.NoError(t, coll.Insert(ctx,
		anyenc.MustParseJson(`{"id":1,"a":1,"b":1}`),
		anyenc.MustParseJson(`{"id":2,"a":1,"b":2}`),
	))

	// drive (1,2) onto the existing (1,1) -> compound collision.
	err = coll.UpdateOne(ctx, anyenc.MustParseJson(`{"id":2,"a":1,"b":1}`))
	require.ErrorIs(t, err, anystore.ErrUniqueConstraint)

	// doc 2 byte-for-byte unchanged.
	doc2, err := coll.FindId(ctx, 2)
	require.NoError(t, err)
	assert.Equal(t, `{"id":2,"a":1,"b":2}`, doc2.Value().String())

	assertIndexLen(t, coll.GetIndexes()[0], 2)
	// only id:1 has (1,1); old (1,2) entry restored (proving no orphan + insert undone).
	assertQueryCount(t, coll.Find(`{"a":1,"b":1}`), 1)
	assertQueryCount(t, coll.Find(`{"a":1,"b":2}`), 1)
}

// act-09: Sparse+unique: removing the field via update frees the unique slot.
func TestIndex_UniqueSparse_SparseUniqueUpdateFreesSlot(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"a"}, Sparse: true, Unique: true}))
	require.NoError(t, coll.Insert(ctx,
		anyenc.MustParseJson(`{"id":1,"a":10}`),
		anyenc.MustParseJson(`{"id":2,"b":1}`),
	))
	// only doc1 (a=10) is indexed; doc2 (missing a) is not.
	assertIndexLen(t, coll.GetIndexes()[0], 1)

	// (1) doc2 cannot claim 10 while doc1 holds it.
	err = coll.UpdateOne(ctx, anyenc.MustParseJson(`{"id":2,"a":10}`))
	require.ErrorIs(t, err, anystore.ErrUniqueConstraint)
	assertIndexLen(t, coll.GetIndexes()[0], 1) // rollback-safe.

	// (2) drop the sparse field from doc1, freeing the unique value 10.
	require.NoError(t, coll.UpdateOne(ctx, anyenc.MustParseJson(`{"id":1,"b":9}`)))
	assertIndexLen(t, coll.GetIndexes()[0], 0)

	// (3) doc2 can now claim 10.
	require.NoError(t, coll.UpdateOne(ctx, anyenc.MustParseJson(`{"id":2,"a":10}`)))
	assertIndexLen(t, coll.GetIndexes()[0], 1)

	collectIds := func(q anystore.Query) []string {
		iter, iterErr := q.Iter(ctx)
		require.NoError(t, iterErr)
		defer func() { _ = iter.Close() }()
		var ids []string
		for iter.Next() {
			doc, docErr := iter.Doc()
			require.NoError(t, docErr)
			ids = append(ids, doc.Value().Get("id").String())
		}
		require.NoError(t, iter.Err())
		return ids
	}
	assertQueryCount(t, coll.Find(`{"a":10}`), 1)
	assert.Equal(t, []string{"2"}, collectIds(coll.Find(`{"a":10}`)))
}

// act-10: Find().Update() over multiple docs rolls back atomically when a later
// doc collides; no doc updated earlier in the loop is committed.
//
// REVEALS BUG: same partial-commit defect as act-05. ErrUniqueConstraint is
// returned, but the earlier-in-loop doc (id:1, u 1->100) is committed instead
// of rolled back, and the index is left with 2 entries instead of 3. The
// asserted atomic-rollback behavior is correct; it fails against current code.
func TestIndex_UniqueSparse_FindUpdateMultiDocCollisionRollsBack(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"u"}, Unique: true}))
	require.NoError(t, coll.Insert(ctx,
		anyenc.MustParseJson(`{"id":1,"grp":1,"u":1}`),
		anyenc.MustParseJson(`{"id":2,"grp":1,"u":2}`),
		anyenc.MustParseJson(`{"id":3,"grp":2,"u":100}`),
	))

	// id:1 increments u 1->100, colliding with id:3.u==100.
	_, err = coll.Find(`{"grp":1}`).Update(ctx, `{"$inc":{"u":99}}`)
	require.ErrorIs(t, err, anystore.ErrUniqueConstraint)

	// no partial commit: every doc reverted / untouched.
	doc1, err := coll.FindId(ctx, 1)
	require.NoError(t, err)
	assert.Equal(t, `{"id":1,"grp":1,"u":1}`, doc1.Value().String())

	doc2, err := coll.FindId(ctx, 2)
	require.NoError(t, err)
	assert.Equal(t, `{"id":2,"grp":1,"u":2}`, doc2.Value().String())

	doc3, err := coll.FindId(ctx, 3)
	require.NoError(t, err)
	assert.Equal(t, float64(100), doc3.Value().GetFloat64("u"))

	assertIndexLen(t, coll.GetIndexes()[0], 3)
}

// act-11: Unique ARRAY index: cross-doc element collision, then delete + reinsert
// frees the blocked value.
func TestIndex_UniqueSparse_UniqueArrayCollisionThenDeleteReinsert(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"x"}, Unique: true}))

	// (1) id:1 -> 3 entries: "a","b",["a","b"].
	require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":1,"x":["a","b"]}`)))
	assertIndexLen(t, coll.GetIndexes()[0], 3)

	// (2) id:2 shares element "b" -> ErrUniqueConstraint, nothing committed.
	require.ErrorIs(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":2,"x":["b","c"]}`)), anystore.ErrUniqueConstraint)
	assertIndexLen(t, coll.GetIndexes()[0], 3)
	assertCollCount(t, coll, 1)

	// (3) deleting id:1 removes ALL its per-element entries.
	require.NoError(t, coll.DeleteId(ctx, 1))
	assertIndexLen(t, coll.GetIndexes()[0], 0)

	// (4) the previously-blocked array now inserts cleanly.
	require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":2,"x":["b","c"]}`)))
	assertIndexLen(t, coll.GetIndexes()[0], 3)

	assertQueryCount(t, coll.Find(`{"x":"a"}`), 0)
	assertQueryCount(t, coll.Find(`{"x":"c"}`), 1)
	assertQueryCount(t, coll.Find(`{"x":"b"}`), 1)
}

// act-12: Sparse COMPOUND index, array leading field + missing trailing field
// => ZERO entries (no partial multikey leak from the started array branch).
func TestIndex_UniqueSparse_SparseCompoundArrayLeadMissingTrail(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"a", "b"}, Sparse: true}))

	// array lead, trailing field b missing -> every branch hits the sparse guard.
	require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":1,"a":[1,2],"c":9}`)))
	assertIndexLen(t, coll.GetIndexes()[0], 0)

	// both present -> 3 entries: (1,7),(2,7),([1,2],7).
	require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":2,"a":[1,2],"b":7}`)))
	assertIndexLen(t, coll.GetIndexes()[0], 3)

	// id:1 is absent from the sparse (a,b) index (its b is missing), but it still
	// MATCHES any query that doesn't require b — its a=[1,2] contains 1. The
	// planner must therefore not seek the sparse index for a b-unconstrained query,
	// or it would silently drop id:1.
	collectIds := func(q anystore.Query) []string {
		iter, iterErr := q.Iter(ctx)
		require.NoError(t, iterErr)
		defer func() { _ = iter.Close() }()
		var ids []string
		for iter.Next() {
			doc, docErr := iter.Doc()
			require.NoError(t, docErr)
			ids = append(ids, doc.Value().Get("id").String())
		}
		require.NoError(t, iter.Err())
		sort.Strings(ids)
		return ids
	}
	assertQueryCount(t, coll.Find(`{"a":1,"b":7}`), 1)
	assert.Equal(t, []string{"2"}, collectIds(coll.Find(`{"a":1,"b":7}`)))
	assertQueryCount(t, coll.Find(`{"a":2,"b":7}`), 1)
	// b is unconstrained, so the sparse (a,b) index is ineligible and both docs
	// (which each contain a=1) are returned via a complete plan.
	assertQueryCount(t, coll.Find(`{"a":1}`), 2)
	assert.Equal(t, []string{"1", "2"}, collectIds(coll.Find(`{"a":1}`)))
}

// A unique sparse index is backfilled by EnsureIndex over documents already
// in the collection: an explicit null is a value there too, so two of them
// collide while documents missing the field coexist.
func TestIndex_UniqueSparse_BackfillNulls(t *testing.T) {
	t.Run("two missing fields backfill", func(t *testing.T) {
		fx := newFixture(t)
		coll, err := fx.CreateCollection(ctx, "missing")
		require.NoError(t, err)
		require.NoError(t, coll.Insert(ctx,
			anyenc.MustParseJson(`{"id":1,"b":1}`),
			anyenc.MustParseJson(`{"id":2,"b":2}`),
			anyenc.MustParseJson(`{"id":3,"a":7}`),
		))
		require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Name: "a", Fields: []string{"a"}, Unique: true, Sparse: true}))
		assertIndexLen(t, coll.GetIndexes()[0], 1)
	})

	t.Run("two explicit nulls backfill", func(t *testing.T) {
		fx := newFixture(t)
		coll, err := fx.CreateCollection(ctx, "nulls")
		require.NoError(t, err)
		require.NoError(t, coll.Insert(ctx,
			anyenc.MustParseJson(`{"id":1,"a":null}`),
			anyenc.MustParseJson(`{"id":2,"a":null}`),
		))
		err = coll.EnsureIndex(ctx, anystore.IndexInfo{Name: "a", Fields: []string{"a"}, Unique: true, Sparse: true})
		require.ErrorIs(t, err, anystore.ErrUniqueConstraint)
		// The failed EnsureIndex leaves no index behind.
		assert.Empty(t, coll.GetIndexes())
		assertCollCount(t, coll, 2)
	})

	t.Run("one explicit null backfills", func(t *testing.T) {
		fx := newFixture(t)
		coll, err := fx.CreateCollection(ctx, "one")
		require.NoError(t, err)
		require.NoError(t, coll.Insert(ctx,
			anyenc.MustParseJson(`{"id":1,"a":null}`),
			anyenc.MustParseJson(`{"id":2}`),
			anyenc.MustParseJson(`{"id":3,"a":5}`),
		))
		require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Name: "a", Fields: []string{"a"}, Unique: true, Sparse: true}))
		assertIndexLen(t, coll.GetIndexes()[0], 2)
		require.ErrorIs(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":4,"a":null}`)), anystore.ErrUniqueConstraint)
	})
}

// a unique COMPOUND sparse index with a null component. The key is
// (null, b): it is unique on the pair, and a document missing either field
// emits no key at all. Also with a reverse field.
func TestIndex_UniqueSparse_CompoundNullComponent(t *testing.T) {
	for _, fields := range [][]string{{"a", "b"}, {"a", "-b"}, {"-a", "b"}} {
		t.Run(fmt.Sprint(fields), func(t *testing.T) {
			fx := newFixture(t)
			coll, err := fx.CreateCollection(ctx, "c")
			require.NoError(t, err)
			require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Name: "ab", Fields: fields, Unique: true, Sparse: true}))

			// (null, 1) and (null, 2) differ.
			require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":1,"a":null,"b":1}`)))
			require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":2,"a":null,"b":2}`)))
			// (null, 1) repeats.
			require.ErrorIs(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":3,"a":null,"b":1}`)), anystore.ErrUniqueConstraint)
			// (null, null) once.
			require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":4,"a":null,"b":null}`)))
			require.ErrorIs(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":5,"a":null,"b":null}`)), anystore.ErrUniqueConstraint)
			// b missing: no key, so any number of them coexist.
			require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":6,"a":null}`)))
			require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":7,"a":null}`)))
			// a missing: likewise.
			require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":8,"b":null}`)))
			require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":9,"b":null}`)))

			assertIndexLen(t, coll.GetIndexes()[0], 3)
			assertCollCount(t, coll, 7)
		})
	}
}

func TestIndex_Sparse_ElemMatchNePresence(t *testing.T) {
	for _, idxFields := range [][]string{{"a.b"}, {"-a.b"}, {"a.b", "a.e"}, {"k", "a.b"}} {
		t.Run(fmt.Sprint(idxFields), func(t *testing.T) {
			fx := newFixture(t)
			coll, err := fx.CreateCollection(ctx, "indexed")
			require.NoError(t, err)
			oracle, err := fx.CreateCollection(ctx, "oracle")
			require.NoError(t, err)

			insertBoth := func(raw string) {
				doc := anyenc.MustParseJson(raw)
				require.NoError(t, coll.Insert(ctx, doc))
				require.NoError(t, oracle.Insert(ctx, doc))
			}

			// Filler docs missing "a.b" and "a.e" so the sparse index stays
			// small and wins CBO whenever GuaranteesPresence permits it.
			for i := 0; i < 60; i++ {
				insertBoth(fmt.Sprintf(`{"id":"f_%02d","k":1,"x":%d}`, i, i))
			}
			// Match set and non-match set deliberately have different sizes so
			// Count cannot agree by coincidence; "a.e" shares array "a" with
			// "a.b" and is missing on element 1 of d1/d2 so {"a.b", "a.e"}
			// omits element 1's all-missing key too, while d0 lacks "a.b" in
			// every element so {"k", "a.b"} omits d0 completely.
			insertBoth(`{"id":"d0","k":1,"a":[{"c":2}]}`)
			insertBoth(`{"id":"d1","k":1,"a":[{"b":1,"e":1},{"c":2}]}`)
			insertBoth(`{"id":"d2","k":1,"a":[{"b":1,"e":1},{"d":3}]}`)
			insertBoth(`{"id":"d3","k":1,"a":[{"b":1,"e":1}]}`)
			insertBoth(`{"id":"d4","k":1,"a":[{"b":2,"e":1},{"c":2}]}`)

			require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{
				Name:   "idx_sparse",
				Fields: idxFields,
				Sparse: true,
			}))

			collectIDs := func(c anystore.Collection, q string) []string {
				it, err := c.Find(q).Iter(ctx)
				require.NoError(t, err)
				defer func() { _ = it.Close() }()
				var ids []string
				for it.Next() {
					d, err := it.Doc()
					require.NoError(t, err)
					ids = append(ids, d.Value().GetString("id"))
				}
				require.NoError(t, it.Err())
				slices.Sort(ids)
				return ids
			}

			// Unsound for sparse index: $ne inside $elemMatch is satisfied by
			// an element missing "b" (and "e"), which the sparse index omits.
			for _, tc := range []struct {
				q    string
				want []string
			}{
				{`{"k":1,"a.b":{"$exists":true},"a.e":{"$exists":true},"a":{"$elemMatch":{"b":{"$ne":1}}}}`, []string{"d1", "d2", "d4"}},
				{`{"k":1,"a.e":{"$exists":true},"a":{"$all":[{"$elemMatch":{"b":{"$exists":true}}},{"$elemMatch":{"b":{"$ne":1}}}]}}`, []string{"d1", "d2", "d4"}},
				{`{"k":1,"a":{"$elemMatch":{"b":{"$ne":1}}}}`, []string{"d0", "d1", "d2", "d4"}},
			} {
				explain, err := coll.Find(tc.q).Explain(ctx)
				require.NoError(t, err)
				assert.NotContains(t, explain.Sql, "idx_sparse", "must not use sparse index for %s: %s", tc.q, explain.Sql)

				want := collectIDs(oracle, tc.q)
				require.Equal(t, tc.want, want, tc.q)
				assert.Equal(t, want, collectIDs(coll, tc.q), tc.q)

				wantCnt, err := oracle.Find(tc.q).Count(ctx)
				require.NoError(t, err)
				gotCnt, err := coll.Find(tc.q).Count(ctx)
				require.NoError(t, err)
				assert.Equal(t, wantCnt, gotCnt, tc.q)
			}

			// Sound for sparse index: the same $elemMatch branch guarantees "b"
			// is present on the witness element, so the sparse index holds a
			// key with b != 1 for every matching document ("d4" only).
			for _, q := range []string{
				`{"k":1,"a.e":{"$exists":true},"a":{"$elemMatch":{"b":{"$exists":true,"$ne":1}}}}`,
				`{"k":1,"a.e":{"$exists":true},"a":{"$all":[{"$elemMatch":{"c":2}},{"$elemMatch":{"b":{"$exists":true,"$ne":1}}}]}}`,
			} {
				explain, err := coll.Find(q).Explain(ctx)
				require.NoError(t, err)
				assert.Contains(t, explain.Sql, "idx_sparse", "sparse index must remain eligible for %s: %s", q, explain.Sql)

				want := collectIDs(oracle, q)
				require.Equal(t, []string{"d4"}, want)
				assert.Equal(t, want, collectIDs(coll, q), q)

				wantCnt, err := oracle.Find(q).Count(ctx)
				require.NoError(t, err)
				gotCnt, err := coll.Find(q).Count(ctx)
				require.NoError(t, err)
				assert.Equal(t, wantCnt, gotCnt, q)
			}
		})
	}
}

/*
Index/Planner tests inspired by SQLite: concurrent access patterns
Test scenario:
Tests concurrent goroutine access with indexes — parallel reads,
reads during writes, concurrent queries on indexed fields, and
concurrent inserts with unique index constraint enforcement.
These tests verify our custom index and query planner implementation.
While inspired by SQLite test patterns, our system has a different
architecture (document-oriented with weight-based planner vs SQL VDBE).
*/

// A document built in Go can hold a field or an array element as a nil
// *anyenc.Value (Set("tag", nil)). It marshals as null, and every write
// stores and indexes it as that null: a sparse index holds the document
// (IndexInfo.Sparse: the index holds exactly the documents matching
// {$exists: true}), a unique one holds the null unique, and a plan over the
// index finds what a full scan of the stored documents finds.

// goNilDoc builds {"id": id, field: nil} in an arena of its own.
func goNilDoc(id int, field string) *anyenc.Value {
	a := &anyenc.Arena{}
	d := a.NewObject()
	d.Set("id", a.NewNumberInt(id))
	d.Set(field, nil)
	return d
}

// holdsGoNil reports whether the object v has field key holding a Go nil.
func holdsGoNil(v *anyenc.Value, key string) bool {
	obj, err := v.Object()
	if err != nil {
		return false
	}
	found := false
	obj.Visit(func(k []byte, f *anyenc.Value) {
		if string(k) == key && f == nil {
			found = true
		}
	})
	return found
}

// sortedIds returns the integer ids q finds, sorted.
func sortedIds(t *testing.T, q anystore.Query) []int {
	t.Helper()
	ids := collectIds(t, q)
	slices.Sort(ids)
	return ids
}

// nilTwin is a collection with one index and its twin without indexes: a
// query on the twin is a full scan of the documents both hold.
type nilTwin struct {
	idx, scan anystore.Collection
	index     string
}

func newNilTwin(t *testing.T, info anystore.IndexInfo) *nilTwin {
	t.Helper()
	fx := newFixture(t)
	idx, err := fx.CreateCollection(ctx, "indexed")
	require.NoError(t, err)
	require.NoError(t, idx.EnsureIndex(ctx, info))
	scan, err := fx.CreateCollection(ctx, "scan")
	require.NoError(t, err)
	return &nilTwin{idx: idx, scan: scan, index: idx.GetIndexes()[0].Info().Name}
}

func (tw *nilTwin) insert(t *testing.T, docs ...*anyenc.Value) {
	t.Helper()
	for _, d := range docs {
		require.NoError(t, tw.idx.Insert(ctx, d))
		require.NoError(t, tw.scan.Insert(ctx, d))
	}
}

// agree asserts that filter finds the same documents, and counts as many,
// on the indexed collection as the full scan of the twin does. With
// viaIndex, the indexed collection's plan uses the index.
func (tw *nilTwin) agree(t *testing.T, filter string, viaIndex bool) {
	t.Helper()
	q := tw.idx.Find(filter).IndexHint(anystore.IndexHint{IndexName: tw.index, Boost: 1_000_000})
	if viaIndex {
		ex, err := q.Explain(ctx)
		require.NoError(t, err)
		used := false
		for _, ie := range ex.Indexes {
			used = used || ie.Name == tw.index && ie.Used
		}
		require.True(t, used, "%s: plan does not use %s:\n%s", filter, tw.index, ex.Plan)
	}
	want := sortedIds(t, tw.scan.Find(filter))
	assert.Equal(t, want, sortedIds(t, q), filter)
	n, err := q.Count(ctx)
	require.NoError(t, err)
	assert.Equal(t, len(want), n, filter)
}

func TestIndex_UniqueSparse_GoNilField(t *testing.T) {
	for _, unique := range []bool{true, false} {
		t.Run(fmt.Sprintf("unique=%v", unique), func(t *testing.T) {
			tw := newNilTwin(t, anystore.IndexInfo{Name: "tag", Fields: []string{"tag"}, Unique: unique, Sparse: true})
			d := goNilDoc(1, "tag")
			tw.insert(t, d, anyenc.MustParseJson(`{"id":2}`), anyenc.MustParseJson(`{"id":3,"tag":"x"}`))
			assert.True(t, holdsGoNil(d, "tag"), "the caller's document keeps its nil")

			doc, err := tw.idx.FindId(ctx, 1)
			require.NoError(t, err)
			assert.Equal(t, `{"id":1,"tag":null}`, doc.Value().String())
			assertIndexLen(t, tw.idx.GetIndexes()[0], 2)

			if unique {
				require.ErrorIs(t, tw.idx.Insert(ctx, anyenc.MustParseJson(`{"id":4,"tag":null}`)), anystore.ErrUniqueConstraint)
				require.ErrorIs(t, tw.idx.Insert(ctx, goNilDoc(4, "tag")), anystore.ErrUniqueConstraint)
			} else {
				tw.insert(t, anyenc.MustParseJson(`{"id":4,"tag":null}`), goNilDoc(5, "tag"))
				assertIndexLen(t, tw.idx.GetIndexes()[0], 4)
			}

			tw.agree(t, `{"tag":{"$exists":true}}`, true)
			tw.agree(t, `{"tag":{"$type":"null"}}`, true)
			tw.agree(t, `{"tag":null}`, false)
			tw.agree(t, `{"tag":{"$exists":false}}`, false)
		})
	}
}

// A Go nil below the top level: a field of a nested object, an element of an
// array, a field of an object in an array.
func TestIndex_UniqueSparse_GoNilNested(t *testing.T) {
	t.Run("object field", func(t *testing.T) {
		tw := newNilTwin(t, anystore.IndexInfo{Name: "ox", Fields: []string{"o.x"}, Unique: true, Sparse: true})
		a := &anyenc.Arena{}
		o := a.NewObject()
		o.Set("x", nil)
		d := a.NewObject()
		d.Set("id", a.NewNumberInt(1))
		d.Set("o", o)
		tw.insert(t, d, anyenc.MustParseJson(`{"id":2,"o":{}}`))
		assert.True(t, holdsGoNil(o, "x"), "the caller's document keeps its nil")
		assertIndexLen(t, tw.idx.GetIndexes()[0], 1)
		require.ErrorIs(t, tw.idx.Insert(ctx, anyenc.MustParseJson(`{"id":3,"o":{"x":null}}`)), anystore.ErrUniqueConstraint)
		tw.agree(t, `{"o.x":{"$exists":true}}`, true)
		tw.agree(t, `{"o.x":null}`, false)
	})

	// {"a":[nil,1]}: the element is null in the index on a, and the leaf of
	// the positional path a.0.
	arrayDoc := func(id int) *anyenc.Value {
		a := &anyenc.Arena{}
		arr := a.NewArray()
		arr.SetArrayItem(0, nil)
		arr.SetArrayItem(1, a.NewNumberInt(id))
		d := a.NewObject()
		d.Set("id", a.NewNumberInt(id))
		d.Set("a", arr)
		return d
	}
	t.Run("array element", func(t *testing.T) {
		tw := newNilTwin(t, anystore.IndexInfo{Name: "a", Fields: []string{"a"}, Unique: true, Sparse: true})
		d := arrayDoc(1)
		tw.insert(t, d)
		assert.Nil(t, d.GetArray("a")[0], "the caller's document keeps its nil")
		doc, err := tw.idx.FindId(ctx, 1)
		require.NoError(t, err)
		assert.Equal(t, `{"id":1,"a":[null,1]}`, doc.Value().String())
		require.ErrorIs(t, tw.idx.Insert(ctx, anyenc.MustParseJson(`{"id":2,"a":[null,2]}`)), anystore.ErrUniqueConstraint)
		tw.agree(t, `{"a":{"$type":"null"}}`, true)
		tw.agree(t, `{"a":{"$exists":true}}`, true)
		tw.agree(t, `{"a":null}`, false)
	})
	t.Run("positional array element", func(t *testing.T) {
		tw := newNilTwin(t, anystore.IndexInfo{Name: "a0", Fields: []string{"a.0"}, Unique: true, Sparse: true})
		tw.insert(t, arrayDoc(1), anyenc.MustParseJson(`{"id":2,"a":[]}`))
		assertIndexLen(t, tw.idx.GetIndexes()[0], 1)
		require.ErrorIs(t, tw.idx.Insert(ctx, anyenc.MustParseJson(`{"id":3,"a":[null]}`)), anystore.ErrUniqueConstraint)
		tw.agree(t, `{"a.0":{"$exists":true}}`, true)
	})
	t.Run("object in an array", func(t *testing.T) {
		tw := newNilTwin(t, anystore.IndexInfo{Name: "ax", Fields: []string{"a.x"}, Unique: true, Sparse: true})
		a := &anyenc.Arena{}
		el := a.NewObject()
		el.Set("x", nil)
		arr := a.NewArray()
		arr.SetArrayItem(0, el)
		d := a.NewObject()
		d.Set("id", a.NewNumberInt(1))
		d.Set("a", arr)
		tw.insert(t, d, anyenc.MustParseJson(`{"id":2,"a":[{"y":1}]}`))
		assertIndexLen(t, tw.idx.GetIndexes()[0], 1)
		require.ErrorIs(t, tw.idx.Insert(ctx, anyenc.MustParseJson(`{"id":3,"a":[{"x":null}]}`)), anystore.ErrUniqueConstraint)
		tw.agree(t, `{"a.x":{"$exists":true}}`, true)
	})
}

// setTagNil is a ModifyFunc that sets tag to a Go nil in the document it is
// handed.
var setTagNil = query.ModifyFunc(func(_ *anyenc.Arena, v *anyenc.Value) (*anyenc.Value, bool, error) {
	v.Set("tag", nil)
	return v, true, nil
})

// newTagColl creates a collection with a unique sparse index on tag.
func newTagColl(t *testing.T) anystore.Collection {
	t.Helper()
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "c")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Name: "tag", Fields: []string{"tag"}, Unique: true, Sparse: true}))
	return coll
}

// assertTagNullHeld asserts that the document id holds tag null, that it is
// the one entry of the unique sparse index on tag, and that a second null is
// refused.
func assertTagNullHeld(t *testing.T, coll anystore.Collection, id int) {
	t.Helper()
	doc, err := coll.FindId(ctx, id)
	require.NoError(t, err)
	assert.Equal(t, fmt.Sprintf(`{"id":%d,"tag":null}`, id), doc.Value().String())
	assertIndexLen(t, coll.GetIndexes()[0], 1)
	require.ErrorIs(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":100,"tag":null}`)), anystore.ErrUniqueConstraint)
	assertQueryCount(t, coll.Find(`{"tag":{"$exists":true}}`), 1)
}

// A ModifyFunc that sets a field to a Go nil sets it to null: over a value it
// is a change, and the unique sparse index holds the null; over a null it is
// no change and reports Modified 0, as an update that leaves the document as
// it was does.
func TestIndex_UniqueSparse_GoNilModifyFunc(t *testing.T) {
	t.Run("UpdateId over a null", func(t *testing.T) {
		coll := newTagColl(t)
		require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":1,"tag":null}`)))
		res, err := coll.UpdateId(ctx, 1, setTagNil)
		require.NoError(t, err)
		assert.Equal(t, anystore.ModifyResult{Matched: 1, Modified: 0}, res)
		assertTagNullHeld(t, coll, 1)
	})
	t.Run("UpdateId over a value", func(t *testing.T) {
		coll := newTagColl(t)
		require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":1,"tag":"x"}`)))
		res, err := coll.UpdateId(ctx, 1, setTagNil)
		require.NoError(t, err)
		assert.Equal(t, anystore.ModifyResult{Matched: 1, Modified: 1}, res)
		assertTagNullHeld(t, coll, 1)
		require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":2,"tag":"x"}`)))
	})
	t.Run("UpsertId of a new id", func(t *testing.T) {
		coll := newTagColl(t)
		res, err := coll.UpsertId(ctx, 1, setTagNil)
		require.NoError(t, err)
		assert.Equal(t, anystore.ModifyResult{Matched: 0, Modified: 1}, res)
		assertTagNullHeld(t, coll, 1)
	})
	t.Run("UpsertId over a null", func(t *testing.T) {
		coll := newTagColl(t)
		require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":1,"tag":null}`)))
		res, err := coll.UpsertId(ctx, 1, setTagNil)
		require.NoError(t, err)
		assert.Equal(t, anystore.ModifyResult{Matched: 1, Modified: 0}, res)
		assertTagNullHeld(t, coll, 1)
	})
	t.Run("UpsertId over a value", func(t *testing.T) {
		coll := newTagColl(t)
		require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":1,"tag":"x"}`)))
		res, err := coll.UpsertId(ctx, 1, setTagNil)
		require.NoError(t, err)
		assert.Equal(t, anystore.ModifyResult{Matched: 1, Modified: 1}, res)
		assertTagNullHeld(t, coll, 1)
	})
	t.Run("Find Update", func(t *testing.T) {
		coll := newTagColl(t)
		require.NoError(t, coll.Insert(ctx,
			anyenc.MustParseJson(`{"id":1,"tag":"x"}`),
			anyenc.MustParseJson(`{"id":2}`),
		))
		res, err := coll.Find(`{"id":1}`).Update(ctx, setTagNil)
		require.NoError(t, err)
		assert.Equal(t, anystore.ModifyResult{Matched: 1, Modified: 1}, res)
		assertTagNullHeld(t, coll, 1)
		res, err = coll.Find(`{"id":1}`).Update(ctx, setTagNil)
		require.NoError(t, err)
		assert.Equal(t, anystore.ModifyResult{Matched: 1, Modified: 0}, res)
		assertTagNullHeld(t, coll, 1)
	})
	// A ModifyFunc may return a value it keeps: the write leaves its nil.
	t.Run("returned value it keeps", func(t *testing.T) {
		coll := newTagColl(t)
		require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":1,"tag":"x"}`)))
		kept := goNilDoc(1, "tag")
		res, err := coll.UpdateId(ctx, 1, query.ModifyFunc(func(_ *anyenc.Arena, _ *anyenc.Value) (*anyenc.Value, bool, error) {
			return kept, true, nil
		}))
		require.NoError(t, err)
		assert.Equal(t, anystore.ModifyResult{Matched: 1, Modified: 1}, res)
		assert.True(t, holdsGoNil(kept, "tag"), "the modifier's value keeps its nil")
		assertTagNullHeld(t, coll, 1)
	})
}

// Insert, UpdateOne and UpsertOne of a document with a Go nil store the null
// and hold it in the unique sparse index, and leave the caller's document
// with its nil.
func TestIndex_UniqueSparse_GoNilDocumentWrites(t *testing.T) {
	t.Run("batch Insert", func(t *testing.T) {
		coll := newTagColl(t)
		d1, d2 := goNilDoc(1, "tag"), goNilDoc(2, "tag")
		require.ErrorIs(t, coll.Insert(ctx, d1, d2), anystore.ErrUniqueConstraint)
		assertCollCount(t, coll, 0)
		assertIndexLen(t, coll.GetIndexes()[0], 0)
		require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":2}`), d1))
		assert.True(t, holdsGoNil(d1, "tag") && holdsGoNil(d2, "tag"), "the caller's documents keep their nil")
		assertTagNullHeld(t, coll, 1)
	})
	t.Run("UpdateOne", func(t *testing.T) {
		coll := newTagColl(t)
		require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":1,"tag":"x"}`)))
		d := goNilDoc(1, "tag")
		require.NoError(t, coll.UpdateOne(ctx, d))
		assert.True(t, holdsGoNil(d, "tag"), "the caller's document keeps its nil")
		assertTagNullHeld(t, coll, 1)
		require.NoError(t, coll.UpdateOne(ctx, d))
		assertTagNullHeld(t, coll, 1)
	})
	t.Run("UpsertOne", func(t *testing.T) {
		coll := newTagColl(t)
		d := goNilDoc(1, "tag")
		require.NoError(t, coll.UpsertOne(ctx, d)) // inserts
		assert.True(t, holdsGoNil(d, "tag"), "the caller's document keeps its nil")
		assertTagNullHeld(t, coll, 1)
		require.NoError(t, coll.UpsertOne(ctx, d)) // replaces with itself
		assertTagNullHeld(t, coll, 1)
		require.NoError(t, coll.UpdateOne(ctx, anyenc.MustParseJson(`{"id":1,"tag":"x"}`)))
		require.NoError(t, coll.UpsertOne(ctx, d)) // replaces a value
		assert.True(t, holdsGoNil(d, "tag"), "the caller's document keeps its nil")
		assertTagNullHeld(t, coll, 1)
	})
}

// A primary key held as a Go nil is refused as a missing one, with
// ErrDocWithoutId, and nothing is written: the id is checked before the nils
// of the document are read as null.
func TestCollection_GoNilIdRefused(t *testing.T) {
	coll := newTagColl(t)
	require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":1,"tag":"x"}`)))
	nilId := func() *anyenc.Value {
		d := goNilDoc(1, "id")
		d.Set("tag", nil)
		return d
	}
	setIdNil := query.ModifyFunc(func(_ *anyenc.Arena, v *anyenc.Value) (*anyenc.Value, bool, error) {
		v.Set("id", nil)
		v.Set("tag", nil)
		return v, true, nil
	})
	require.ErrorIs(t, coll.Insert(ctx, nilId()), anystore.ErrDocWithoutId)
	require.ErrorIs(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":2}`), nilId()), anystore.ErrDocWithoutId)
	require.ErrorIs(t, coll.UpsertOne(ctx, nilId()), anystore.ErrDocWithoutId)
	require.ErrorIs(t, coll.UpdateOne(ctx, nilId()), anystore.ErrDocWithoutId)
	_, err := coll.UpdateId(ctx, 1, setIdNil)
	require.ErrorIs(t, err, anystore.ErrDocWithoutId)
	_, err = coll.UpsertId(ctx, 1, setIdNil)
	require.ErrorIs(t, err, anystore.ErrDocWithoutId)
	_, err = coll.UpsertId(ctx, 3, setIdNil)
	require.ErrorIs(t, err, anystore.ErrDocWithoutId)
	_, err = coll.Find(`{"id":1}`).Update(ctx, setIdNil)
	require.ErrorIs(t, err, anystore.ErrDocWithoutId)

	assertCollCount(t, coll, 1)
	assertIndexLen(t, coll.GetIndexes()[0], 1)
	doc, err := coll.FindId(ctx, 1)
	require.NoError(t, err)
	assert.Equal(t, `{"id":1,"tag":"x"}`, doc.Value().String())
	assertQueryCount(t, coll.Find(`{"tag":null}`), 0)
}

// An update that sets a field to a Go nil where another document holds the
// null is refused with the unique violation, and leaves the document as it
// was: the nil is the null the other document holds.
func TestIndex_UniqueSparse_GoNilUpdateConflict(t *testing.T) {
	newConflict := func(t *testing.T) anystore.Collection {
		coll := newTagColl(t)
		require.NoError(t, coll.Insert(ctx,
			anyenc.MustParseJson(`{"id":1,"tag":null}`),
			anyenc.MustParseJson(`{"id":2,"tag":"x"}`),
		))
		return coll
	}
	assertUnchanged := func(t *testing.T, coll anystore.Collection) {
		t.Helper()
		doc, err := coll.FindId(ctx, 2)
		require.NoError(t, err)
		assert.Equal(t, `{"id":2,"tag":"x"}`, doc.Value().String())
		assertIndexLen(t, coll.GetIndexes()[0], 2)
		assertQueryCount(t, coll.Find(`{"tag":"x"}`), 1)
		assertQueryCount(t, coll.Find(`{"tag":{"$type":"null"}}`), 1)
	}
	t.Run("UpdateId", func(t *testing.T) {
		coll := newConflict(t)
		_, err := coll.UpdateId(ctx, 2, setTagNil)
		require.ErrorIs(t, err, anystore.ErrUniqueConstraint)
		assertUnchanged(t, coll)
	})
	t.Run("UpsertId", func(t *testing.T) {
		coll := newConflict(t)
		_, err := coll.UpsertId(ctx, 2, setTagNil)
		require.ErrorIs(t, err, anystore.ErrUniqueConstraint)
		assertUnchanged(t, coll)
	})
	t.Run("Find Update", func(t *testing.T) {
		coll := newConflict(t)
		_, err := coll.Find(`{"id":2}`).Update(ctx, setTagNil)
		require.ErrorIs(t, err, anystore.ErrUniqueConstraint)
		assertUnchanged(t, coll)
	})
	t.Run("UpdateOne", func(t *testing.T) {
		coll := newConflict(t)
		d := goNilDoc(2, "tag")
		require.ErrorIs(t, coll.UpdateOne(ctx, d), anystore.ErrUniqueConstraint)
		assert.True(t, holdsGoNil(d, "tag"), "the caller's document keeps its nil")
		assertUnchanged(t, coll)
	})
	t.Run("UpsertOne", func(t *testing.T) {
		coll := newConflict(t)
		require.ErrorIs(t, coll.UpsertOne(ctx, goNilDoc(2, "tag")), anystore.ErrUniqueConstraint)
		assertUnchanged(t, coll)
	})
}

// A Go nil written in a write transaction that rolls back leaves nothing
// behind: inside the transaction the unique sparse index holds its null, and
// after the rollback the null is free.
func TestIndex_UniqueSparse_GoNilRollback(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "c")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Name: "tag", Fields: []string{"tag"}, Unique: true, Sparse: true}))

	tx, err := fx.WriteTx(ctx)
	require.NoError(t, err)
	require.NoError(t, coll.Insert(tx.Context(), goNilDoc(1, "tag")))
	require.ErrorIs(t, coll.Insert(tx.Context(), anyenc.MustParseJson(`{"id":2,"tag":null}`)), anystore.ErrUniqueConstraint)
	assertQueryCount(t, coll.Find(`{"tag":{"$exists":true}}`), 0)
	n, err := coll.Find(`{"tag":{"$exists":true}}`).Count(tx.Context())
	require.NoError(t, err)
	assert.Equal(t, 1, n)
	require.NoError(t, tx.Rollback())

	assertCollCount(t, coll, 0)
	assertIndexLen(t, coll.GetIndexes()[0], 0)
	require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":2,"tag":null}`)))
	assertIndexLen(t, coll.GetIndexes()[0], 1)
	assertQueryCount(t, coll.Find(`{"tag":{"$exists":true}}`), 1)
}

// A Go nil array element on the path of a full-text index (a.0.text) and of
// a vector index (a.0.vec) is null there: the write stores [null], neither
// index finds text or a vector under it, and a ModifyFunc that puts the nil
// over a stored null changes nothing.
func TestIndex_GoNilOnFulltextAndVectorPath(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "c")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Name: "text", Kind: anystore.IndexKindFulltext, Fields: []string{"a.0.text"}}))
	require.NoError(t, coll.CreateIndex(ctx, anystore.IndexInfo{
		Name: "emb", Kind: anystore.IndexKindVector,
		Vector: &anystore.VectorParams{Field: "a.0.vec", Dim: 2, Metric: anystore.VectorL2},
	}))
	nilElem := func(id int) *anyenc.Value {
		a := &anyenc.Arena{}
		arr := a.NewArray()
		arr.SetArrayItem(0, nil)
		d := a.NewObject()
		d.Set("id", a.NewNumberInt(id))
		d.Set("a", arr)
		return d
	}
	setElemNil := query.ModifyFunc(func(_ *anyenc.Arena, v *anyenc.Value) (*anyenc.Value, bool, error) {
		v.Get("a").SetArrayItem(0, nil)
		return v, true, nil
	})
	textIds := func() []int { return sortedIds(t, coll.Find(`{"$text":{"$search":"hello"}}`)) }
	knnIds := func() []int {
		return sortedIds(t, coll.Find(`{"a.0.vec":{"$knn":{"$query":[1,0],"$k":10}}}`))
	}

	d := nilElem(1)
	require.NoError(t, coll.Insert(ctx, d))
	assert.Nil(t, d.GetArray("a")[0], "the caller's document keeps its nil")
	doc, err := coll.FindId(ctx, 1)
	require.NoError(t, err)
	assert.Equal(t, `{"id":1,"a":[null]}`, doc.Value().String())

	require.NoError(t, coll.Insert(ctx,
		anyenc.MustParseJson(`{"id":2,"a":[{"text":"hello","vec":[1,0]}]}`),
		anyenc.MustParseJson(`{"id":3,"a":[null]}`),
	))
	assert.Equal(t, []int{2}, textIds())
	assert.Equal(t, []int{2}, knnIds())

	res, err := coll.UpdateId(ctx, 3, setElemNil)
	require.NoError(t, err)
	assert.Equal(t, anystore.ModifyResult{Matched: 1, Modified: 0}, res)
	res, err = coll.Find(`{"id":1}`).Update(ctx, setElemNil)
	require.NoError(t, err)
	assert.Equal(t, anystore.ModifyResult{Matched: 1, Modified: 0}, res)

	res, err = coll.UpdateId(ctx, 2, setElemNil)
	require.NoError(t, err)
	assert.Equal(t, anystore.ModifyResult{Matched: 1, Modified: 1}, res)
	doc, err = coll.FindId(ctx, 2)
	require.NoError(t, err)
	assert.Equal(t, `{"id":2,"a":[null]}`, doc.Value().String())
	assert.Empty(t, textIds())
	assert.Empty(t, knnIds())

	res, err = coll.UpsertId(ctx, 4, query.ModifyFunc(func(a *anyenc.Arena, v *anyenc.Value) (*anyenc.Value, bool, error) {
		arr := a.NewArray()
		arr.SetArrayItem(0, nil)
		v.Set("a", arr)
		return v, true, nil
	}))
	require.NoError(t, err)
	assert.Equal(t, anystore.ModifyResult{Matched: 0, Modified: 1}, res)
	require.NoError(t, coll.UpsertOne(ctx, nilElem(5)))
	require.NoError(t, coll.UpdateOne(ctx, nilElem(5)))
	assert.Empty(t, textIds())
	assert.Empty(t, knnIds())
	assertCollCount(t, coll, 5)
}
