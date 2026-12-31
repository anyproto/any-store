package anystore

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-store/v2/internal/btree"
	"github.com/anyproto/any-store/v2/query"
)

func TestCollection_Drop(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, IndexInfo{Fields: []string{"a"}}))
	require.NoError(t, coll.Drop(ctx))
	_, err = fx.OpenCollection(ctx, "test")
	assert.ErrorIs(t, err, ErrCollectionNotFound)

	stats, err := fx.Stats(ctx)
	require.NoError(t, err)
	assert.Empty(t, stats.IndexesCount)
	assert.Empty(t, stats.CollectionsCount)
}

func TestCollection_Rename(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "test")
	const newName = "newName"
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, IndexInfo{Fields: []string{"a"}}))
	require.NoError(t, coll.Rename(ctx, newName))
	assert.Equal(t, coll.Name(), newName)

	collections, err := fx.GetCollectionNames(ctx)
	require.NoError(t, err)
	assert.Equal(t, []string{newName}, collections)
}

func TestCollection_Insert(t *testing.T) {
	t.Run("success", func(t *testing.T) {
		fx := newFixture(t)
		coll, err := fx.CreateCollection(ctx, "test")
		require.NoError(t, err)
		require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":1, "doc":"a"}`), anyenc.MustParseJson(`{"id":2, "doc":"b"}`)))
		assertCollCount(t, coll, 2)
	})
	t.Run("tx success", func(t *testing.T) {
		fx := newFixture(t)
		coll, err := fx.CreateCollection(ctx, "test")
		require.NoError(t, err)

		tx, err := fx.WriteTx(ctx)
		require.NoError(t, err)

		require.NoError(t, coll.Insert(tx.Context(), anyenc.MustParseJson(`{"id":1, "doc":"a"}`), anyenc.MustParseJson(`{"id":2, "doc":"b"}`)))

		// expect count=2 in tx
		count, err := coll.Count(tx.Context())
		require.NoError(t, err)
		assert.Equal(t, 2, count)

		// MVCC: a separate read outside the write tx cannot see uncommitted writes
		assertCollCount(t, coll, 0)

		require.NoError(t, tx.Commit())

		// expect count=2 after commit
		assertCollCount(t, coll, 2)
	})
	t.Run("err doc exists", func(t *testing.T) {
		fx := newFixture(t)
		coll, err := fx.CreateCollection(ctx, "test")
		require.NoError(t, err)

		require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":1, "doc":"a"}`), anyenc.MustParseJson(`{"id":2, "doc":"b"}`)))

		err = coll.Insert(ctx, anyenc.MustParseJson(`{"id":3, "doc":"c"}`), anyenc.MustParseJson(`{"id":2, "doc":"b"}`))
		assert.ErrorIs(t, err, ErrDocExists)

		assertCollCount(t, coll, 2)
	})
}
func TestCollection_FindId(t *testing.T) {
	t.Run("not found", func(t *testing.T) {
		fx := newFixture(t)
		coll, err := fx.CreateCollection(ctx, "test")
		require.NoError(t, err)

		doc, err := coll.FindId(ctx, 1)
		assert.Nil(t, doc)
		assert.ErrorIs(t, err, ErrDocNotFound)
	})
	t.Run("found", func(t *testing.T) {
		fx := newFixture(t)
		coll, err := fx.CreateCollection(ctx, "test")
		require.NoError(t, err)
		const docJson = `{"id":1,"doc":2}`
		require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(docJson)))
		doc, err := coll.FindId(ctx, 1)
		require.NoError(t, err)
		assert.Equal(t, docJson, doc.Value().String())
	})
}

func TestCollection_UpdateOne(t *testing.T) {
	t.Run("not found", func(t *testing.T) {
		fx := newFixture(t)
		coll, err := fx.CreateCollection(ctx, "test")
		require.NoError(t, err)

		err = coll.UpdateOne(ctx, anyenc.MustParseJson(`{"id":"notFound", "d":2}`))
		assert.ErrorIs(t, err, ErrDocNotFound)
	})

	t.Run("success", func(t *testing.T) {
		fx := newFixture(t)
		coll, err := fx.CreateCollection(ctx, "test")
		require.NoError(t, err)

		err = coll.Insert(ctx, anyenc.MustParseJson(`{"id":"333","key":"value"}`))
		require.NoError(t, err)

		newDoc := `{"id":"333","key":"value2"}`

		err = coll.UpdateOne(ctx, anyenc.MustParseJson(newDoc))
		require.NoError(t, err)

		doc, err := coll.FindId(ctx, "333")
		require.NoError(t, err)
		assert.Equal(t, newDoc, doc.Value().String())
	})

	t.Run("doc without id", func(t *testing.T) {
		fx := newFixture(t)
		coll, err := fx.CreateCollection(ctx, "test")
		require.NoError(t, err)
		err = coll.UpdateOne(ctx, anyenc.MustParseJson(`{"a":"b"}`))
		assert.ErrorIs(t, err, ErrDocWithoutId)
	})
}

func TestCollection_UpdateId(t *testing.T) {
	mod := query.MustParseModifier(`{"$inc":{"a":1}}`)
	t.Run("not found", func(t *testing.T) {
		fx := newFixture(t)
		coll, err := fx.CreateCollection(ctx, "test")
		require.NoError(t, err)

		res, err := coll.UpdateId(ctx, "notFound", mod)
		assert.ErrorIs(t, err, ErrDocNotFound)
		assert.Empty(t, res)
	})

	t.Run("success", func(t *testing.T) {
		fx := newFixture(t)
		coll, err := fx.CreateCollection(ctx, "test")
		require.NoError(t, err)

		err = coll.Insert(ctx, anyenc.MustParseJson(`{"id":333,"key":"value"}`))
		require.NoError(t, err)
		id := 333

		res, err := coll.UpdateId(ctx, id, mod)
		require.NoError(t, err)
		assert.Equal(t, 1, res.Modified)

		doc, err := coll.FindId(ctx, id)
		require.NoError(t, err)
		assert.Equal(t, float64(1), doc.Value().GetFloat64("a"))
	})
	t.Run("not modified", func(t *testing.T) {
		fx := newFixture(t)
		coll, err := fx.CreateCollection(ctx, "test")
		require.NoError(t, err)

		err = coll.Insert(ctx, anyenc.MustParseJson(`{"id":1, "key":"value"}`))
		require.NoError(t, err)

		res, err := coll.UpdateId(ctx, 1, query.MustParseModifier(`{"$set":{"key":"value"}}`))
		require.NoError(t, err)
		assert.Equal(t, 0, res.Modified)
		assert.Equal(t, 1, res.Matched)
	})
	t.Run("not modified with nan", func(t *testing.T) {
		fx := newFixture(t)
		coll, err := fx.CreateCollection(ctx, "test")
		require.NoError(t, err)

		arena := &anyenc.Arena{}
		doc := arena.NewObject()
		doc.Set("id", arena.NewNumberInt(1))
		doc.Set("n", arena.NewNumberFloat64(math.NaN()))
		require.NoError(t, coll.Insert(ctx, doc))

		res, err := coll.UpdateId(ctx, 1, query.MustParseModifier(`{"$set":{"tmp":1},"$unset":{"tmp":""}}`))
		require.NoError(t, err)
		assert.Equal(t, 0, res.Modified)
		assert.Equal(t, 1, res.Matched)
	})
}

func TestCollection_UpsertOne(t *testing.T) {
	t.Run("insert", func(t *testing.T) {
		fx := newFixture(t)
		coll, err := fx.CreateCollection(ctx, "test")
		require.NoError(t, err)
		t.Run("update", func(t *testing.T) {
			err = coll.UpsertOne(ctx, anyenc.MustParseJson(`{"id":"upd","val":1}`))
			require.NoError(t, err)
			newDoc := `{"id":"upd","val":2}`
			err = coll.UpsertOne(ctx, anyenc.MustParseJson(newDoc))
			require.NoError(t, err)
			doc, err := coll.FindId(ctx, "upd")
			require.NoError(t, err)
			assert.Equal(t, newDoc, doc.Value().String())
		})
	})
}

func TestCollection_UpsertId(t *testing.T) {
	mod := query.MustParseModifier(`{"$inc":{"a":1}}`)
	t.Run("insert", func(t *testing.T) {
		fx := newFixture(t)
		coll, err := fx.CreateCollection(ctx, "test")
		require.NoError(t, err)
		res, err := coll.UpsertId(ctx, 1, mod)
		require.NoError(t, err)
		assert.Equal(t, 0, res.Matched)
		assert.Equal(t, 1, res.Modified)

		doc, err := coll.FindId(ctx, 1)
		require.NoError(t, err)
		assert.Equal(t, float64(1), doc.Value().GetFloat64("a"))
	})
	t.Run("update", func(t *testing.T) {
		fx := newFixture(t)
		coll, err := fx.CreateCollection(ctx, "test")
		require.NoError(t, err)
		require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":1, "a":2}`)))
		res, err := coll.UpsertId(ctx, 1, mod)
		require.NoError(t, err)
		assert.Equal(t, 1, res.Matched)
		assert.Equal(t, 1, res.Modified)

		doc, err := coll.FindId(ctx, 1)
		require.NoError(t, err)
		assert.Equal(t, float64(3), doc.Value().GetFloat64("a"))
	})
	t.Run("not modified", func(t *testing.T) {
		fx := newFixture(t)
		coll, err := fx.CreateCollection(ctx, "test")
		require.NoError(t, err)

		err = coll.Insert(ctx, anyenc.MustParseJson(`{"id":1, "key":"value"}`))
		require.NoError(t, err)

		res, err := coll.UpsertId(ctx, 1, query.MustParseModifier(`{"$set":{"key":"value"}}`))
		require.NoError(t, err)
		assert.Equal(t, 0, res.Modified)
		assert.Equal(t, 1, res.Matched)
	})
}

func TestCollection_DeleteOne(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(t, err)
	t.Run("not found", func(t *testing.T) {
		err = coll.DeleteId(ctx, "notFound")
		assert.ErrorIs(t, err, ErrDocNotFound)
	})
	t.Run("success", func(t *testing.T) {
		require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":"toDel", "a":2}`)))
		require.NoError(t, coll.DeleteId(ctx, "toDel"))
		assertCollCount(t, coll, 0)
	})
}

func TestCollection_CreateIndex(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(t, err)
	require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":1, "doc":"a"}`), anyenc.MustParseJson(`{"id":2, "doc":"b"}`)))
	t.Run("err exists", func(t *testing.T) {
		err = coll.CreateIndex(ctx, IndexInfo{Fields: []string{"name"}}, IndexInfo{Fields: []string{"name"}})
		assert.ErrorIs(t, err, ErrIndexExists)
	})
	t.Run("success", func(t *testing.T) {
		require.NoError(t, coll.CreateIndex(ctx, IndexInfo{Fields: []string{"doc"}}))
		idxs := coll.GetIndexes()
		require.Len(t, idxs, 1)
		assert.Equal(t, "doc", idxs[0].Info().Name)
		count, err := idxs[0].Len(ctx)
		require.NoError(t, err)
		assert.Equal(t, 2, count)
	})
}

func TestCollection_EnsureIndex(t *testing.T) {
	t.Run("multiple", func(t *testing.T) {
		fx := newFixture(t)
		coll, err := fx.CreateCollection(ctx, "test")
		require.NoError(t, err)
		require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":1, "doc":"a"}`), anyenc.MustParseJson(`{"id":2, "doc":"b"}`)))
		err = coll.EnsureIndex(ctx, IndexInfo{Fields: []string{"name"}}, IndexInfo{Fields: []string{"doc"}}, IndexInfo{Fields: []string{"name"}})
		assert.NoError(t, err, ErrIndexExists)
	})
	t.Run("single index", func(t *testing.T) {
		fx := newFixture(t)
		coll, err := fx.CreateCollection(ctx, "test")
		require.NoError(t, err)
		idx := IndexInfo{
			Fields: []string{"a"},
		}
		require.NoError(t, coll.EnsureIndex(ctx, idx))
		require.NoError(t, coll.EnsureIndex(ctx, idx))
	})
}

func TestCollection_DropIndex(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, IndexInfo{Fields: []string{"a"}}))
	require.NoError(t, coll.DropIndex(ctx, "a"))
	assert.Len(t, coll.GetIndexes(), 0)
	assert.ErrorIs(t, coll.DropIndex(ctx, "a"), ErrIndexNotFound)
}

func BenchmarkCollection_Insert(b *testing.B) {
	fx := newFixture(b)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(b, err)
	a := &anyenc.Arena{}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		a.Reset()
		doc := a.NewObject()
		doc.Set("id", a.NewString(anyenc.NewObjectID().Hex()))
		require.NoError(b, coll.Insert(ctx, doc))
	}
}

func BenchmarkCollection_UpdateId(b *testing.B) {
	fx := newFixture(b)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(b, err)

	require.NoError(b, coll.Insert(ctx, anyenc.MustParseJson(`{"id":1, "v":0}`)))
	mod := query.MustParseModifier(`{"$inc":{"v":1}}`)

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		_, err = coll.UpdateId(ctx, 1, mod)
		require.NoError(b, err)
	}
}

// UpsertOne of a document that is stored already, as it is: a flat array
// of 10,000 numbers, the shape whose depth walk visits every element.
func BenchmarkCollection_UpsertOneExisting(b *testing.B) {
	fx := newFixture(b)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(b, err)
	a := &anyenc.Arena{}
	doc := a.NewObject()
	doc.Set("id", a.NewNumberInt(1))
	arr := a.NewArray()
	for i := range 10_000 {
		arr.SetArrayItem(i, a.NewNumberInt(i))
	}
	doc.Set("arr", arr)
	require.NoError(b, coll.Insert(ctx, doc))
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		require.NoError(b, coll.UpsertOne(ctx, doc))
	}
}

// A filtered Update whose $set stores an object of 200 fields in each of 100
// documents. "unchanged" applies one modifier to documents that hold its
// value already, so nothing is written: the cost is the reads and the
// modifier's work on each document. "changed" alternates two modifiers, so
// every document is written each time.
func BenchmarkCollection_UpdateSetLargeObject(b *testing.B) {
	fx := newFixture(b)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(b, err)
	for i := range 100 {
		require.NoError(b, coll.Insert(ctx, anyenc.MustParseJson(fmt.Sprintf(`{"id":%d,"g":1}`, i))))
	}
	var mods [2]query.Modifier
	for m := range mods {
		src := []byte(`{"$set":{"o":{`)
		for f := range 200 {
			if f > 0 {
				src = append(src, ',')
			}
			src = fmt.Appendf(src, `"field%d":%d`, f, m)
		}
		src = append(src, `}}}`...)
		mods[m] = query.MustParseModifier(string(src))
	}
	q := coll.Find(`{"g":1}`)
	_, err = q.Update(ctx, mods[0])
	require.NoError(b, err)
	b.Run("unchanged", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			res, err := q.Update(ctx, mods[0])
			require.NoError(b, err)
			require.Equal(b, 0, res.Modified)
		}
	})
	b.Run("changed", func(b *testing.B) {
		b.ReportAllocs()
		for i := range b.N {
			res, err := q.Update(ctx, mods[(i+1)%2])
			require.NoError(b, err)
			require.Equal(b, 100, res.Modified)
		}
		// Leave the documents as "unchanged" expects them.
		_, err := q.Update(ctx, mods[0])
		require.NoError(b, err)
	})
}

func BenchmarkCollection_FindId(b *testing.B) {
	fx := newFixture(b)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(b, err)

	require.NoError(b, coll.Insert(ctx, anyenc.MustParseJson(`{"id":1, "v":0}`)))

	b.Run("no parser", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			_, err = coll.FindId(ctx, 1)
			require.NoError(b, err)
		}
	})
	b.Run("with parser", func(b *testing.B) {
		p := &anyenc.Parser{}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			_, err = coll.FindIdWithParser(ctx, p, 1)
			require.NoError(b, err)
		}
	})
}

func BenchmarkCollection_Find(b *testing.B) {
	fx := newFixture(b)
	coll, err := fx.CreateCollection(ctx, "test")
	require.NoError(b, err)
	tx, err := coll.WriteTx(ctx)
	require.NoError(b, err)
	for i := range 1000 {
		require.NoError(b, coll.Insert(tx.Context(), anyenc.MustParseJson(fmt.Sprintf(`{"id":%d, "a":%d, "b":%d}`, i, i, rand.Int()))))
	}
	require.NoError(b, tx.Commit())

	b.Run("count", func(b *testing.B) {
		for range b.N {
			b.ReportAllocs()
			_, _ = coll.Find(nil).Count(ctx)
		}
	})
	b.Run("count by filter", func(b *testing.B) {
		var f = query.MustParseCondition(`{"a":{"$gt":900}}`)
		for range b.N {
			b.ReportAllocs()
			_, _ = coll.Find(f).Count(ctx)
		}
	})

}

func BenchmarkCollection_InQuery(b *testing.B) {
	fx := newFixture(b)
	var builder strings.Builder
	builder.Grow(4000)
	builder.WriteString(`{"id":{"$in":[`)
	l := 1001
	for i := 1; i <= l; i++ {
		builder.WriteString(strconv.Itoa(i))
		if i < l {
			builder.WriteString(",")
		}
	}
	builder.WriteString(",400000")
	builder.WriteString("]}}")

	query := query.MustParseCondition(builder.String())
	coll, _ := fx.CreateCollection(ctx, "test_foo")
	coll.EnsureIndex(ctx, IndexInfo{Fields: []string{"a"}})
	vals := make([]*anyenc.Value, 1000000)
	for i := range 1000000 {
		// try to make random
		vals[i] = anyenc.MustParseJson(fmt.Sprintf(`{"id":%d, "a":%d}`, i+980, i+981))
	}
	b.Log(coll.Find(query).Explain(ctx))
	coll.Insert(ctx, vals...)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		coll.Find(query).Count(ctx)
	}
}

// setupLargeBlob inserts a single document with an ~sz-byte "payload"
// field containing a deterministic byte pattern. Returns the collection
// and the inserted doc id. The payload is written as a hex string so
// anyenc serialization stays stable; hex doubles the on-disk size, so
// pass sz/2 to get roughly sz bytes in the DB (close enough for a
// micro-bench — the goal is to span many overflow pages, not hit an
// exact size).
func setupLargeBlob(b *testing.B, sz int) (*collection, int) {
	b.Helper()
	fx := newFixture(b)
	coll, err := fx.CreateCollection(ctx, "blob")
	require.NoError(b, err)

	// Build a hex payload: 2 hex chars per input byte.
	raw := make([]byte, sz/2)
	for i := range raw {
		raw[i] = byte(i * 17) // deterministic, non-repetitive
	}
	payload := fmt.Sprintf("%x", raw)

	doc := anyenc.MustParseJson(fmt.Sprintf(`{"id": 1, "payload": "%s"}`, payload))
	require.NoError(b, coll.Insert(ctx, doc))

	// Force a checkpoint so the blob actually lives in the DB file
	// (overflow chain anchored there), not only in the WAL. Eliminates
	// WAL-vs-DB read path variance in the measurement.
	require.NoError(b, fx.Flush(ctx, 0*time.Second, FlushModeCheckpointFull))

	return coll.(*collection), 1
}

// BenchmarkOverflow10MB_FindId measures the cost of reading a ~10MB
// blob value back via the public FindId API. Includes SHM hash lookup,
// page reads, overflow chain walk, decompression (if any), anyenc
// parse, and the Doc wrapper. A cpuprofile of this bench tells us
// which part dominates.
//
// Run: go test -run='^$' -bench=BenchmarkOverflow10MB_FindId -benchmem -cpuprofile=/tmp/ovfl.prof
func BenchmarkOverflow10MB_FindId(b *testing.B) {
	coll, id := setupLargeBlob(b, 10<<20) // ~10MB

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		d, err := coll.FindId(ctx, id)
		if err != nil {
			b.Fatalf("FindId: %v", err)
		}
		_ = d.Value() // force materialization
	}
}

// BenchmarkOverflow10MB_FindId_WithParser uses a reusable parser to
// isolate parser-allocation cost from overflow-read cost. Delta
// against the previous bench shows how much parser churn contributes.
func BenchmarkOverflow10MB_FindId_WithParser(b *testing.B) {
	coll, id := setupLargeBlob(b, 10<<20)

	p := &anyenc.Parser{}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		d, err := coll.FindIdWithParser(ctx, p, id)
		if err != nil {
			b.Fatalf("FindId: %v", err)
		}
		_ = d.Value()
	}
}

// setupLargeBlobMmap is like setupLargeBlob but opens the DB with
// MmapSize = 64 MiB. Used to measure the mmap-vs-ReadAt delta.
func setupLargeBlobMmap(b *testing.B, sz int) (*collection, int) {
	b.Helper()
	fx := newFixture(b, &Config{MmapSize: 64 << 20})
	coll, err := fx.CreateCollection(ctx, "blob")
	require.NoError(b, err)

	raw := make([]byte, sz/2)
	for i := range raw {
		raw[i] = byte(i * 17)
	}
	payload := fmt.Sprintf("%x", raw)

	doc := anyenc.MustParseJson(fmt.Sprintf(`{"id": 1, "payload": "%s"}`, payload))
	require.NoError(b, coll.Insert(ctx, doc))
	require.NoError(b, fx.Flush(ctx, 0*time.Second, FlushModeCheckpointFull))

	return coll.(*collection), 1
}

// BenchmarkOverflow10MB_FindId_Mmap is the mmap-enabled counterpart
// to BenchmarkOverflow10MB_FindId. Delta against the baseline is the
// measured value of the mmap change.
func BenchmarkOverflow10MB_FindId_Mmap(b *testing.B) {
	coll, id := setupLargeBlobMmap(b, 10<<20)

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		d, err := coll.FindId(ctx, id)
		if err != nil {
			b.Fatalf("FindId: %v", err)
		}
		_ = d.Value()
	}
}

// BenchmarkOverflow_SizeSweep_FindId scans blob sizes to expose how
// per-op cost scales with overflow-chain length. Slope tells us
// whether we're bound by the walk (linear in chain length) or by
// payload size (linear in bytes copied) or by syscalls (linear in
// pages).
func BenchmarkOverflow_SizeSweep_FindId(b *testing.B) {
	sizes := []int{
		64 << 10,  // 64 KB — ~16 overflow pages
		512 << 10, // 512 KB — ~128
		2 << 20,   // 2 MB — ~512
		10 << 20,  // 10 MB — ~2560
	}
	for _, sz := range sizes {
		b.Run(fmt.Sprintf("sz=%dKB", sz>>10), func(b *testing.B) {
			coll, id := setupLargeBlob(b, sz)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				d, err := coll.FindId(ctx, id)
				if err != nil {
					b.Fatalf("FindId: %v", err)
				}
				_ = d.Value()
			}
		})
	}
}

// BenchmarkOverflow10MB_FindIdCold measures FindId on a 10MB blob
// with per-iteration DB reopen. Reopening drops in-process caches
// (pcache, mmap region) — what remains is whatever the OS page
// cache serves. Exposes sequential-read layout wins that the
// warm-cache variant hides.
//
// NOTE: fully evicting the OS page cache would require root +
// platform-specific calls; this bench does not. Both before/after
// see the same OS-cache conditions, so the comparison is fair for
// measuring chain layout cost vs constant OS-cache overhead.
func BenchmarkOverflow10MB_FindIdCold(b *testing.B) {
	const sz = 10 << 20

	tmpDir, err := os.MkdirTemp("", "bench-cold-*")
	require.NoError(b, err)
	b.Cleanup(func() { _ = os.RemoveAll(tmpDir) })
	dbPath := filepath.Join(tmpDir, "bench.db")

	// One-time setup: open, insert blob, checkpoint, close.
	setupDB, err := Open(ctx, dbPath, nil)
	require.NoError(b, err)
	coll, err := setupDB.CreateCollection(ctx, "blob")
	require.NoError(b, err)
	raw := make([]byte, sz/2)
	for i := range raw {
		raw[i] = byte(i * 17)
	}
	payload := fmt.Sprintf("%x", raw)
	doc := anyenc.MustParseJson(fmt.Sprintf(`{"id": 1, "payload": "%s"}`, payload))
	require.NoError(b, coll.Insert(ctx, doc))
	require.NoError(b, setupDB.Flush(ctx, 0*time.Second, FlushModeCheckpointFull))
	require.NoError(b, setupDB.Close())

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		b.StopTimer()
		db2, err := Open(ctx, dbPath, nil)
		require.NoError(b, err)
		coll2, err := db2.OpenCollection(ctx, "blob")
		require.NoError(b, err)
		b.StartTimer()

		d, err := coll2.FindId(ctx, 1)
		if err != nil {
			b.Fatalf("FindId: %v", err)
		}
		_ = d.Value()

		b.StopTimer()
		require.NoError(b, db2.Close())
		b.StartTimer()
	}
}

// BenchmarkWAL_RepeatedDirtyWithinTx measures WAL file growth under
// a workload that repeatedly updates the same documents within a
// single transaction. Without frame-reuse, each update appends a
// new WAL frame. With frame-reuse, the existing frame is overwritten
// in place. Reports per-op time AND the resulting WAL file size at
// the end of the run via the `wal_bytes` custom metric.
func BenchmarkWAL_RepeatedDirtyWithinTx(b *testing.B) {
	const (
		nDocs    = 10
		nUpdates = 20
	)

	tmpDir, err := os.MkdirTemp("", "bench-reuse-*")
	require.NoError(b, err)
	b.Cleanup(func() { _ = os.RemoveAll(tmpDir) })
	dbPath := filepath.Join(tmpDir, "bench.db")

	db, err := Open(ctx, dbPath, &Config{DisableAutoCheckpoint: true})
	require.NoError(b, err)
	b.Cleanup(func() { _ = db.Close() })
	coll, err := db.CreateCollection(ctx, "docs")
	require.NoError(b, err)

	// Seed.
	for i := range nDocs {
		doc := anyenc.MustParseJson(fmt.Sprintf(`{"id":%d,"v":0,"payload":"%s"}`, i, strings.Repeat("x", 500)))
		require.NoError(b, coll.Insert(ctx, doc))
	}

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		tx, err := coll.WriteTx(ctx)
		require.NoError(b, err)
		for u := range nUpdates {
			for i := range nDocs {
				doc := anyenc.MustParseJson(fmt.Sprintf(`{"id":%d,"v":%d,"payload":"%s"}`, i, u, strings.Repeat("x", 500)))
				require.NoError(b, coll.UpsertOne(tx.Context(), doc))
			}
		}
		require.NoError(b, tx.Commit())
	}
	b.StopTimer()

	if info, err := os.Stat(dbPath + "-wal"); err == nil {
		b.ReportMetric(float64(info.Size()), "wal_bytes")
	}
}

// BenchmarkWAL_SpillHeavyRepeatedDirty forces page-cache spills via a
// tiny CacheSize so the same dirty pages repeatedly hit writeFrames
// within one tx — exactly the scenario where SQLite's frame-reuse
// optimization (wal.c:4117-4156) eliminates WAL bloat. Without
// reuse, each spill of pgno X appends a new frame; with reuse, the
// existing in-tx frame is overwritten in place.
//
// Workload: enough distinct large docs to spread dirty pages well
// past the cache (working set ≫ cache), then re-update every doc
// inside a single tx so each spilled page must be re-spilled.
//
// Run BOTH variants to A/B-compare reuse savings:
//
//	go test -run=^$ -bench=BenchmarkWAL_SpillHeavyRepeatedDirty -benchtime=2x
func BenchmarkWAL_SpillHeavyRepeatedDirty_NoReuse(b *testing.B) {
	btree.DiagDisableReuse.Store(true)
	b.Cleanup(func() { btree.DiagDisableReuse.Store(false) })
	benchSpillHeavyRepeatedDirty(b)
}

func BenchmarkWAL_SpillHeavyRepeatedDirty(b *testing.B) {
	btree.DiagDisableReuse.Store(false)
	benchSpillHeavyRepeatedDirty(b)
}

func benchSpillHeavyRepeatedDirty(b *testing.B) {
	const (
		nDocs    = 1000
		nUpdates = 5
	)

	tmpDir, err := os.MkdirTemp("", "bench-spill-*")
	require.NoError(b, err)
	b.Cleanup(func() { _ = os.RemoveAll(tmpDir) })
	dbPath := filepath.Join(tmpDir, "bench.db")

	// CacheSize=4: tiny cache → constant spills as each upsert
	// dirties pages exceeding capacity.
	cfg := &Config{DisableAutoCheckpoint: true, CacheSize: 4}
	db, err := Open(ctx, dbPath, cfg)
	require.NoError(b, err)
	b.Cleanup(func() { _ = db.Close() })
	coll, err := db.CreateCollection(ctx, "docs")
	require.NoError(b, err)

	for i := range nDocs {
		doc := anyenc.MustParseJson(fmt.Sprintf(`{"id":%d,"v":0,"payload":"%s"}`, i, strings.Repeat("x", 2000)))
		require.NoError(b, coll.Insert(ctx, doc))
	}

	reuseStart := btree.DiagReuseFrames.Load()
	appendStart := btree.DiagAppendFrames.Load()

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		tx, err := coll.WriteTx(ctx)
		require.NoError(b, err)
		for u := range nUpdates {
			for i := range nDocs {
				doc := anyenc.MustParseJson(fmt.Sprintf(`{"id":%d,"v":%d,"payload":"%s"}`, i, u, strings.Repeat("x", 2000)))
				require.NoError(b, coll.UpsertOne(tx.Context(), doc))
			}
		}
		require.NoError(b, tx.Commit())
	}
	b.StopTimer()

	if info, err := os.Stat(dbPath + "-wal"); err == nil {
		b.ReportMetric(float64(info.Size()), "wal_bytes")
	}
	b.ReportMetric(float64(btree.DiagReuseFrames.Load()-reuseStart), "reuse")
	b.ReportMetric(float64(btree.DiagAppendFrames.Load()-appendStart), "append")
}

// Index DDL after a rename must register/deregister metadata under the SAME
// world as the renamed namespaces — no split between idx:new:* and ix:old:*.
func TestRename_PostRenameIndexDDL(t *testing.T) {
	path := filepath.Join(t.TempDir(), "store.db")
	store, err := Open(ctx, path, nil)
	require.NoError(t, err)
	coll, err := store.CreateCollection(ctx, "before")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, IndexInfo{Name: "old_idx", Fields: []string{"a"}}))
	require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":"1","a":10,"b":20}`)))

	require.NoError(t, coll.Rename(ctx, "after"))
	require.NoError(t, coll.EnsureIndex(ctx, IndexInfo{Name: "new_idx", Fields: []string{"b"}}))
	require.NoError(t, coll.DropIndex(ctx, "old_idx"))
	require.NoError(t, store.Close())

	store, err = Open(ctx, path, nil)
	require.NoError(t, err)
	defer store.Close()
	reopened, err := store.OpenCollection(ctx, "after")
	require.NoError(t, err)
	idxs := reopened.GetIndexes()
	require.Len(t, idxs, 1)
	assert.Equal(t, "new_idx", idxs[0].Info().Name)
	cnt, err := reopened.Find(`{"b":20}`).Count(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, cnt)

	// No orphan namespaces from either world.
	nsNames, err := store.(*db).btreeDB.ListNamespaces()
	require.NoError(t, err)
	for _, ns := range nsNames {
		assert.NotContains(t, ns, "before", "orphan namespace %q", ns)
		assert.NotContains(t, ns, "old_idx", "orphan namespace %q", ns)
	}
	require.NoError(t, store.IntegrityCheck(ctx))
}

// Drop after rename must delete the REAL namespaces (pre-fix it derived the
// names from the new name and orphaned the old-name data + index trees).
func TestRename_ThenDrop_NoOrphans(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "before")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx,
		IndexInfo{Name: "a", Fields: []string{"a"}},
		IndexInfo{Name: "txt", Kind: IndexKindFulltext, Fields: []string{"body"}},
		IndexInfo{Name: "emb", Kind: IndexKindVector, Vector: &VectorParams{Field: "v", Dim: 4, Metric: VectorL2}},
	))
	require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":"1","a":10,"body":"text","v":[1,0,0,0]}`)))

	require.NoError(t, coll.Rename(ctx, "after"))
	require.NoError(t, coll.Drop(ctx))

	nsNames, err := fx.DB.(*db).btreeDB.ListNamespaces()
	require.NoError(t, err)
	assert.Equal(t, []string{systemNamespace}, nsNames,
		"drop after rename must leave only the system namespace, got %v", nsNames)
	require.NoError(t, fx.IntegrityCheck(ctx))
}

// OpenCollection of the new name inside the renaming tx returns the renamed
// handle. A second handle would be displaced from the registry when the
// rename commits and keep writing through index handles no staleness pass
// reconciles.
func TestRename_OpenNewNameInSameTx(t *testing.T) {
	ft := IndexInfo{Name: "ft", Kind: IndexKindFulltext, Fields: []string{"body"}}
	k := IndexInfo{Name: "k", Fields: []string{"k"}}
	setup := func(t *testing.T) (*fixture, Collection) {
		fx := newFixture(t)
		a, err := fx.CreateCollection(ctx, "a")
		require.NoError(t, err)
		require.NoError(t, a.EnsureIndex(ctx, ft, k))
		require.NoError(t, a.Insert(ctx, anyenc.MustParseJson(`{"id":1,"k":1,"body":"alpha"}`)))
		return fx, a
	}

	t.Run("commit", func(t *testing.T) {
		fx, a := setup(t)
		tx, err := fx.WriteTx(ctx)
		require.NoError(t, err)
		require.NoError(t, a.Rename(tx.Context(), "b"))
		h, err := fx.OpenCollection(tx.Context(), "b")
		require.NoError(t, err)
		assert.True(t, h == a, "the renamed handle itself")
		require.NoError(t, tx.Commit())
		assert.Equal(t, 0, a.(*collection).pinned, "the log released the handle")

		// The fts namespaces are freed and reused by another collection; a
		// write through h must not reach them.
		require.NoError(t, a.DropIndex(ctx, "ft"))
		other, err := fx.CreateCollection(ctx, "other")
		require.NoError(t, err)
		require.NoError(t, other.EnsureIndex(ctx, ft, k))
		for i := range 5 {
			require.NoError(t, other.Insert(ctx, anyenc.MustParseJson(fmt.Sprintf(`{"id":%d,"k":1,"body":"x"}`, 100+i))))
		}
		require.NoError(t, h.Insert(ctx, anyenc.MustParseJson(`{"id":2,"k":1,"body":"bravo two"}`)))

		ids, _ := collectIter(t, other.Find(nil))
		assert.Len(t, ids, 5)
		n, err := other.Find(`{"$text":{"$search":"x"}}`).Count(ctx)
		require.NoError(t, err)
		assert.Equal(t, 5, n)
		require.NoError(t, fx.IntegrityCheck(ctx))
	})

	t.Run("rollback", func(t *testing.T) {
		fx, a := setup(t)
		tx, err := fx.WriteTx(ctx)
		require.NoError(t, err)
		require.NoError(t, a.Rename(tx.Context(), "b"))
		h, err := fx.OpenCollection(tx.Context(), "b")
		require.NoError(t, err)
		assert.True(t, h == a, "the renamed handle itself")
		require.NoError(t, tx.Rollback())
		assert.Equal(t, 0, a.(*collection).pinned, "the log released the handle")

		assert.Equal(t, "a", a.Name())
		_, err = fx.OpenCollection(ctx, "b")
		assert.ErrorIs(t, err, ErrCollectionNotFound)
		h, err = fx.OpenCollection(ctx, "a")
		require.NoError(t, err)
		assert.True(t, h == a, "the renamed handle itself")
	})

	t.Run("savepoint rollback", func(t *testing.T) {
		fx, a := setup(t)
		tx, err := fx.WriteTx(ctx)
		require.NoError(t, err)
		sp, err := fx.WriteTx(tx.Context())
		require.NoError(t, err)
		require.NoError(t, a.Rename(tx.Context(), "b"))
		require.NoError(t, sp.Rollback())
		assert.Equal(t, 0, a.(*collection).pinned, "the log released the handle")
		_, err = fx.OpenCollection(tx.Context(), "b")
		assert.ErrorIs(t, err, ErrCollectionNotFound)
		require.NoError(t, tx.Commit())
		assert.Equal(t, "a", a.Name())
	})

	t.Run("renamed twice, then dropped", func(t *testing.T) {
		fx, a := setup(t)
		tx, err := fx.WriteTx(ctx)
		require.NoError(t, err)
		require.NoError(t, a.Rename(tx.Context(), "b"))
		require.NoError(t, a.Rename(tx.Context(), "c"))
		_, err = fx.OpenCollection(tx.Context(), "b")
		assert.ErrorIs(t, err, ErrCollectionNotFound)
		h, err := fx.OpenCollection(tx.Context(), "c")
		require.NoError(t, err)
		assert.True(t, h == a, "the renamed handle itself")
		require.NoError(t, a.Drop(tx.Context()))
		_, err = fx.OpenCollection(tx.Context(), "c")
		assert.ErrorIs(t, err, ErrCollectionNotFound)
		require.NoError(t, tx.Commit())
		assert.Equal(t, 0, a.(*collection).pinned, "the log released the handle")
	})
}

// Rename inside a rolled-back tx must restore the in-memory name, the
// openedCollections key, the index generation and (via the btree rollback)
// the namespaces themselves.
func TestRenameRollback_RestoresName(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "old")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, IndexInfo{Name: "a", Fields: []string{"a"}}))

	tx, err := fx.WriteTx(ctx)
	require.NoError(t, err)
	require.NoError(t, coll.Rename(tx.Context(), "new"))
	require.NoError(t, tx.Rollback())

	assert.Equal(t, "old", coll.Name())
	names, err := fx.GetCollectionNames(ctx)
	require.NoError(t, err)
	assert.Contains(t, names, "old")
	assert.NotContains(t, names, "new")

	// Map key restored: the cached handle answers for the old name, nothing
	// answers for the new one.
	sameColl, err := fx.OpenCollection(ctx, "old")
	require.NoError(t, err)
	assert.Same(t, coll, sameColl, "rolled-back rename must keep the handle keyed by the old name")
	_, err = fx.OpenCollection(ctx, "new")
	assert.ErrorIs(t, err, ErrCollectionNotFound)

	// Namespace restore comes from the btree rollback — assert it, don't
	// assume it.
	nsNames, err := fx.DB.(*db).btreeDB.ListNamespaces()
	require.NoError(t, err)
	assert.Contains(t, nsNames, "old")
	assert.Contains(t, nsNames, "ix:old:a")
	assert.NotContains(t, nsNames, "new")
	assert.NotContains(t, nsNames, "ix:new:a")

	require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":"1"}`)))
	require.NoError(t, fx.IntegrityCheck(ctx))
}

// Same-tx write + Drop + commit: the commit-time sketch sweep must skip the
// dropped (closed, still-registered) handle — persisting its dirty sketches
// would durably resurrect the stat_data rows removeCollection deleted in this
// very tx, and a later same-named index would adopt the stale sketch.
func TestDropInTxDoesNotResurrectSketches(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "x")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, IndexInfo{Fields: []string{"a"}}))
	for i := 0; i < 10; i++ {
		require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(fmt.Sprintf(`{"id":%d,"a":%d}`, i, i))))
	}

	tx, err := fx.WriteTx(ctx)
	require.NoError(t, err)
	// Dirty the sketch inside the tx, then drop.
	require.NoError(t, coll.Insert(tx.Context(), anyenc.MustParseJson(`{"id":100,"a":100}`)))
	require.NoError(t, coll.Drop(tx.Context()))
	require.NoError(t, tx.Commit())

	// No stat_data leftovers for the dropped collection.
	dbi := fx.DB.(*db)
	require.NoError(t, dbi.doReadTx(ctx, func(btx *btree.ReadTx) error {
		_, gErr := btx.Get(dbi.systemNS, sketchKey("x", "a"))
		assert.ErrorIs(t, gErr, btree.ErrKeyNotFound)
		return nil
	}))
	require.NoError(t, fx.IntegrityCheck(ctx))
}

// TestDropOrphanStaleIndexesRepro reproduces the Drop orphan bug: collection.Drop
// must delete index namespaces enumerated from the SAME on-disk source
// (idx:<coll>: keys) that removeCollection deletes, not from the in-memory index
// snapshot, which can lag the on-disk metadata (a peer handle's create, or this
// handle's own create that committed but is not yet reflected in the snapshot).
//
// Scenario (matches the forensic mechanism):
//  1. Handle A creates collection + EnsureIndex{val}; in-memory set == [val].
//  2. A second index exists on disk that A's in-memory set does not know about
//     (here we force that stale state directly; in the wild it is produced by
//     another OS process creating the index, since any-store uses InProcess:false
//     and the open lock forbids a second in-process handle).
//  3. Handle A drops the collection. removeCollection deletes BOTH index metadata
//     keys (on-disk scan); the namespace-delete must also delete BOTH namespaces,
//     including the one A never learned about.
//  4. After reopen there must be NO orphaned ix:<coll>: namespace.
//
// On the unpatched code the loop iterated the stale in-memory set and skipped the
// second index's namespace, leaving an orphan -> reopen + EnsureIndex on the
// recreated collection fails with "btree: namespace already exists". With the fix
// (enumerate idx: keys on disk) no orphan can survive.
func TestDropOrphanStaleIndexesRepro(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	path := filepath.Join(dir, "store.db")

	const collName = "dropcoll_a"

	dbA, err := Open(ctx, path, nil)
	if err != nil {
		t.Fatalf("open A: %v", err)
	}
	collA, err := dbA.Collection(ctx, collName)
	if err != nil {
		t.Fatalf("A.Collection: %v", err)
	}
	if err = collA.EnsureIndex(ctx, IndexInfo{Fields: []string{"val"}}); err != nil {
		t.Fatalf("A.EnsureIndex(val): %v", err)
	}
	if err = collA.EnsureIndex(ctx, IndexInfo{Fields: []string{"other"}}); err != nil {
		t.Fatalf("A.EnsureIndex(other): %v", err)
	}

	// Force A's in-memory snapshot stale: drop "other" from the snapshot ONLY
	// (its idx: metadata key and ix: namespace remain on disk), simulating an
	// index this handle never learned about.
	cImpl := collA.(*collection)
	var kept []*index
	for _, idx := range cImpl.loadIndexes() {
		if idx.info.createName() != "other" {
			kept = append(kept, idx)
		}
	}
	setHead(cImpl, func(s *collSchema) { s.indexes = kept })

	if got := len(collA.GetIndexes()); got != 1 {
		t.Fatalf("precondition: expected A to know about exactly 1 index (stale), got %d", got)
	}

	// Operation under test.
	if err = collA.Drop(ctx); err != nil {
		t.Fatalf("A.Drop: %v", err)
	}

	// The second index namespace must NOT survive on disk.
	d := dbA.(*db)
	names, err := d.btreeDB.ListNamespaces()
	if err != nil {
		t.Fatalf("ListNamespaces: %v", err)
	}
	ixPrefix := "ix:" + collName + ":"
	var orphans []string
	for _, n := range names {
		if strings.HasPrefix(n, ixPrefix) {
			orphans = append(orphans, n)
		}
	}
	if len(orphans) != 0 {
		t.Fatalf("ORPHAN index namespace(s) survived Drop: %v (all namespaces: %v)", orphans, names)
	}

	if err = dbA.Close(); err != nil {
		t.Fatalf("A.Close: %v", err)
	}

	// Reopen + recreate: with an orphan this fails "btree: namespace already exists".
	dbC, err := Open(ctx, path, nil)
	if err != nil {
		t.Fatalf("reopen C: %v", err)
	}
	defer dbC.Close()
	collC, err := dbC.Collection(ctx, collName)
	if err != nil {
		t.Fatalf("C.Collection: %v", err)
	}
	if err = collC.EnsureIndex(ctx, IndexInfo{Fields: []string{"val"}}); err != nil {
		t.Fatalf("C.EnsureIndex(val) after drop+reopen failed (orphan namespace?): %v", err)
	}
	if err = collC.EnsureIndex(ctx, IndexInfo{Fields: []string{"other"}}); err != nil {
		t.Fatalf("C.EnsureIndex(other) after drop+reopen failed (orphan namespace?): %v", err)
	}
}

// Every verb that modifies a document goes through update: none of them
// writes an index whose keys the change leaves alone.
func TestCollection_UpdateLeavesUnchangedIndexes(t *testing.T) {
	inc := query.MustParseModifier(`{"$inc":{"v":1}}`)
	verbs := []struct {
		name   string
		srcDoc string // for $merge: the document of the source collection
		run    func(t *testing.T, fx *fixture, ctx context.Context, coll Collection)
	}{
		{"UpdateOne", "", func(t *testing.T, fx *fixture, ctx context.Context, coll Collection) {
			require.NoError(t, coll.UpdateOne(ctx, anyenc.MustParseJson(`{"id":1,"a":1,"u":1,"v":1}`)))
		}},
		{"UpdateId", "", func(t *testing.T, fx *fixture, ctx context.Context, coll Collection) {
			res, err := coll.UpdateId(ctx, 1, inc)
			require.NoError(t, err)
			assert.Equal(t, 1, res.Modified)
		}},
		{"UpsertOne", "", func(t *testing.T, fx *fixture, ctx context.Context, coll Collection) {
			require.NoError(t, coll.UpsertOne(ctx, anyenc.MustParseJson(`{"id":1,"a":1,"u":1,"v":1}`)))
		}},
		{"UpsertId", "", func(t *testing.T, fx *fixture, ctx context.Context, coll Collection) {
			res, err := coll.UpsertId(ctx, 1, inc)
			require.NoError(t, err)
			assert.Equal(t, 1, res.Modified)
		}},
		{"Find().Update", "", func(t *testing.T, fx *fixture, ctx context.Context, coll Collection) {
			res, err := coll.Find(`{"id":1}`).Update(ctx, inc)
			require.NoError(t, err)
			assert.Equal(t, 1, res.Modified)
		}},
		{"$merge replace", `{"id":1,"a":1,"u":1,"v":1}`, func(t *testing.T, fx *fixture, ctx context.Context, coll Collection) {
			src, err := fx.Collection(ctx, "src")
			require.NoError(t, err)
			n, err := src.Aggregate(`[{"$merge":{"into":"test","whenMatched":"replace","whenNotMatched":"fail"}}]`).Count(ctx)
			require.NoError(t, err)
			assert.Equal(t, 1, n)
		}},
		{"$merge merge", `{"id":1,"v":1}`, func(t *testing.T, fx *fixture, ctx context.Context, coll Collection) {
			src, err := fx.Collection(ctx, "src")
			require.NoError(t, err)
			n, err := src.Aggregate(`[{"$merge":{"into":"test","whenMatched":"merge","whenNotMatched":"fail"}}]`).Count(ctx)
			require.NoError(t, err)
			assert.Equal(t, 1, n)
		}},
	}
	for _, v := range verbs {
		t.Run(v.name, func(t *testing.T) {
			fx := newFixture(t)
			coll, err := fx.CreateCollection(ctx, "test")
			require.NoError(t, err)
			require.NoError(t, coll.EnsureIndex(ctx,
				IndexInfo{Fields: []string{"a"}},
				IndexInfo{Fields: []string{"u"}, Unique: true},
			))
			require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":1,"a":1,"u":1,"v":0}`)))
			if v.srcDoc != "" {
				src, err := fx.CreateCollection(ctx, "src")
				require.NoError(t, err)
				require.NoError(t, src.Insert(ctx, anyenc.MustParseJson(v.srcDoc)))
			}
			// Witnesses: both entries stripped of their value byte, which a
			// re-put would restore.
			c, ia := findIndex(t, coll, "a")
			_, iu := findIndex(t, coll, "u")
			injectRawIndexEntry(t, c, ia, buildIndexFullKey([]any{1}, 1), nil)
			injectRawIndexEntry(t, c, iu, buildIndexFullKey([]any{1}, 1), nil)

			tx, err := fx.WriteTx(ctx)
			require.NoError(t, err)
			require.False(t, c.sketchDirty)
			v.run(t, fx, tx.Context(), coll)
			assert.False(t, c.sketchDirty, "an index of the collection was written")
			require.NoError(t, tx.Commit())

			for _, name := range []string{"a", "u"} {
				entries := readRawIndexEntries(t, fx.DB, "test", name)
				require.Len(t, entries, 1)
				assert.Empty(t, entries[0].Value, "index %s was re-put", name)
			}
			doc, err := coll.FindId(ctx, 1)
			require.NoError(t, err)
			assert.Equal(t, float64(1), doc.Value().GetFloat64("v"))
		})
	}
}

// Drop, DropIndex and CompactVectorIndex are refused while an iterator of
// the transaction is open on the collection: its cursors stand on the trees
// they free, or are created on them at its next move. The refusal leaves
// the iterator and the transaction as they were.
func TestCollection_DropRefusedUnderIterator(t *testing.T) {
	const dim, n = 8, 200
	setup := func(t *testing.T) (*fixture, Collection, [][]float32) {
		fx := newFixture(t)
		coll, err := fx.CreateCollection(ctx, "c")
		require.NoError(t, err)
		require.NoError(t, coll.EnsureIndex(ctx, IndexInfo{Name: "a", Fields: []string{"a"}}))
		makeVectorIndex(t, coll, VectorModeBTree, dim)
		vecs := vrand(n, dim, 3)
		for i, vc := range vecs {
			doc := anyenc.MustParseJson(vecDocJSON(i, vc))
			doc.Set("a", anyenc.MustParseJson(fmt.Sprintf("%d", i%7)))
			require.NoError(t, coll.Insert(ctx, doc))
		}
		return fx, coll, vecs
	}
	drain := func(t *testing.T, iter Iterator) (rows int) {
		t.Helper()
		for iter.Next() {
			_, err := iter.Doc()
			require.NoError(t, err)
			rows++
		}
		require.NoError(t, iter.Err())
		return rows
	}
	refused := func(t *testing.T, coll Collection, ctx context.Context) {
		t.Helper()
		assert.ErrorIs(t, coll.Drop(ctx), ErrIterOpen)
		assert.ErrorIs(t, coll.DropIndex(ctx, "a"), ErrIterOpen)
		assert.ErrorIs(t, coll.CompactVectorIndex(ctx, "emb"), ErrIterOpen)
	}
	aIs3 := 0 // the documents with a == 3
	for i := 0; i < n; i++ {
		if i%7 == 3 {
			aIs3++
		}
	}
	kinds := []struct {
		name string
		open func(coll Collection, vecs [][]float32, ctx context.Context) (Iterator, error)
		rows int
	}{
		{"full scan", func(c Collection, _ [][]float32, ctx context.Context) (Iterator, error) {
			return c.Find(nil).Iter(ctx)
		}, n},
		{"index scan", func(c Collection, _ [][]float32, ctx context.Context) (Iterator, error) {
			return c.Find(`{"a":3}`).IndexHint(IndexHint{IndexName: "a", Boost: 1 << 30}).Iter(ctx)
		}, aIs3},
		{"sort in memory", func(c Collection, _ [][]float32, ctx context.Context) (Iterator, error) {
			return c.Find(nil).Sort("-v.0").Iter(ctx)
		}, n},
		{"knn", func(c Collection, vecs [][]float32, ctx context.Context) (Iterator, error) {
			return c.Find(knnCond(vecs[1], 5, nil)).Iter(ctx)
		}, 5},
		{"aggregation", func(c Collection, _ [][]float32, ctx context.Context) (Iterator, error) {
			return c.Aggregate(`[{"$group":{"_id":"$a","n":{"$sum":1}}}]`).Iter(ctx)
		}, 7},
		// A prefix that matches nothing, and a $lookup that reads the
		// collection all the same.
		{"aggregation, empty prefix with $lookup", func(c Collection, _ [][]float32, ctx context.Context) (Iterator, error) {
			return c.Aggregate(`[{"$match":{"id":{"$in":[]}}},{"$count":"n"},{"$lookup":{"localField":"n","as":"d"}}]`).Iter(ctx)
		}, 1},
	}
	for _, kind := range kinds {
		t.Run(kind.name+"/not advanced", func(t *testing.T) {
			fx, coll, vecs := setup(t)
			tx, err := fx.WriteTx(ctx)
			require.NoError(t, err)
			iter, err := kind.open(coll, vecs, tx.Context())
			require.NoError(t, err)
			refused(t, coll, tx.Context())
			// The planner creates its cursors at the first Next: on the
			// trees as they are, the drop refused.
			assert.Equal(t, kind.rows, drain(t, iter))
			require.NoError(t, iter.Close())
			require.NoError(t, coll.Drop(tx.Context()))
			require.NoError(t, tx.Commit())
			_, err = fx.OpenCollection(ctx, "c")
			assert.ErrorIs(t, err, ErrCollectionNotFound)
			require.NoError(t, fx.IntegrityCheck(ctx))
		})
		t.Run(kind.name+"/advanced", func(t *testing.T) {
			fx, coll, vecs := setup(t)
			tx, err := fx.WriteTx(ctx)
			require.NoError(t, err)
			iter, err := kind.open(coll, vecs, tx.Context())
			require.NoError(t, err)
			require.True(t, iter.Next())
			_, err = iter.Doc()
			require.NoError(t, err)
			refused(t, coll, tx.Context())
			assert.Equal(t, kind.rows-1, drain(t, iter))
			// Exhausted, still open: still refused.
			refused(t, coll, tx.Context())
			require.NoError(t, iter.Close())
			require.NoError(t, coll.DropIndex(tx.Context(), "a"))
			require.NoError(t, coll.CompactVectorIndex(tx.Context(), "emb"))
			require.NoError(t, coll.Drop(tx.Context()))
			require.NoError(t, tx.Commit())
			require.NoError(t, fx.IntegrityCheck(ctx))
		})
	}

	t.Run("nothing to free reports first", func(t *testing.T) {
		fx, coll, _ := setup(t)
		brute, err := fx.CreateCollection(ctx, "b")
		require.NoError(t, err)
		makeVectorIndex(t, brute, VectorModeBruteForce, dim)
		require.NoError(t, brute.Insert(ctx, anyenc.MustParseJson(vecDocJSON(1, vrand(1, dim, 1)[0]))))
		tx, err := fx.WriteTx(ctx)
		require.NoError(t, err)
		iter, err := coll.Find(nil).Iter(tx.Context())
		require.NoError(t, err)
		biter, err := brute.Find(nil).Iter(tx.Context())
		require.NoError(t, err)
		assert.ErrorIs(t, coll.DropIndex(tx.Context(), "nope"), ErrIndexNotFound)
		assert.ErrorIs(t, coll.CompactVectorIndex(tx.Context(), "nope"), ErrIndexNotFound)
		assert.NoError(t, brute.CompactVectorIndex(tx.Context(), "emb"), "a brute-force index has nothing to rebuild")
		assert.ErrorIs(t, brute.DropIndex(tx.Context(), "emb"), ErrIterOpen)
		require.NoError(t, iter.Close())
		require.NoError(t, biter.Close())
		require.NoError(t, tx.Commit())
	})

	t.Run("another collection goes on", func(t *testing.T) {
		fx, coll, _ := setup(t)
		other, err := fx.CreateCollection(ctx, "d")
		require.NoError(t, err)
		for i := 0; i < 50; i++ {
			require.NoError(t, other.Insert(ctx, anyenc.MustParseJson(fmt.Sprintf(`{"id":%d}`, i))))
		}
		tx, err := fx.WriteTx(ctx)
		require.NoError(t, err)
		iter, err := other.Find(nil).Iter(tx.Context())
		require.NoError(t, err)
		require.True(t, iter.Next())
		require.NoError(t, coll.Drop(tx.Context()))
		// A collection created now may reuse the dropped one's pages.
		again, err := fx.CreateCollection(tx.Context(), "c")
		require.NoError(t, err)
		for i := 0; i < 300; i++ {
			require.NoError(t, again.Insert(tx.Context(), anyenc.MustParseJson(fmt.Sprintf(`{"id":%d}`, i))))
		}
		assert.Equal(t, 49, drain(t, iter))
		require.NoError(t, iter.Close())
		require.NoError(t, tx.Commit())
		require.NoError(t, fx.IntegrityCheck(ctx))
	})

	t.Run("renamed under the iterator", func(t *testing.T) {
		fx, coll, _ := setup(t)
		tx, err := fx.WriteTx(ctx)
		require.NoError(t, err)
		iter, err := coll.Find(nil).Iter(tx.Context())
		require.NoError(t, err)
		require.True(t, iter.Next())
		require.NoError(t, coll.Rename(tx.Context(), "c2"))
		refused(t, coll, tx.Context())
		assert.Equal(t, n-1, drain(t, iter))
		require.NoError(t, iter.Close())
		require.NoError(t, coll.Drop(tx.Context()))
		require.NoError(t, tx.Commit())
		require.NoError(t, fx.IntegrityCheck(ctx))
	})

	t.Run("inside a savepoint", func(t *testing.T) {
		fx, coll, _ := setup(t)
		tx, err := fx.WriteTx(ctx)
		require.NoError(t, err)
		iter, err := coll.Find(nil).Iter(tx.Context())
		require.NoError(t, err)
		require.True(t, iter.Next())
		sp, err := fx.WriteTx(tx.Context())
		require.NoError(t, err)
		refused(t, coll, sp.Context())
		require.NoError(t, sp.Rollback())
		sp, err = fx.WriteTx(tx.Context())
		require.NoError(t, err)
		refused(t, coll, sp.Context())
		require.NoError(t, sp.Commit())
		assert.Equal(t, n-1, drain(t, iter))
		require.NoError(t, iter.Close())
		require.NoError(t, tx.Commit())
		assertCollCount(t, coll, n)
		require.NoError(t, fx.IntegrityCheck(ctx))
	})

	t.Run("opened from inside a modifier", func(t *testing.T) {
		fx, coll, _ := setup(t)
		other, err := fx.CreateCollection(ctx, "d")
		require.NoError(t, err)
		require.NoError(t, other.Insert(ctx, anyenc.MustParseJson(`{"id":1}`)))
		tx, err := fx.WriteTx(ctx)
		require.NoError(t, err)
		_, err = other.UpdateId(tx.Context(), 1, query.ModifyFunc(func(a *anyenc.Arena, v *anyenc.Value) (*anyenc.Value, bool, error) {
			iter, err := coll.Find(nil).Iter(tx.Context())
			if err != nil {
				return nil, false, err
			}
			if err = coll.Drop(tx.Context()); !errors.Is(err, ErrIterOpen) {
				return nil, false, fmt.Errorf("drop under the modifier's iterator: %v", err)
			}
			if err = iter.Close(); err != nil {
				return nil, false, err
			}
			if err = coll.Drop(tx.Context()); err != nil {
				return nil, false, err
			}
			v.Set("m", a.NewNumberInt(1))
			return v, true, nil
		}))
		require.NoError(t, err)
		require.NoError(t, tx.Commit())
		_, err = fx.OpenCollection(ctx, "c")
		assert.ErrorIs(t, err, ErrCollectionNotFound)
		require.NoError(t, fx.IntegrityCheck(ctx))
	})

	t.Run("own read transaction", func(t *testing.T) {
		fx, coll, _ := setup(t)
		// A snapshot of its own: the drop commits past it, and the
		// iterator reads the snapshot to its end.
		iter, err := coll.Find(nil).Iter(ctx)
		require.NoError(t, err)
		require.True(t, iter.Next())
		require.NoError(t, coll.Drop(ctx))
		assert.Equal(t, n-1, drain(t, iter))
		require.NoError(t, iter.Close())
		require.NoError(t, fx.IntegrityCheck(ctx))
	})
}

// openSketchDB makes a database with an indexed collection of 50 documents
// and returns it reopened, so that no collection handle is open.
func openSketchDB(t *testing.T) (DB, string) {
	t.Helper()
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "p.db")
	db, err := Open(ctx, path, nil)
	require.NoError(t, err)
	coll, err := db.CreateCollection(ctx, "c")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, IndexInfo{Fields: []string{"a"}}))
	for i := 0; i < 50; i++ {
		require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(fmt.Sprintf(`{"id":%d,"a":%d}`, i, i%5))))
	}
	require.NoError(t, db.Close())
	db, err = Open(ctx, path, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	return db, path
}

// storedSketch is the stored row of c's one index, decoded.
func storedSketch(t *testing.T, d DB, coll Collection) IndexSketchInfo {
	t.Helper()
	info, err := d.(IndexSketchInspector).InspectIndexSketch(context.Background(), "c", coll.GetIndexes()[0].Info().Name)
	require.NoError(t, err)
	return info
}

// sketchDocCount is the document count of the published sketch of coll's
// one index, the one plans are made with, after a reader planned with the
// collection.
func sketchDocCount(t *testing.T, coll Collection) uint64 {
	t.Helper()
	_, err := coll.Find(`{"a":1}`).Count(context.Background())
	require.NoError(t, err)
	idxs := coll.(*collection).loadIndexes()
	require.Len(t, idxs, 1)
	return idxs[0].loadPubSketch().GetDocCount()
}

// statsDocCounts is what Stats reports through ctx: the documents, and the
// document count of the sketch of coll's one index.
func statsDocCounts(t *testing.T, ctx context.Context, coll Collection) (docs int, sketch uint64) {
	t.Helper()
	st, err := coll.Stats(ctx)
	require.NoError(t, err)
	require.Len(t, st.Indexes, 1)
	return st.DocCount, st.Indexes[0].SketchDocCount
}

// failSketchReadOnce makes the next read of a stored sketch row fail with
// the error it returns, and counts the reads that failed.
func failSketchReadOnce(t *testing.T) (failed *int, injected error) {
	failed = new(int)
	injected = errors.New("injected: sketch row read")
	testHookSketchRead = func(string) error {
		if *failed == 0 {
			*failed++
			return injected
		}
		return nil
	}
	t.Cleanup(func() { testHookSketchRead = nil })
	return failed, injected
}

// A handle loaded through a read transaction has live sketches no writer
// has verified: the snapshot they were read at may miss a commit of this
// process, which moves no epoch. The first write through the handle loads
// the stored row.
func TestSketch_HandleOpenedThroughAReaderIsLoadedByItsFirstWriter(t *testing.T) {
	ctx := context.Background()
	doc := func(id int) *anyenc.Value {
		return anyenc.MustParseJson(fmt.Sprintf(`{"id":%d,"a":3}`, id))
	}

	// A commit of this process between the load of the handle and its
	// registration, through a handle that is closed again.
	t.Run("commit between load and registration", func(t *testing.T) {
		d, _ := openSketchDB(t)
		hooked := false
		testHookBeforeRegister = func(name string) {
			if name != "c" || hooked {
				return
			}
			hooked = true
			h, err := d.OpenCollection(ctx, "c")
			require.NoError(t, err)
			require.NoError(t, h.Insert(ctx, doc(100)))
			require.NoError(t, h.Close())
		}
		t.Cleanup(func() { testHookBeforeRegister = nil })
		coll, err := d.OpenCollection(ctx, "c")
		require.NoError(t, err)
		require.True(t, hooked)
		testHookBeforeRegister = nil

		require.NoError(t, coll.Insert(ctx, doc(101)))
		n, err := coll.Count(ctx)
		require.NoError(t, err)
		require.Equal(t, 52, n, "setup: the documents")
		require.Equal(t, uint64(52), storedSketch(t, d, coll).DocCount)
		require.Equal(t, uint64(52), sketchDocCount(t, coll))
	})

	// In memory there is no other process and every snapshot passes for
	// current: a handle opened through a read transaction older than a
	// commit of this process.
	t.Run("in memory, through an old read tx", func(t *testing.T) {
		d, err := Open(ctx, ":memory:", &Config{InMemory: true})
		require.NoError(t, err)
		t.Cleanup(func() { _ = d.Close() })
		coll, err := d.CreateCollection(ctx, "c")
		require.NoError(t, err)
		require.NoError(t, coll.EnsureIndex(ctx, IndexInfo{Fields: []string{"a"}}))
		for i := 0; i < 50; i++ {
			require.NoError(t, coll.Insert(ctx, doc(i)))
		}
		old, err := d.ReadTx(ctx)
		require.NoError(t, err)
		t.Cleanup(func() { _ = old.Commit() })
		require.NoError(t, coll.Insert(ctx, doc(100)))
		require.NoError(t, coll.Close())

		coll, err = d.OpenCollection(old.Context(), "c") // loads at 50 documents
		require.NoError(t, err)
		require.NoError(t, old.Commit())
		require.NoError(t, coll.Insert(ctx, doc(101)))
		n, err := coll.Count(ctx)
		require.NoError(t, err)
		require.Equal(t, 52, n, "setup: the documents")
		require.Equal(t, uint64(52), storedSketch(t, d, coll).DocCount)
		require.Equal(t, uint64(52), sketchDocCount(t, coll))
	})
}

// An open that cannot read a stored sketch row has not loaded it. Through a
// reader the open goes on, with an empty sketch that nothing takes for the
// stored one: the first write through the handle loads the row before its
// own count goes on it, so the row it stores still counts every document,
// and so does the one a later open of the file loads. Through a write
// transaction the open fails.
func TestSketch_RowReadFailsAtOpen(t *testing.T) {
	ctx := context.Background()
	verbs := []struct {
		name  string
		write func(coll Collection) error
		want  uint64
	}{
		{"insert", func(coll Collection) error {
			return coll.Insert(ctx, anyenc.MustParseJson(`{"id":100,"a":3}`))
		}, 51},
		{"update", func(coll Collection) error {
			return coll.UpdateOne(ctx, anyenc.MustParseJson(`{"id":1,"a":9}`))
		}, 50},
		{"upsert", func(coll Collection) error {
			return coll.UpsertOne(ctx, anyenc.MustParseJson(`{"id":100,"a":3}`))
		}, 51},
		{"delete", func(coll Collection) error {
			return coll.DeleteId(ctx, 1)
		}, 49},
	}
	for _, v := range verbs {
		t.Run("through a reader, "+v.name, func(t *testing.T) {
			d, path := openSketchDB(t)
			failed, _ := failSketchReadOnce(t)
			coll, err := d.OpenCollection(ctx, "c")
			require.NoError(t, err)
			require.Equal(t, 1, *failed, "setup: the open read the row")

			require.NoError(t, v.write(coll))
			require.Equal(t, v.want, storedSketch(t, d, coll).DocCount, "the stored row")
			require.Equal(t, v.want, sketchDocCount(t, coll), "the published sketch")

			require.NoError(t, d.Close())
			d2, err := Open(ctx, path, nil)
			require.NoError(t, err)
			defer func() { _ = d2.Close() }()
			coll2, err := d2.OpenCollection(ctx, "c")
			require.NoError(t, err)
			require.Equal(t, v.want, coll2.(*collection).loadIndexes()[0].loadPubSketch().GetDocCount(),
				"the sketch a later open loads")
			docs, sketch := statsDocCounts(t, ctx, coll2)
			require.Equal(t, int(v.want), docs, "setup: the documents")
			require.Equal(t, v.want, sketch, "the stored row, as Stats reads it")
		})
	}

	t.Run("through a reader, then a reader", func(t *testing.T) {
		d, _ := openSketchDB(t)
		failed, _ := failSketchReadOnce(t)
		coll, err := d.OpenCollection(ctx, "c")
		require.NoError(t, err)
		require.Equal(t, 1, *failed, "setup: the open read the row")
		require.Equal(t, uint64(50), sketchDocCount(t, coll), "the first plan loads the row")
	})

	t.Run("through a writer", func(t *testing.T) {
		d, _ := openSketchDB(t)
		wtx, err := d.WriteTx(ctx)
		require.NoError(t, err)
		t.Cleanup(func() { _ = wtx.Rollback() })
		failed, injected := failSketchReadOnce(t)
		_, err = d.OpenCollection(wtx.Context(), "c")
		require.Equal(t, 1, *failed, "setup: the open read the row")
		require.ErrorIs(t, err, injected)
		coll, err := d.OpenCollection(wtx.Context(), "c")
		require.NoError(t, err)
		require.NoError(t, coll.Insert(wtx.Context(), anyenc.MustParseJson(`{"id":100,"a":3}`)))
		require.NoError(t, wtx.Commit())
		require.Equal(t, uint64(51), storedSketch(t, d, coll).DocCount)
	})
}

// An index with no stored row, or with one that does not decode, has no
// statistics: that is what an open loads, and what a write transaction
// rebases a sketch to that a rolled-back transaction wrote to. The counts of
// the transaction that rolled back are not stored by the next one.
func TestSketch_RebaseWithoutAStoredRow(t *testing.T) {
	ctx := context.Background()
	for _, row := range []string{"no row", "a row that does not decode"} {
		t.Run(row, func(t *testing.T) {
			d, _ := openSketchDB(t)
			dbi := d.(*db)
			coll, err := d.OpenCollection(ctx, "c")
			require.NoError(t, err)
			require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":90,"a":3}`))) // a writer's handle: live at 51
			require.NoError(t, dbi.doWriteTx(ctx, func(tx *btree.WriteTx) error {
				if row == "no row" {
					return tx.Delete(dbi.systemNS, sketchKey("c", "a"))
				}
				return tx.Put(dbi.systemNS, sketchKey("c", "a"), []byte("not a sketch"))
			}))
			idx := coll.(*collection).loadIndexes()[0]

			wtx, err := d.WriteTx(ctx)
			require.NoError(t, err)
			t.Cleanup(func() { _ = wtx.Rollback() })
			require.NoError(t, coll.Insert(wtx.Context(), anyenc.MustParseJson(`{"id":100,"a":3}`)))
			require.NoError(t, wtx.Rollback())
			require.True(t, idx.sketchModified, "setup: the rolled-back count is on the live sketch")

			require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":100,"a":3}`)))
			require.Equal(t, uint64(1), storedSketch(t, d, coll).DocCount,
				"the one document counted since the index had no statistics, and nothing of the rolled-back transaction")
			require.Equal(t, uint64(1), idx.sketch.GetDocCount())
			require.Equal(t, uint64(1), sketchDocCount(t, coll))
		})
	}
}

// A reader that sampled the change epoch and then waited loads nothing once
// a later reader, or a writer, has brought the published sketches up to a
// newer epoch: its older rows would replace the newer ones, stamped with the
// older epoch.
func TestSketch_ReaderBehindThePublishedEpochLoadsNothing(t *testing.T) {
	d, _ := openSketchDB(t)
	coll, err := d.OpenCollection(ctx, "c")
	require.NoError(t, err)
	require.Equal(t, uint64(50), sketchDocCount(t, coll))
	c := coll.(*collection)

	// The committed state is another process's to the next begin: the
	// epoch moves, so there is an older one to be stamped with.
	d.(*db).btreeDB.ForgetSeenHeader()
	rtx, err := d.(*db).btreeDB.BeginRead()
	require.NoError(t, err)
	defer func() { _ = rtx.Rollback() }()
	epoch, exact := rtx.ChangeEpoch()
	require.True(t, exact, "setup: the reader may load")
	require.NotZero(t, epoch, "setup: an older epoch exists")

	reads := 0
	testHookSketchRead = func(string) error { reads++; return nil }
	defer func() { testHookSketchRead = nil }()

	// Published for a newer epoch before the reader looks.
	c.sketchSeen.Store(epoch + 1)
	require.NoError(t, c.refreshSketches(rtx, c.cur()))
	require.Zero(t, reads, "the reader loaded a row")
	require.Equal(t, epoch+1, c.sketchSeen.Load(), "the stamp went back")

	// Published for a newer epoch while the reader waited for the handle's
	// lock: it found the sketches behind, and checks again once it has the
	// lock.
	for _, seen := range []uint64{sketchEpochNone, epoch - 1} {
		c.sketchSeen.Store(seen)
		waited := 0
		testHookSketchReaderWaits = func() { waited++; c.sketchSeen.Store(epoch + 1) }
		require.NoError(t, c.refreshSketches(rtx, c.cur()))
		testHookSketchReaderWaits = nil
		require.Equal(t, 1, waited, "setup: the reader found the sketches behind")
		require.Zero(t, reads, "the reader loaded a row")
		require.Equal(t, epoch+1, c.sketchSeen.Load(), "the stamp went back")
	}

	// At no epoch, and at an older one, it loads.
	for _, seen := range []uint64{sketchEpochNone, epoch - 1} {
		c.sketchSeen.Store(seen)
		reads = 0
		require.NoError(t, c.refreshSketches(rtx, c.cur()))
		require.Equal(t, 1, reads)
		require.Equal(t, epoch, c.sketchSeen.Load())
	}
}

// While the live sketch is the published one, a reader's load decodes into
// a sketch of the readers' own. There is one per index: a writer's load and
// every commit publish the live sketch again, and the next reader's load
// decodes into the copy the readers had, not into a new one.
func TestSketch_ReadersLoadIntoOneCopy(t *testing.T) {
	d, _ := openSketchDB(t)
	coll, err := d.OpenCollection(ctx, "c")
	require.NoError(t, err)
	c := coll.(*collection)
	require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":100,"a":3}`)))
	idx := c.loadIndexes()[0]
	live := idx.sketch
	require.Same(t, live, idx.loadPubSketch(), "setup: the commit published the live sketch")

	// A reader's load, as after another process's commit.
	load := func() {
		t.Helper()
		rtx, err := d.(*db).btreeDB.BeginRead()
		require.NoError(t, err)
		c.sketchSeen.Store(sketchEpochNone)
		require.NoError(t, c.refreshSketches(rtx, c.cur()))
		require.NoError(t, rtx.Rollback())
	}
	load()
	readers := idx.loadPubSketch()
	require.True(t, readers != live, "a reader never decodes into the live sketch")
	require.Equal(t, uint64(51), readers.GetDocCount())
	load()
	require.True(t, idx.loadPubSketch() == readers, "a reader-owned published sketch is decoded into in place")

	require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":101,"a":3}`)))
	require.Same(t, live, idx.sketch)
	require.True(t, idx.loadPubSketch() == live, "setup: the commit published the live sketch again")
	load()
	require.True(t, idx.loadPubSketch() == readers, "the next load decodes into the readers' copy")
	require.Equal(t, uint64(52), readers.GetDocCount())
	require.Equal(t, uint64(52), live.GetDocCount())
}

// An earlier release checked no depth on a write, so it could store,
// uncompressed, a document of 512 levels, the parser's bound, whose id nests
// 511. The id-taking methods look such an id up, as a scan reads the
// document: FindId returns it and DeleteId removes it. A write of the
// document is held to today's bound, 511 levels: UpdateId of it is refused
// and leaves it as it was. An id one level deeper is refused before the
// lookup.
func TestCollection_LegacyDeepIdIsLookedUp(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "c")
	require.NoError(t, err)
	deepId := func(levels int) *anyenc.Value {
		a := &anyenc.Arena{}
		id := a.NewObject()
		for cur, i := id, 1; i < levels; i++ {
			next := a.NewObject()
			cur.Set("a", next)
			cur = next
		}
		return id
	}
	id := deepId(maxIdLookupDepth)
	doc := (&anyenc.Arena{}).NewObject()
	doc.Set("id", id)
	putStored(t, fx.DB, "c", id.MarshalTo(nil), doc.MarshalTo(nil))
	assert.Equal(t, []string{doc.String()}, scanAll(t, coll), "the scan reads it")

	got, err := coll.FindId(ctx, id)
	require.NoError(t, err)
	assert.Equal(t, doc.String(), got.Value().String())
	_, err = coll.UpdateId(ctx, id, query.MustParseModifier(`{"$set":{"x":1}}`))
	require.ErrorContains(t, err, "document is nested deeper than 511 levels")
	got, err = coll.FindId(ctx, id)
	require.NoError(t, err)
	assert.Equal(t, doc.String(), got.Value().String())

	_, err = coll.FindId(ctx, deepId(maxIdLookupDepth+1))
	require.ErrorContains(t, err, "id is nested deeper than 511 levels")
	require.NoError(t, coll.DeleteId(ctx, id))
	assert.Empty(t, scanAll(t, coll))
}

// storedDoc returns a document without a Go nil as it is, and one with a
// nil, at any level, as a copy with an explicit null there, leaving the
// value it was given with its nils. The walk that finds the nil is the depth
// walk: a value past the bound, or one that contains itself, is refused.
func TestStoredDoc(t *testing.T) {
	t.Run("no nil", func(t *testing.T) {
		v := anyenc.MustParseJson(`{"id":1,"a":null,"b":[1,{"c":null}],"d":{"e":[]}}`)
		got, err := storedDoc(v)
		require.NoError(t, err)
		assert.Same(t, v, got)
		assert.Zero(t, testing.AllocsPerRun(100, func() { _, _ = storedDoc(v) }))
	})
	t.Run("nils", func(t *testing.T) {
		a := &anyenc.Arena{}
		o := a.NewObject()
		o.Set("x", nil)
		arr := a.NewArray()
		arr.SetArrayItem(0, nil)
		arr.SetArrayItem(1, o)
		v := a.NewObject()
		v.Set("id", a.NewNumberInt(1))
		v.Set("tag", nil)
		v.Set("a", arr)
		got, err := storedDoc(v)
		require.NoError(t, err)
		assert.NotSame(t, v, got)
		assert.Equal(t, `{"id":1,"tag":null,"a":[null,{"x":null}]}`, got.String())
		require.NotNil(t, got.Get("tag"))
		require.NotNil(t, got.GetArray("a")[0])
		require.NotNil(t, got.Get("a", "1", "x"))
		assert.Nil(t, v.GetObject().Get("tag"), "the value given keeps its nils")
		assert.Nil(t, arr.GetArray()[0])
		assert.Nil(t, o.GetObject().Get("x"))
	})
	t.Run("depth", func(t *testing.T) {
		deep := func(levels int) *anyenc.Value {
			a := &anyenc.Arena{}
			v := a.NewObject()
			v.Set("n", nil)
			for cur, i := v, 1; i < levels; i++ {
				next := a.NewArray()
				next.SetArrayItem(0, nil)
				cur.Set("d", next)
				cur = a.NewObject()
				next.SetArrayItem(1, cur)
				i++
			}
			return v
		}
		_, err := storedDoc(deep(maxDocDepth))
		require.NoError(t, err)
		_, err = storedDoc(deep(maxDocDepth + 2))
		require.ErrorContains(t, err, "document is nested deeper than 511 levels")

		a := &anyenc.Arena{}
		self := a.NewObject()
		self.Set("n", nil)
		self.Set("self", self)
		_, err = storedDoc(self)
		require.ErrorContains(t, err, "document is nested deeper than 511 levels")
	})
}

// scanAll returns the documents of coll in a full scan, as JSON. The
// iterator is closed whatever an assertion does: left open, it would hold
// its read transaction, and the fixture's Close would wait for it.
func scanAll(t *testing.T, coll Collection) []string {
	t.Helper()
	iter, err := coll.Find(nil).Iter(ctx)
	require.NoError(t, err)
	defer func() { assert.NoError(t, iter.Close()) }()
	var docs []string
	for iter.Next() {
		doc, err := iter.Doc()
		require.NoError(t, err)
		docs = append(docs, doc.Value().String())
	}
	require.NoError(t, iter.Err())
	return docs
}
