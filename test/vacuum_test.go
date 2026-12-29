package test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand"
	"os"
	"path/filepath"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
)

// vacuumDoc is version v of document i, with a value for each index of
// vacuumColl. No two have the same vector, and hardly two are as far from the
// one that vacuumKnn asks for: among equal ones a graph may answer with any.
func vacuumDoc(i, v int) *anyenc.Value {
	sparse := ""
	if i%3 == 0 {
		sparse = fmt.Sprintf(`"s":%d,`, i+v)
	}
	r := rand.New(rand.NewSource(int64(i)<<20 | int64(v)))
	return anyenc.MustParseJson(fmt.Sprintf(
		`{"id":%d,"a":%d,"u":"u%d-%d","tags":[%d,%d],%s"v":%d,"text":"word%d version%d common","x":[%d,%d,%d,%d]}`,
		i, (i+v)%7, i, v, i%5, 5+v%3, sparse, v, i%5, v, r.Intn(10000), r.Intn(10000), r.Intn(10000), r.Intn(10000)))
}

// vacuumKnn asks the vector index for the k documents that are nearest to a
// vector.
func vacuumKnn(c anystore.Collection, index string, k int) anystore.Query {
	return c.Find(fmt.Sprintf(`{"x":{"$knn":{"$query":[6000,3000,7000,4000],"$k":%d,"$index":%q}}}`, k, index))
}

// vacuumIndexes has an index of each kind.
var vacuumIndexes = []anystore.IndexInfo{
	{Name: "a", Fields: []string{"a"}},
	{Name: "au", Fields: []string{"-a", "u"}},
	{Name: "u", Fields: []string{"u"}, Unique: true},
	{Name: "s", Fields: []string{"s"}, Sparse: true},
	{Name: "tags", Fields: []string{"tags"}},
	{Name: "text", Kind: anystore.IndexKindFulltext, Fields: []string{"text"}},
	{Name: "graph", Kind: anystore.IndexKindVector, Vector: &anystore.VectorParams{Field: "x", Dim: 4, Metric: anystore.VectorL2}},
	{Name: "hybrid", Kind: anystore.IndexKindVector, Vector: &anystore.VectorParams{Field: "x", Dim: 4, Metric: anystore.VectorL2,
		Mode: anystore.VectorModeHybrid, HybridCacheVectors: true}},
	{Name: "exact", Kind: anystore.IndexKindVector, Vector: &anystore.VectorParams{Field: "x", Dim: 4, Metric: anystore.VectorL2, Mode: anystore.VectorModeBruteForce}},
	{Name: "cells", Kind: anystore.IndexKindVector, Vector: &anystore.VectorParams{Field: "x", Dim: 4, Metric: anystore.VectorL2, Mode: anystore.VectorModeIVFSQ}},
}

// vacuumColl creates the collection name with n documents of version 0 and all
// vacuumIndexes.
func vacuumColl(t testing.TB, db anystore.DB, name string, n int) anystore.Collection {
	t.Helper()
	c, err := db.CreateCollection(ctx, name)
	require.NoError(t, err)
	putVersion(ctx, t, c, n, 0)
	require.NoError(t, c.EnsureIndex(ctx, vacuumIndexes...))
	return c
}

// putVersion writes version v of the documents [0, n).
func putVersion(ctx context.Context, t testing.TB, c anystore.Collection, n, v int) {
	t.Helper()
	for i := range n {
		require.NoError(t, c.UpsertOne(ctx, vacuumDoc(i, v)))
	}
}

// beginRead begins a read transaction that ends with the test at the latest: the
// Close of a fixture waits for it.
func beginRead(t testing.TB, db anystore.DB) anystore.ReadTx {
	t.Helper()
	tx, err := db.ReadTx(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Commit() })
	return tx
}

// vacuumLook is what a transaction sees of c: its documents, and what each of
// vacuumIndexes that is not dropped answers.
func vacuumLook(ctx context.Context, t testing.TB, c anystore.Collection, dropped ...string) (look []string) {
	t.Helper()
	rows := func(what string, q anystore.Query) (n int) {
		t.Helper()
		it, err := q.Iter(ctx)
		require.NoError(t, err, what)
		defer func() { require.NoError(t, it.Close()) }()
		var got []string
		for it.Next() {
			doc, err := it.Doc()
			require.NoError(t, err, what)
			got = append(got, doc.Value().Get("id").String())
		}
		require.NoError(t, it.Err(), what)
		look = append(look, fmt.Sprintf("%s: %v", what, got))
		return len(got)
	}
	it, err := c.Find(nil).Sort("id").Iter(ctx)
	require.NoError(t, err)
	defer func() { require.NoError(t, it.Close()) }()
	for it.Next() {
		doc, err := it.Doc()
		require.NoError(t, err)
		look = append(look, doc.Value().String())
	}
	require.NoError(t, it.Err())

	for _, info := range vacuumIndexes {
		if slices.Contains(dropped, info.Name) {
			continue
		}
		answers := 0
		switch hint := (anystore.IndexHint{IndexName: info.Name, Boost: 1_000_000}); {
		case info.Kind == anystore.IndexKindVector:
			answers = rows(info.Name, vacuumKnn(c, info.Name, 7).Sort("id"))
		case info.Kind == anystore.IndexKindFulltext:
			for _, word := range []string{"word2", "version0", "version1", "version3", "common"} {
				answers += rows(word, c.Find(fmt.Sprintf(`{"$text":{"$search":%q}}`, word)).Sort("id"))
			}
		case info.Name == "tags":
			for tag := range 8 {
				answers += rows("tags", c.Find(fmt.Sprintf(`{"tags":%d}`, tag)).IndexHint(hint).Sort("id"))
			}
		case info.Name == "u":
			answers = rows("u", c.Find(`{"u":{"$gt":"u1"}}`).IndexHint(hint).Sort("u"))
		default:
			field := strings.TrimPrefix(info.Fields[0], "-")
			answers = rows(info.Name, c.Find(fmt.Sprintf(`{%q:{"$gte":0}}`, field)).IndexHint(hint).Sort(field, "id"))
		}
		require.Positive(t, answers, "the index %s has nothing to say", info.Name)
	}
	names := []string{}
	for _, idx := range c.GetIndexes() {
		names = append(names, idx.Info().Name)
	}
	slices.Sort(names)
	return append(look, fmt.Sprint(names))
}

type vacuumSide struct {
	*fixture
	c, dropped anystore.Collection
}

// vacuumStatistics is what the planner's statistics of the collection are stored
// as.
func vacuumStatistics(t testing.TB, s vacuumSide) map[string]anystore.IndexSketchInfo {
	t.Helper()
	stored := map[string]anystore.IndexSketchInfo{}
	for _, idx := range s.c.GetIndexes() {
		if info := idx.Info(); info.Kind != anystore.IndexKindRange {
			continue
		}
		name := idx.Info().Name
		sketch, err := s.DB.(anystore.IndexSketchInspector).InspectIndexSketch(ctx, s.c.Name(), name)
		require.NoError(t, err)
		stored[name] = sketch
	}
	return stored
}

// Everything works on after a vacuum as in a database that was not vacuumed,
// through handles opened before it.
func TestVacuum_HandlesGoOn(t *testing.T) {
	const n = 60
	var sides [2]vacuumSide // the first is vacuumed
	for i := range sides {
		fx := newFixture(t)
		pad := vacuumColl(t, fx, "pad", 20)
		sides[i] = vacuumSide{fx, vacuumColl(t, fx, "docs", n), vacuumColl(t, fx, "other", 5)}
		require.NoError(t, pad.Drop(ctx))
	}
	readFirst := false
	var dropped []string
	step := func(name string, do func(s vacuumSide) error) {
		t.Helper()
		require.NoError(t, sides[0].Vacuum(ctx), name)
		if readFirst = !readFirst; readFirst { // the handle takes its new roots in a reader
			vacuumLook(ctx, t, sides[0].c, dropped...)
		}
		for _, s := range sides {
			require.NoError(t, do(s), name)
			require.NoError(t, s.IntegrityCheck(ctx), name)
		}
		require.Equal(t, vacuumLook(ctx, t, sides[1].c, dropped...), vacuumLook(ctx, t, sides[0].c, dropped...), name)
		require.Equal(t, vacuumStatistics(t, sides[1]), vacuumStatistics(t, sides[0]), name)
	}
	step("nothing", func(vacuumSide) error { return nil })
	step("insert", func(s vacuumSide) error { return s.c.Insert(ctx, vacuumDoc(n, 0), vacuumDoc(n+1, 0)) })
	step("a duplicate", func(s vacuumSide) error {
		err := s.c.Insert(ctx, anyenc.MustParseJson(`{"id":1000,"u":"u1-0"}`))
		require.ErrorIs(t, err, anystore.ErrUniqueConstraint)
		return nil
	})
	step("update", func(s vacuumSide) error { putVersion(ctx, t, s.c, n/2, 1); return nil })
	step("update by a filter", func(s vacuumSide) error {
		_, err := s.c.Find(`{"a":3}`).Update(ctx, `{"$set":{"text":"version3 common"},"$inc":{"a":10}}`)
		return err
	})
	step("delete", func(s vacuumSide) error {
		for i := 5; i < 20; i++ {
			if err := s.c.DeleteId(ctx, i); err != nil {
				return err
			}
		}
		_, err := s.c.Find(`{"$text":{"$search":"word1"}}`).Delete(ctx)
		return err
	})
	step("compact a vector index", func(s vacuumSide) error { return s.c.CompactVectorIndex(ctx, "graph") })
	step("drop indexes", func(s vacuumSide) error {
		dropped = []string{"text", "a", "cells"}
		for _, name := range dropped {
			if err := s.c.DropIndex(ctx, name); err != nil {
				return err
			}
		}
		return nil
	})
	step("create them again", func(s vacuumSide) error {
		dropped = nil
		return s.c.EnsureIndex(ctx, vacuumIndexes...)
	})
	step("rename", func(s vacuumSide) error { return s.c.Rename(ctx, "renamed") })
	step("write to the renamed", func(s vacuumSide) error { putVersion(ctx, t, s.c, n, 2); return nil })
	step("drop another collection", func(s vacuumSide) error { return s.dropped.Drop(ctx) })
	step("create it again", func(s vacuumSide) error { vacuumColl(t, s, "other", 5); return nil })
	for _, s := range sides {
		_, err := s.dropped.Count(ctx)
		require.ErrorIs(t, err, anystore.ErrCollectionClosed, "a handle of a dropped collection")
	}
}

// Read transactions from before a vacuum, and from between several, read their
// own snapshot through the same handles, in turn, under the name the collection
// had then.
func TestVacuum_Generations(t *testing.T) {
	const n = 30
	// The readers of this test, whatever the machine's default is.
	fx := newFixture(t, &anystore.Config{ReadConcurrency: 8})
	pads := []anystore.Collection{vacuumColl(t, fx, "pad0", 10), vacuumColl(t, fx, "pad1", 10)}
	c := vacuumColl(t, fx, "docs", n)
	type snapshot struct {
		tx   anystore.ReadTx
		name string
		look []string
	}
	var snapshots []snapshot
	for v := range 4 {
		tx := beginRead(t, fx)
		snapshots = append(snapshots, snapshot{tx, c.Name(), vacuumLook(tx.Context(), t, c)})
		if v < len(pads) {
			require.NoError(t, pads[v].Drop(ctx)) // the trees move
		}
		if v == 1 {
			require.NoError(t, c.Rename(ctx, "renamed"))
		}
		require.NoError(t, fx.Vacuum(ctx))
		putVersion(ctx, t, c, n, v+1)
		now := vacuumLook(ctx, t, c)
		for _, s := range slices.Backward(snapshots) {
			require.Equal(t, s.look, vacuumLook(s.tx.Context(), t, c))
			h, err := fx.OpenCollection(s.tx.Context(), s.name)
			require.NoError(t, err)
			require.True(t, h == c)
			require.Equal(t, now, vacuumLook(ctx, t, c))
		}
	}
	for _, s := range snapshots {
		require.NoError(t, s.tx.Commit())
	}
	require.NoError(t, fx.IntegrityCheck(ctx))
}

// A collection opened for the first time after a vacuum, by a transaction from
// before it and by one that began since.
func TestVacuum_OpenedAfter(t *testing.T) {
	for _, oldFirst := range []bool{true, false} {
		fx := newFixture(t)
		pad := vacuumColl(t, fx, "pad", 10)
		c := vacuumColl(t, fx, "docs", 20)
		before := vacuumLook(ctx, t, c)
		require.NoError(t, pad.Drop(ctx))
		require.NoError(t, c.Close())
		tx := beginRead(t, fx)
		require.NoError(t, fx.Vacuum(ctx))

		first, second := tx.Context(), ctx
		if !oldFirst {
			first, second = second, first
		}
		c, err := fx.OpenCollection(first, "docs")
		require.NoError(t, err)
		require.Equal(t, before, vacuumLook(first, t, c))
		again, err := fx.OpenCollection(second, "docs")
		require.NoError(t, err)
		require.Equal(t, before, vacuumLook(second, t, again))
		putVersion(ctx, t, c, 20, 1)
		require.Equal(t, before, vacuumLook(tx.Context(), t, again))
		require.NotEqual(t, before, vacuumLook(ctx, t, again))
		require.NoError(t, tx.Commit())
		require.NoError(t, fx.IntegrityCheck(ctx))
	}
}

// An iterator opened before a vacuum ends with the rows it would have had.
func TestVacuum_OpenIterator(t *testing.T) {
	const n = 300
	fx := newFixture(t, &anystore.Config{ReadConcurrency: 8})
	pad := vacuumColl(t, fx, "pad", 10)
	c := vacuumColl(t, fx, "docs", n)
	require.NoError(t, pad.Drop(ctx))
	tx := beginRead(t, fx)
	var iterators []anystore.Iterator
	for _, ctx := range []context.Context{ctx, tx.Context()} {
		for _, q := range []anystore.Query{
			c.Find(nil),
			c.Find(`{"a":{"$gte":0}}`).IndexHint(anystore.IndexHint{IndexName: "a", Boost: 1_000_000}),
			c.Find(`{"$text":{"$search":"common"}}`),
			vacuumKnn(c, "graph", n),
		} {
			it, err := q.Iter(ctx)
			require.NoError(t, err)
			t.Cleanup(func() { _ = it.Close() })
			iterators = append(iterators, it)
		}
	}
	const read = 20
	for _, it := range iterators {
		for range read {
			require.True(t, it.Next())
		}
	}
	require.NoError(t, fx.Vacuum(ctx))
	putVersion(ctx, t, c, n, 1)
	for i, it := range iterators {
		rows := read
		for it.Next() {
			doc, err := it.Doc()
			require.NoError(t, err)
			require.Zero(t, doc.Value().GetInt("v"), "a document from after the vacuum")
			rows++
		}
		require.NoError(t, it.Err())
		require.Equal(t, n, rows, "iterator %d", i)
		require.NoError(t, it.Close())
	}
	require.NoError(t, tx.Commit())
}

// A handle stands for the collection it was opened for, whatever has its name
// after a vacuum.
func TestVacuum_RenamedAndRecreated(t *testing.T) {
	fx := newFixture(t)
	create := func(name string, id int) anystore.Collection {
		c, err := fx.CreateCollection(ctx, name)
		require.NoError(t, err)
		require.NoError(t, c.Insert(ctx, vacuumDoc(id, 0)))
		return c
	}
	requireID := func(c anystore.Collection, id int) {
		t.Helper()
		assertCollCount(t, c, 1)
		_, err := c.FindId(ctx, id)
		require.NoError(t, err)
	}
	first := create("dropped", 1)
	require.NoError(t, first.Drop(ctx))
	second, moved := create("dropped", 2), create("renamed", 3)
	require.NoError(t, moved.Rename(ctx, "moved"))
	third := create("renamed", 4)
	for range 2 {
		require.NoError(t, fx.Vacuum(ctx))
		require.ErrorIs(t, first.Insert(ctx, vacuumDoc(9, 0)), anystore.ErrCollectionClosed)
		requireID(second, 2)
		requireID(moved, 3)
		requireID(third, 4)
	}
	require.NoError(t, second.Drop(ctx))
	fourth := create("dropped", 5)
	require.NoError(t, fx.Vacuum(ctx))
	require.ErrorIs(t, second.Insert(ctx, vacuumDoc(9, 0)), anystore.ErrCollectionClosed)
	requireID(fourth, 5)
	names, err := fx.GetCollectionNames(ctx)
	require.NoError(t, err)
	require.ElementsMatch(t, []string{"dropped", "moved", "renamed"}, names)
}

// A ctx with a transaction is refused, and the transaction goes on.
func TestVacuum_TxInContext(t *testing.T) {
	fx, other := newFixture(t), newFixture(t)
	c := vacuumColl(t, fx, "docs", 5)
	for _, db := range []*fixture{fx, other} {
		rtx := beginRead(t, db)
		require.ErrorIs(t, fx.Vacuum(rtx.Context()), anystore.ErrTxInContext)
		wtx, err := db.WriteTx(ctx)
		require.NoError(t, err)
		require.ErrorIs(t, fx.Vacuum(wtx.Context()), anystore.ErrTxInContext)
		sp, err := db.WriteTx(wtx.Context())
		require.NoError(t, err)
		require.ErrorIs(t, fx.Vacuum(sp.Context()), anystore.ErrTxInContext)
		require.NoError(t, sp.Commit())
		if db == fx {
			assertCollCountInTx(rtx.Context(), t, c, 5)
			require.NoError(t, c.Insert(wtx.Context(), vacuumDoc(5, 0)))
		}
		require.NoError(t, wtx.Commit())
		require.NoError(t, rtx.Commit())
	}
	assertCollCount(t, c, 6)
	require.NoError(t, fx.Vacuum(ctx))
}

func TestVacuum_ClosedAndCancelled(t *testing.T) {
	fx := newFixture(t)
	c := vacuumColl(t, fx, "docs", 5)
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	require.ErrorIs(t, fx.Vacuum(cancelled), context.Canceled)
	// Behind a writer of this process it waits as long as ctx lets it.
	wtx, err := fx.WriteTx(ctx)
	require.NoError(t, err)
	short, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, fx.Vacuum(short), context.DeadlineExceeded)
	require.NoError(t, wtx.Rollback())
	assertCollCount(t, c, 5)
	require.NoError(t, fx.Close())
	require.ErrorIs(t, fx.Vacuum(ctx), anystore.ErrDBIsClosed)
}

// The free pages are gone with the commit, and the file is cut by Flush.
func TestVacuum_FreesPages(t *testing.T) {
	fx := newFixture(t)
	c := vacuumColl(t, fx, "docs", 300)
	stats := func() anystore.DBStats {
		stats, err := fx.Stats(ctx)
		require.NoError(t, err)
		return stats
	}
	_, err := c.Find(`{"id":{"$gte":30}}`).Delete(ctx)
	require.NoError(t, err)
	require.NoError(t, fx.Flush(ctx, 0, anystore.FlushModeCheckpointTruncate))
	deleted := stats()
	require.Greater(t, deleted.FreePageCount, deleted.PageCount/3)

	require.NoError(t, fx.Vacuum(ctx))
	now := stats()
	require.Zero(t, now.FreePageCount)
	require.LessOrEqual(t, now.PageCount, deleted.PageCount-deleted.FreePageCount)
	require.Equal(t, now.PageCount*now.PageSize, now.DataSizeBytes)
	require.Equal(t, deleted.TotalSizeBytes, now.TotalSizeBytes, "no checkpoint yet")
	require.NoError(t, fx.Flush(ctx, 0, anystore.FlushModeCheckpointTruncate))
	if fx.tmpDir == "" {
		return // in memory, Total is 0
	}
	require.Equal(t, now.DataSizeBytes, stats().TotalSizeBytes)
	wal, err := os.Stat(filepath.Join(fx.tmpDir, "any-store-test.db-wal"))
	require.NoError(t, err)
	require.Zero(t, wal.Size())
}

// A vacuum can make a database a little larger, when its pages end with longer keys
// afterwards than before. A page takes two of these documents, one with a long id and
// one with a short one. The short one is the second, until a document in front of them
// all moves each to the other place.
//
// The key above a page is the last id of the page, and one byte. It was a short one, and
// now it is a long one. Nine of these fit a page, so with the levels above there can be
// one page more for every eight.
func TestVacuum_LongIDs(t *testing.T) {
	fx := newFixture(t)
	c, err := fx.CreateCollection(ctx, "docs")
	require.NoError(t, err)
	const n = 3000
	rnd := rand.New(rand.NewSource(1))
	tx, err := fx.WriteTx(ctx)
	require.NoError(t, err)
	for i := 1; i <= n+1; i++ {
		i := i % (n + 1) // the last one is number 0
		id, value := fmt.Sprintf("%06d", i), make([]byte, 850)
		if i%2 == 1 {
			id, value = id+"/"+strings.Repeat("x", 400), value[:650]
		}
		rnd.Read(value)
		require.NoError(t, c.Insert(tx.Context(), anyenc.MustParseJson(fmt.Sprintf(`{"id":%q,"v":"%x"}`, id, value))))
	}
	require.NoError(t, tx.Commit())
	stats := func(db anystore.DB) anystore.DBStats {
		require.NoError(t, db.Flush(ctx, 0, anystore.FlushModeCheckpointTruncate))
		require.NoError(t, db.IntegrityCheck(ctx))
		stats, err := db.Stats(ctx)
		require.NoError(t, err)
		return stats
	}
	before := stats(fx)
	require.Zero(t, before.FreePageCount)

	dir := t.TempDir()
	require.NoError(t, fx.VacuumInto(ctx, filepath.Join(dir, "any-store-test.db")))
	require.NoError(t, fx.Vacuum(ctx))
	after := stats(fx)
	require.Greater(t, after.PageCount, before.PageCount)
	require.LessOrEqual(t, after.PageCount, before.PageCount+before.PageCount/8)
	if fx.tmpDir != "" { // in memory, Total is 0
		require.Equal(t, after.PageCount*after.PageSize, after.TotalSizeBytes)
	}
	require.Zero(t, after.FreePageCount)
	require.NoError(t, fx.Vacuum(ctx))
	require.Equal(t, after, stats(fx), "a second vacuum changes nothing")
	copied := stats(newFixturePath(t, dir))
	require.Equal(t, after.PageCount, copied.PageCount)
	require.Equal(t, copied.PageCount*copied.PageSize, copied.TotalSizeBytes)
	require.Zero(t, copied.FreePageCount)
	assertCollCount(t, c, n+1)
}

// A second vacuum finds every collection and index where the first one has put it, with
// long names too: the file has the same pages. What differs is the header, and the
// catalog's record that has the schema cookie in it. VacuumInto makes the same pages.
func TestVacuum_Again(t *testing.T) {
	skipIfInMemory(t, "reads the file")
	fx := newFixture(t)
	rnd := rand.New(rand.NewSource(1))
	name := func(i int) string {
		b := make([]byte, 1+rnd.Intn(250))
		for i := range b {
			b[i] = byte('a' + rnd.Intn(26))
		}
		return fmt.Sprint(string(b), i)
	}
	for i := range 100 {
		c, err := fx.CreateCollection(ctx, name(i))
		require.NoError(t, err)
		for j := range 3 {
			require.NoError(t, c.EnsureIndex(ctx, anystore.IndexInfo{Name: name(j), Fields: []string{fmt.Sprint("f", j)}}))
		}
		require.NoError(t, c.Insert(ctx, anyenc.MustParseJson(fmt.Sprintf(`{"id":%d,"f0":%d,"f1":1,"f2":2}`, i, i))))
	}
	file := func(path string) []byte {
		b, err := os.ReadFile(path)
		require.NoError(t, err)
		return b
	}
	vacuumed := func() []byte {
		require.NoError(t, fx.Vacuum(ctx))
		require.NoError(t, fx.Flush(ctx, 0, anystore.FlushModeCheckpointTruncate))
		require.NoError(t, fx.IntegrityCheck(ctx))
		return file(filepath.Join(fx.tmpDir, "any-store-test.db"))
	}
	other := func(a, b []byte) (pages []int) {
		const size = 4096
		require.Equal(t, len(a), len(b))
		for i := 0; i < len(a); i += size {
			if !bytes.Equal(a[i:i+size], b[i:i+size]) {
				pages = append(pages, 1+i/size)
			}
		}
		return pages
	}
	path := filepath.Join(t.TempDir(), "copy.db")
	require.NoError(t, fx.VacuumInto(ctx, path))
	first := vacuumed()
	require.Equal(t, []int{1}, other(file(path), first))
	for range 2 {
		again := vacuumed()
		require.LessOrEqual(t, len(other(first, again)), 2)
		first = again
	}
}

// An encrypted database is vacuumed and opens with the same configuration.
func TestVacuum_Encrypted(t *testing.T) {
	skipIfInMemory(t, "reopens the file")
	for name, enc := range map[string]anystore.EncryptionConfig{
		"passphrase": {Passphrase: []byte("a passphrase"), KDFIterations: 1000},
		"key":        {Key: bytes.Repeat([]byte{7}, 32)},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			fx := newFixturePath(t, dir, &anystore.Config{Encryption: enc})
			pad := vacuumColl(t, fx, "pad", 20)
			c := vacuumColl(t, fx, "docs", 20)
			require.NoError(t, pad.Drop(ctx))
			look := vacuumLook(ctx, t, c)
			require.NoError(t, fx.Vacuum(ctx))
			require.Equal(t, look, vacuumLook(ctx, t, c))
			require.NoError(t, fx.Close())
			fx = newFixturePath(t, dir, &anystore.Config{Encryption: enc})
			c, err := fx.OpenCollection(ctx, "docs")
			require.NoError(t, err)
			require.Equal(t, look, vacuumLook(ctx, t, c))
			report, err := fx.VerifyIntegrity(ctx)
			require.NoError(t, err)
			require.Empty(t, report.Errors)
		})
	}
}

// vacuumModel is what one writer of vacuumLoad has written: the version of each
// document it has not deleted.
type vacuumModel map[int]int

// A writer of vacuumLoad has documentsOfAWriter ids of its own. The first ones
// are nobody's: they are there to begin with.
const documentsOfAWriter = 100

func modelStart(who int) int { return (1 + 2*who) * documentsOfAWriter }

// vacuumLoad runs vacuums beside readers, two writers and schema changes, all
// through handles that stay open, until it has made rounds vacuums. who tells
// the documents and collections of two processes apart. ErrBusy is no failure
// if there are two. It returns what the writers have written.
func vacuumLoad(t testing.TB, db anystore.DB, who, rounds int, peers bool) vacuumModel {
	t.Helper()
	c, err := db.OpenCollection(ctx, "docs")
	require.NoError(t, err)
	var wg sync.WaitGroup
	var done atomic.Bool
	check := func(what string, err error, allowed ...error) bool {
		if err == nil {
			return true
		}
		if peers && errors.Is(err, anystore.ErrBusy) {
			return false
		}
		if !slices.ContainsFunc(allowed, func(a error) bool { return errors.Is(err, a) }) {
			assert.NoError(t, err, "process %d, %s", who, what)
			done.Store(true)
		}
		return false
	}
	run := func(do func(r *rand.Rand)) {
		seed := rand.Int63()
		wg.Go(func() {
			for r := rand.New(rand.NewSource(seed)); !done.Load(); {
				do(r)
			}
		})
	}

	models := [2]vacuumModel{{}, {}}
	for w, model := range models {
		base := modelStart(who) + w*documentsOfAWriter
		run(func(r *rand.Rand) {
			id, v := base+r.Intn(documentsOfAWriter), r.Intn(1000)
			if r.Intn(4) == 0 {
				if check("delete", c.DeleteId(ctx, id), anystore.ErrDocNotFound) {
					delete(model, id)
				}
			} else if check("upsert", c.UpsertOne(ctx, vacuumDoc(id, v))) {
				model[id] = v
			}
		})
	}
	for range 2 {
		run(func(r *rand.Rand) {
			tx, err := db.ReadTx(ctx)
			if !check("read transaction", err) {
				return
			}
			defer func() { check("end of a read transaction", tx.Commit()) }()
			count, err := c.Count(tx.Context())
			check("count", err)
			time.Sleep(time.Duration(r.Intn(5)) * time.Millisecond)
			for what, q := range map[string]anystore.Query{
				"index": c.Find(`{"a":{"$gte":0}}`).IndexHint(anystore.IndexHint{IndexName: "a", Boost: 1_000_000}).Sort("a"),
				"text":  c.Find(`{"$text":{"$search":"common"}}`),
				"graph": vacuumKnn(c, "graph", 5),
				"exact": vacuumKnn(c, "exact", 5),
				"cells": vacuumKnn(c, "cells", 5),
			} {
				want := count
				if what != "index" && what != "text" {
					want = 5
				}
				it, err := q.Iter(tx.Context())
				if !check(what, err) {
					continue
				}
				rows := 0
				for ; it.Next(); rows++ {
					doc, err := it.Doc()
					if !check(what, err) {
						break
					}
					got := doc.Value()
					if doc := vacuumDoc(got.GetInt("id"), got.GetInt("v")); doc.GetString("u") != got.GetString("u") {
						check(what, fmt.Errorf("wrong document %s", got))
						break
					}
				}
				check(what, it.Err())
				check(what, it.Close())
				if rows != want {
					check(what, fmt.Errorf("%d rows of %d", rows, want))
				}
			}
		})
	}
	// A collection is created, gets an index and a document, is renamed over the
	// one of the round before, and is closed or not.
	made, kept := fmt.Sprint("made", who), fmt.Sprint("kept", who)
	run(func(r *rand.Rand) {
		coll, err := db.Collection(ctx, made)
		if !check("create", err) {
			return
		}
		check("index", coll.EnsureIndex(ctx, anystore.IndexInfo{Name: "a", Fields: []string{"a"}}))
		check("upsert", coll.UpsertOne(ctx, vacuumDoc(1, 0)))
		last, err := db.OpenCollection(ctx, kept)
		if err == nil {
			err = last.Drop(ctx)
		}
		check("drop", err, anystore.ErrCollectionNotFound)
		if check("rename", coll.Rename(ctx, kept)) {
			count, err := coll.Find(`{"a":1}`).Count(ctx)
			if check("count of the renamed", err) && count != 1 {
				check("count of the renamed", fmt.Errorf("%d documents", count))
			}
		}
		if r.Intn(2) == 0 {
			check("close", coll.Close())
		}
	})
	for range rounds {
		check("vacuum", db.Vacuum(ctx))
		if done.Load() {
			break
		}
		if rand.Intn(3) == 0 {
			check("flush", db.Flush(ctx, 0, anystore.FlushModeCheckpointPassive))
		}
		time.Sleep(time.Millisecond)
	}
	done.Store(true)
	wg.Wait()
	maps.Copy(models[0], models[1])
	return models[0]
}

// requireModel checks that the documents of process who are those of the model,
// by id and by an index.
func requireModel(t testing.TB, db anystore.DB, who int, model vacuumModel) {
	t.Helper()
	c, err := db.OpenCollection(ctx, "docs")
	require.NoError(t, err)
	it, err := c.Find(fmt.Sprintf(`{"id":{"$gte":%d,"$lt":%d}}`, modelStart(who), modelStart(who+1))).Iter(ctx)
	require.NoError(t, err)
	defer func() { require.NoError(t, it.Close()) }()
	got := vacuumModel{}
	for it.Next() {
		doc, err := it.Doc()
		require.NoError(t, err)
		id, v := doc.Value().GetInt("id"), doc.Value().GetInt("v")
		require.Equal(t, vacuumDoc(id, v).String(), doc.Value().String())
		got[id] = v
	}
	require.NoError(t, it.Err())
	require.Equal(t, model, got)
	for id, v := range model {
		assertQueryCount(t, c.Find(fmt.Sprintf(`{"u":"u%d-%d"}`, id, v)), 1)
	}
}

func TestVacuum_Concurrent(t *testing.T) {
	fx := newFixture(t)
	vacuumColl(t, fx, "docs", documentsOfAWriter)
	model := vacuumLoad(t, fx, 0, 100, false)
	requireModel(t, fx, 0, model)
	require.NoError(t, fx.IntegrityCheck(ctx))
}

// A database whose file has lost its end, beside a log with a commit, opens. A
// read, a check, a vacuum and a copy of it are the same ErrCorrupt with MmapSize
// as without it, and not the end of the process.
func TestVacuum_FileCutShort(t *testing.T) {
	ops := []struct {
		name string
		run  func(db anystore.DB, dir string) error
	}{
		{"Find", func(db anystore.DB, _ string) (err error) {
			c, err := db.OpenCollection(ctx, "docs")
			if err != nil {
				return err
			}
			it, err := c.Find(nil).Iter(ctx)
			if err != nil {
				return err
			}
			for it.Next() {
				if _, err = it.Doc(); err != nil {
					break
				}
			}
			return errors.Join(err, it.Err(), it.Close())
		}},
		{"IntegrityCheck", func(db anystore.DB, _ string) error { return db.IntegrityCheck(ctx) }},
		{"Vacuum", func(db anystore.DB, _ string) error { return db.Vacuum(ctx) }},
		{"VacuumInto", func(db anystore.DB, dir string) error {
			return db.VacuumInto(ctx, filepath.Join(dir, "into.db"))
		}},
		{"Backup", func(db anystore.DB, dir string) error {
			return db.Backup(ctx, filepath.Join(dir, "backup.db"))
		}},
	}
	for _, encryption := range []anystore.EncryptionConfig{{}, {Key: bytes.Repeat([]byte{7}, 32)}} {
		src := filepath.Join(t.TempDir(), "src.db")
		open := func(path string, mmapSize int64) anystore.DB {
			db, err := anystore.Open(ctx, path, &anystore.Config{Encryption: encryption, MmapSize: mmapSize, DisableCheckpointOnClose: true})
			require.NoError(t, err)
			return db
		}
		db := open(src, 0)
		c, err := db.CreateCollection(ctx, "docs")
		require.NoError(t, err)
		insert := func(from, to int) {
			var docs []*anyenc.Value
			for i := from; i < to; i++ {
				docs = append(docs, anyenc.MustParseJson(fmt.Sprintf(`{"id":%d,"pad":%q}`, i, vacuumDoc(i, 0).String()+strings.Repeat("p", 500))))
			}
			require.NoError(t, c.Insert(ctx, docs...))
		}
		insert(0, 3000)
		require.NoError(t, db.Flush(ctx, 0, anystore.FlushModeCheckpointTruncate))
		insert(3000, 3005)
		require.NoError(t, db.Close())
		info, err := os.Stat(src)
		require.NoError(t, err)
		require.NoError(t, os.Truncate(src, info.Size()/2>>16<<16)) // at a page of the system

		for _, op := range ops {
			t.Run(fmt.Sprintf("%s, encrypted %v", op.name, encryption.Key != nil), func(t *testing.T) {
				run := func(mmapSize int64) (err error) {
					dir := t.TempDir()
					path := filepath.Join(dir, "docs.db")
					for _, suffix := range []string{"", "-wal"} {
						data, err := os.ReadFile(src + suffix)
						require.NoError(t, err)
						require.NoError(t, os.WriteFile(path+suffix, data, 0o600))
					}
					db := open(path, mmapSize)
					defer debug.SetPanicOnFault(debug.SetPanicOnFault(true))
					defer func() {
						if r := recover(); r != nil { // db stays open: its Close would wait for the read
							err = fmt.Errorf("the process would have ended: %v", r)
						}
					}()
					err = op.run(db, dir)
					require.NoError(t, db.Close())
					return err
				}
				for _, mmapSize := range []int64{0, 64 << 20} {
					err := run(mmapSize)
					require.ErrorIs(t, err, anystore.ErrCorrupt, mmapSize)
					require.ErrorContains(t, err, "the database file ends inside a page of the database", mmapSize)
				}
			})
		}
	}
}
