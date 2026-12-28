package vivf

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/rand"
	"path/filepath"
	"testing"

	"github.com/anyproto/any-store/v2/internal/btree"
	"github.com/stretchr/testify/require"
)

// clusteredVecs draws n vectors from `centers` Gaussian clusters — a stand-in for
// real embeddings (which have cluster structure, unlike uniform-random vectors).
func clusteredVecs(n, dim, centers int, seed int64) [][]float32 {
	rng := rand.New(rand.NewSource(seed))
	cs := make([][]float32, centers)
	for c := range cs {
		v := make([]float32, dim)
		for d := range v {
			v[d] = rng.Float32()*2 - 1
		}
		cs[c] = v
	}
	out := make([][]float32, n)
	for i := range out {
		base := cs[rng.Intn(centers)]
		v := make([]float32, dim)
		for d := range v {
			v[d] = base[d] + float32(rng.NormFloat64())*0.1
		}
		out[i] = v
	}
	return out
}

func bid(i int) []byte {
	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, uint64(i+1))
	return b
}

func openMem(t testing.TB) *btree.DB {
	t.Helper()
	db, err := btree.Open(":memory:", btree.Options{InMemory: true})
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func buildStore(t testing.TB, db *btree.DB, p StoreParams, vecs [][]float32) {
	t.Helper()
	ids := make([][]byte, len(vecs))
	for i := range vecs {
		ids[i] = bid(i)
	}
	wtx, err := db.BeginWrite()
	require.NoError(t, err)
	_, err = BulkBuild(wtx, "ivf", p, ids, vecs)
	require.NoError(t, err)
	require.NoError(t, wtx.Commit())
}

// TestStoreSmall exercises build -> search -> insert -> delete on a real
// in-memory btree with clustered synthetic data.
func TestStoreSmall(t *testing.T) {
	const (
		n   = 4000
		dim = 64
		k   = 10
	)
	vecs := clusteredVecs(n, dim, 40, 7)
	db := openMem(t)
	p := StoreParams{Dim: dim, NList: 64, Assign: 2, NProbe: 16, Normalize: true, KMeansPP: true, Seed: 1}
	buildStore(t, db, p, vecs)

	rtx, err := db.BeginRead()
	require.NoError(t, err)
	ix, err := OpenTx(rtx, "ivf")
	require.NoError(t, err)

	// A query equal to vecs[100] must return doc 100 first (distance ~0).
	cands, err := ix.SearchCandidates(rtx, vecs[100], 50)
	require.NoError(t, err)
	require.NotEmpty(t, cands)
	require.Equal(t, bid(100), cands[0].DocID, "nearest of a stored vector is itself")
	for i := 1; i < len(cands); i++ {
		require.LessOrEqual(t, cands[i-1].Distance, cands[i].Distance, "candidates must be closest-first")
	}
	require.NoError(t, rtx.Rollback())

	// Insert a brand-new vector, then find it.
	newVec := clusteredVecs(1, dim, 40, 999)[0]
	wtx, err := db.BeginWrite()
	require.NoError(t, err)
	ixw, err := OpenTx(&wtx.ReadTx, "ivf")
	require.NoError(t, err)
	require.NoError(t, ixw.Insert(wtx, bid(99999), newVec))
	require.NoError(t, wtx.Commit())

	rtx, _ = db.BeginRead()
	ix, _ = OpenTx(rtx, "ivf")
	cands, err = ix.SearchCandidates(rtx, newVec, 50)
	require.NoError(t, err)
	require.Equal(t, bid(99999), cands[0].DocID, "inserted vector is its own nearest neighbour")
	require.NoError(t, rtx.Rollback())

	// Delete it; it must no longer appear.
	wtx, _ = db.BeginWrite()
	ixw, _ = OpenTx(&wtx.ReadTx, "ivf")
	removed, err := ixw.Delete(wtx, bid(99999))
	require.NoError(t, err)
	require.True(t, removed)
	require.NoError(t, wtx.Commit())

	rtx, _ = db.BeginRead()
	ix, _ = OpenTx(rtx, "ivf")
	cands, err = ix.SearchCandidates(rtx, newVec, 50)
	require.NoError(t, err)
	for _, c := range cands {
		require.NotEqual(t, bid(99999), c.DocID, "deleted vector must not be returned")
	}
	require.NoError(t, rtx.Rollback())
}

// TestStoreSearchDimMismatch: a query of the wrong length is an error, not a
// panic in the distance kernel (longer) or a score over a prefix (shorter).
func TestStoreSearchDimMismatch(t *testing.T) {
	const dim = 16
	vecs := clusteredVecs(200, dim, 4, 3)
	for _, normalize := range []bool{true, false} {
		t.Run(fmt.Sprintf("normalize=%v", normalize), func(t *testing.T) {
			db := openMem(t)
			buildStore(t, db, StoreParams{Dim: dim, NList: 4, Assign: 1, NProbe: 4, Normalize: normalize, Seed: 1}, vecs)
			rtx, err := db.BeginRead()
			require.NoError(t, err)
			defer func() { require.NoError(t, rtx.Rollback()) }()
			ix, err := OpenTx(rtx, "ivf")
			require.NoError(t, err)
			for _, n := range []int{0, dim - 1, dim + 1, 2 * dim} {
				q := make([]float32, n)
				copy(q, vecs[0])
				_, err := ix.SearchCandidates(rtx, q, 10)
				require.ErrorContains(t, err, "vivf: dim mismatch", "len=%d", n)
			}
			_, err = ix.SearchCandidates(rtx, vecs[0], 10)
			require.NoError(t, err)
		})
	}
}

// An earlier release stored an NProbe of 2^32 in the meta record's four bytes
// as 0. The index opens with the default instead, as a definition with
// NProbe 0 does, and a search probes cells and finds a stored vector; a
// rebuild writes the default to the record, also a rebuild of an index whose
// vectors were all deleted, which keeps its centroids and rewrites the
// record.
func TestStoreStoredNProbeZeroIsTheDefault(t *testing.T) {
	const dim, n = 16, 200
	for _, emptied := range []bool{false, true} {
		t.Run(fmt.Sprintf("emptied=%v", emptied), func(t *testing.T) {
			vecs := clusteredVecs(n, dim, 4, 3)
			db := openMem(t)
			buildStore(t, db, StoreParams{Dim: dim, NList: 4, Assign: 1, NProbe: 4, Seed: 1}, vecs)

			wtx, err := db.BeginWrite()
			require.NoError(t, err)
			vmeta, err := wtx.GetNamespace("ivf" + nsMeta)
			require.NoError(t, err)
			b, err := wtx.Get(vmeta, metaKey)
			require.NoError(t, err)
			mt, err := decodeMeta(b)
			require.NoError(t, err)
			mt.nprobe = 0
			require.NoError(t, wtx.Put(vmeta, metaKey, encodeMeta(mt)))
			require.NoError(t, wtx.Commit())

			inRead(t, db, func(rtx *btree.ReadTx) {
				ix, err := OpenTx(rtx, "ivf")
				require.NoError(t, err)
				require.Equal(t, defaultNProbe, ix.NProbe())
				cands, err := ix.SearchCandidates(rtx, vecs[17], 5)
				require.NoError(t, err)
				require.NotEmpty(t, cands)
				require.Equal(t, bid(17), cands[0].DocID)
			})

			if emptied {
				wtx, err = db.BeginWrite()
				require.NoError(t, err)
				ix, err := OpenTx(&wtx.ReadTx, "ivf")
				require.NoError(t, err)
				for i := range n {
					_, err = ix.Delete(wtx, bid(i))
					require.NoError(t, err)
				}
				require.NoError(t, wtx.Commit())
			}

			wtx, err = db.BeginWrite()
			require.NoError(t, err)
			_, err = Rebuild(wtx, "ivf")
			require.NoError(t, err)
			require.NoError(t, wtx.Commit())
			inRead(t, db, func(rtx *btree.ReadTx) {
				ix, err := OpenTx(rtx, "ivf")
				require.NoError(t, err)
				st, err := ix.Stats(rtx)
				require.NoError(t, err)
				require.Equal(t, defaultNProbe, st.NProbe, "the rebuilt record")
				if emptied {
					require.Zero(t, st.Count)
				}
			})
		})
	}
}

// A closure above 255, which an earlier release took and stored in an index's
// meta record, places a vector in at most 255 cells, the count its :doc
// record holds in one byte: an insert into such an index writes 255 entries
// and a delete removes all of them, where 300 left the cells it could not
// count behind. A build and a rebuild of the closure place every vector in
// 255 cells, and write 255 to the record.
func TestStoreClosureAbove255(t *testing.T) {
	const dim, n, closure = 2, 300, 300
	vecs := clusteredVecs(n, dim, n, 5)
	db := openMem(t)
	buildStore(t, db, StoreParams{Dim: dim, NList: n, Assign: closure, NProbe: 4, Seed: 1}, vecs)
	cellsAre := func(want int) {
		t.Helper()
		inRead(t, db, func(rtx *btree.ReadTx) {
			ns, err := rtx.GetNamespace("ivf" + nsCell)
			require.NoError(t, err)
			got, err := rtx.Count(ns)
			require.NoError(t, err)
			require.Equal(t, want, got)
			ix, err := OpenTx(rtx, "ivf")
			require.NoError(t, err)
			st, err := ix.Stats(rtx)
			require.NoError(t, err)
			require.Equal(t, maxDocCells, st.Assign)
		})
	}
	cellsAre(n * maxDocCells)

	// The meta record as an earlier release wrote it.
	wtx, err := db.BeginWrite()
	require.NoError(t, err)
	vmeta, err := wtx.GetNamespace("ivf" + nsMeta)
	require.NoError(t, err)
	b, err := wtx.Get(vmeta, metaKey)
	require.NoError(t, err)
	mt, err := decodeMeta(b)
	require.NoError(t, err)
	mt.assign = closure
	require.NoError(t, wtx.Put(vmeta, metaKey, encodeMeta(mt)))
	require.NoError(t, wtx.Commit())

	extra := clusteredVecs(1, dim, 1, 9)[0]
	wtx, err = db.BeginWrite()
	require.NoError(t, err)
	ix, err := OpenTx(&wtx.ReadTx, "ivf")
	require.NoError(t, err)
	require.NoError(t, ix.Insert(wtx, bid(n), extra))
	vdoc, err := wtx.GetNamespace("ivf" + nsDoc)
	require.NoError(t, err)
	rec, err := wtx.Get(vdoc, bid(n))
	require.NoError(t, err)
	_, cells := decodeDocCells(rec)
	require.Len(t, cells, maxDocCells)
	vcell, err := wtx.GetNamespace("ivf" + nsCell)
	require.NoError(t, err)
	got, err := wtx.Count(vcell)
	require.NoError(t, err)
	require.Equal(t, (n+1)*maxDocCells, got)
	removed, err := ix.Delete(wtx, bid(n))
	require.NoError(t, err)
	require.True(t, removed)
	got, err = wtx.Count(vcell)
	require.NoError(t, err)
	require.Equal(t, n*maxDocCells, got, "a delete removes every entry the insert wrote")
	require.NoError(t, wtx.Commit())

	wtx, err = db.BeginWrite()
	require.NoError(t, err)
	_, err = Rebuild(wtx, "ivf")
	require.NoError(t, err)
	require.NoError(t, wtx.Commit())
	cellsAre(n * maxDocCells)
}

// inRead runs check in a read transaction of db, rolled back whatever check
// does: a failed require ends the test's goroutine, and a read transaction
// it left open would make the cleanup's db.Close wait for it until the
// package timed out.
func inRead(t *testing.T, db *btree.DB, check func(rtx *btree.ReadTx)) {
	t.Helper()
	rtx, err := db.BeginRead()
	require.NoError(t, err)
	defer func() { _ = rtx.Rollback() }()
	check(rtx)
}

// TestStoreRecallReal builds the index on the real export and confirms its
// recall@10 against the exact ground truth (HNSW reaches ~0.97 on it).
func TestStoreRecallReal(t *testing.T) {
	if testing.Short() {
		t.Skip("recall diagnostic")
	}
	dir := vbenchDir()
	base, err := readF32(filepath.Join(dir, "base.f32"))
	if err != nil {
		t.Skipf("no ASV_VBENCH export at %s: %v", dir, err)
	}
	queries, err := readF32(filepath.Join(dir, "query.f32"))
	require.NoError(t, err)
	gt, err := readI32(filepath.Join(dir, "gt.i32"))
	require.NoError(t, err)
	qidx, err := readI32(filepath.Join(dir, "qidx.i32"))
	require.NoError(t, err)
	self := func(i int) int { return int(qidx[0][i]) }
	const k = 10
	dim := len(base[0])

	db := openMem(t)
	p := StoreParams{Dim: dim, NList: 256, Assign: 1, NProbe: 64, Normalize: true, KMeansPP: true, Seed: 42}
	buildStore(t, db, p, base)

	rtx, err := db.BeginRead()
	require.NoError(t, err)
	defer rtx.Rollback()
	ix, err := OpenTx(rtx, "ivf")
	require.NoError(t, err)

	const ef = 100
	var sum float64
	for i, q := range queries {
		cands, err := ix.SearchCandidates(rtx, q, ef)
		require.NoError(t, err)
		got := make([]int, 0, k)
		for _, c := range cands {
			label := int(binary.BigEndian.Uint64(c.DocID)) - 1
			got = append(got, label)
		}
		got = exclude(got, self(i), k)
		sum += recallVsGT(got, gt[i], k)
	}
	r := sum / float64(len(queries))
	t.Logf("btree-resident IVF-SQ recall@%d = %.4f (nlist=256 assign=1 nprobe=64 ef=%d) — HNSW=0.970", k, r, ef)
	require.GreaterOrEqual(t, r, 0.93)
}

// TestStoreEfCutIsDeterministic pins the (dist, label) tie-break on the ef-cut
// and the (distance, docId) total order of the output.
//
// The hazard: dedup.collect walks the pooled searcher's open-addressed table in
// SLOT order, so the permutation handed to the quickselect is a function of the
// table's SIZE — i.e. of the searcher's history, not of the query. With a
// distance-only cut, an exact-distance tie group straddling the ef boundary has
// its membership chosen arbitrarily per searcher: a cold (1024-slot) and a
// pre-grown (16384-slot) searcher select different candidates for the same
// query on the same snapshot, and Rows(Q) is not well-defined across verbs.
// The (dist, label) tie-break makes cs[:ef] the unique smallest ef.
func TestStoreEfCutIsDeterministic(t *testing.T) {
	const (
		n   = 300
		dim = 32
		ef  = 20
	)
	// 10 docs near the query at distinct distances + 290 byte-identical docs
	// (identical vectors ⇒ identical int8 records ⇒ exact distance ties). ef=20
	// needs 10 of the 290 ties: the cut lands inside the tie group.
	query := make([]float32, dim)
	for d := range query {
		query[d] = float32(d) / dim
	}
	tie := make([]float32, dim)
	for d := range tie {
		tie[d] = query[d] + 0.5
	}
	vecs := make([][]float32, n)
	for i := 0; i < 10; i++ {
		v := make([]float32, dim)
		for d := range v {
			v[d] = query[d] + float32(i+1)*0.01
		}
		vecs[i] = v
	}
	for i := 10; i < n; i++ {
		vecs[i] = tie
	}
	db := openMem(t)
	p := StoreParams{Dim: dim, NList: 4, Assign: 1, NProbe: 4, Seed: 1}
	buildStore(t, db, p, vecs)

	rtx, err := db.BeginRead()
	require.NoError(t, err)
	defer func() { require.NoError(t, rtx.Rollback()) }()

	search := func(ix *StoreIndex) []Candidate {
		out, serr := ix.SearchCandidates(rtx, query, ef)
		require.NoError(t, serr)
		require.Len(t, out, ef)
		return out
	}

	// Cold: a fresh StoreIndex, so its pooled searcher starts at the initial
	// 1024-slot dedup table.
	ixCold, err := OpenTx(rtx, "ivf")
	require.NoError(t, err)
	cold := search(ixCold)

	// Warm: a fresh StoreIndex whose pooled searcher is deliberately pre-grown
	// past 8192 slots (as a label-heavy earlier query would leave it), changing
	// the slot-order permutation dedup.collect emits.
	ixWarm, err := OpenTx(rtx, "ivf")
	require.NoError(t, err)
	s := getSearcher(&ixWarm.searchers)
	s.dedup.reset()
	for i := uint32(0); i < 8192; i++ {
		s.dedup.putMin(i, 0)
	}
	require.GreaterOrEqual(t, len(s.dedup.key), 8192, "pre-grow must actually grow the table")
	ixWarm.searchers.Put(s)
	warm := search(ixWarm)

	for i := range cold {
		require.Equal(t, cold[i].DocID, warm[i].DocID,
			"ef-cut membership/order diverged at rank %d between cold and pre-grown searchers", i)
		require.Equal(t, cold[i].Distance, warm[i].Distance)
	}
	// The output is the (distance, docId) TOTAL order — ties broken by docId.
	for i := 1; i < len(cold); i++ {
		if cold[i-1].Distance == cold[i].Distance {
			require.Negative(t, bytes.Compare(cold[i-1].DocID, cold[i].DocID),
				"exact-distance ties must be docId-ascending")
		} else {
			require.Less(t, cold[i-1].Distance, cold[i].Distance)
		}
	}
}

// emptyCellsStore holds n vectors of dim 2 on a line, i at (i, 0), in nlist
// cells of about n/nlist neighbours each.
func emptyCellsStore(t *testing.T, db *btree.DB, n, nlist, nprobe int) {
	t.Helper()
	vecs := make([][]float32, n)
	for i := range vecs {
		vecs[i] = []float32{float32(i), 0}
	}
	buildStore(t, db, StoreParams{Dim: 2, NList: nlist, Assign: 1, NProbe: nprobe, KMeansPP: true, Seed: 1}, vecs)
}

func deleteRange(t *testing.T, db *btree.DB, from, to int) {
	t.Helper()
	wtx, err := db.BeginWrite()
	require.NoError(t, err)
	ix, err := OpenTx(&wtx.ReadTx, "ivf")
	require.NoError(t, err)
	for i := from; i < to; i++ {
		ok, err := ix.Delete(wtx, bid(i))
		require.NoError(t, err)
		require.True(t, ok)
	}
	require.NoError(t, wtx.Commit())
}

// A cell emptied by deletes does not count towards nprobe: the search goes on to
// the nearest cells that hold vectors, however many are empty before them.
func TestStoreEmptyCellsNotProbed(t *testing.T) {
	const n, nlist, nprobe = 2000, 50, 3
	db := openMem(t)
	emptyCellsStore(t, db, n, nlist, nprobe)
	search := func(q float32, ef int) []Candidate {
		t.Helper()
		rtx, err := db.BeginRead()
		require.NoError(t, err)
		defer func() { require.NoError(t, rtx.Rollback()) }()
		ix, err := OpenTx(rtx, "ivf")
		require.NoError(t, err)
		out, err := ix.SearchCandidates(rtx, []float32{q, 0}, ef)
		require.NoError(t, err)
		return out
	}
	before := len(search(0, n))
	require.Less(t, before, n/2, "nprobe cells hold a part of the vectors")

	deleteRange(t, db, 0, n/2)
	got := search(0, 5)
	require.Len(t, got, 5)
	for i, c := range got {
		require.Equal(t, bid(n/2+i), c.DocID, "the nearest vector left, rank %d", i)
	}
	require.Less(t, len(search(0, n)), n/2, "still nprobe cells, not every one")

	deleteRange(t, db, n/2, n)
	require.Empty(t, search(0, 5), "no vector is left")
}

// Two distances that are NaN come last, in the order of the ids, not of the labels.
func TestStoreSearchNaNOrder(t *testing.T) {
	db := openMem(t)
	tx, err := db.BeginWrite()
	require.NoError(t, err)
	defer func() { require.NoError(t, tx.Rollback()) }()
	ix, err := BulkBuild(tx, "ivf", StoreParams{Dim: 1, NList: 1, NProbe: 1},
		[][]byte{bid(3), bid(1), bid(2)}, [][]float32{{4e19}, {4e19}, {1e19}})
	require.NoError(t, err)
	ix.byteDist = true // its squared norms and dot product are both past float32
	got, _, err := ix.SearchWide(&tx.ReadTx, []float32{1e19}, 3, 0)
	require.NoError(t, err)
	require.Len(t, got, 3)
	require.Equal(t, [][]byte{bid(2), bid(1), bid(3)}, [][]byte{got[0].DocID, got[1].DocID, got[2].DocID})
	require.True(t, got[1].Distance != got[1].Distance && got[2].Distance != got[2].Distance, "both are NaN")
}

// What a search allocates does not depend on how many cells it reads.
func TestStoreSearchAllocsPerCell(t *testing.T) {
	const n, nlist = 2000, 50
	db := openMem(t)
	emptyCellsStore(t, db, n, nlist, 1)
	rtx, err := db.BeginRead()
	require.NoError(t, err)
	defer func() { require.NoError(t, rtx.Rollback()) }()
	ix, err := OpenTx(rtx, "ivf")
	require.NoError(t, err)
	cur := rtx.NewCursor(ix.vcell)
	defer cur.Close()
	s := new(searcher) // of the test's own: the pool can drop one between two calls
	allocs := func(atLeast int) float64 {
		return testing.AllocsPerRun(20, func() {
			s.dedup.reset()
			_, err := ix.scanCells(s, cur, []float32{0, 0}, atLeast)
			require.NoError(t, err)
		})
	}
	require.InDelta(t, allocs(0), allocs(n), nlist/5, "one cell against all of them")
}

// A search that asks for few vectors still reads nprobe cells.
func TestStoreSearchWideNProbe(t *testing.T) {
	const n = 2000
	db := openMem(t)
	emptyCellsStore(t, db, n, 50, 5)
	rtx, err := db.BeginRead()
	require.NoError(t, err)
	defer func() { require.NoError(t, rtx.Rollback()) }()
	ix, err := OpenTx(rtx, "ivf")
	require.NoError(t, err)
	q := []float32{0, 0}
	want, _, err := ix.SearchWide(rtx, q, n, 0)
	require.NoError(t, err)
	got, _, err := ix.SearchWide(rtx, q, n, 1)
	require.NoError(t, err)
	require.Equal(t, want, got)
}

// SearchWide reads further cells, nearest first, until it has read atLeast
// vectors; more is false once there is no candidate left to return.
func TestStoreSearchWide(t *testing.T) {
	const n, nlist = 2000, 50
	db := openMem(t)
	emptyCellsStore(t, db, n, nlist, 1)
	rtx, err := db.BeginRead()
	require.NoError(t, err)
	defer func() { require.NoError(t, rtx.Rollback()) }()
	ix, err := OpenTx(rtx, "ivf")
	require.NoError(t, err)
	q := []float32{0, 0}
	for _, tc := range []struct {
		ef, atLeast int
		held        int // candidates, at least
		more        bool
	}{
		{10, 0, 10, true},     // the ef cut dropped vectors of the one cell
		{n, 0, 1, true},       // every vector of the cell, further cells unread
		{n, 500, 500, true},   // cells up to 500 vectors
		{100, 500, 100, true}, // the 100 nearest of them
		{n, n, n, false},      // the whole index
		{n, 10 * n, n, false}, // and no more than it holds
		{n - 1, n, n - 1, true},
	} {
		got, more, err := ix.SearchWide(rtx, q, tc.ef, tc.atLeast)
		require.NoError(t, err)
		require.GreaterOrEqual(t, len(got), tc.held, "%+v", tc)
		require.LessOrEqual(t, len(got), tc.ef, "%+v", tc)
		require.Equal(t, tc.more, more, "%+v", tc)
		for i, c := range got {
			require.Equal(t, bid(i), c.DocID, "%+v: closest first, each once", tc)
		}
	}
}
