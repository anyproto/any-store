package btree

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"math"
	"math/rand"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
)

// A write that fails half way returns the error, leaves no page pinned, and
// the savepoint before it brings every page back. The failures are ones a
// database can meet: a page read, a spill, and a damaged freelist, which fails
// an allocation or a free.

// countdownCodec fails a page read or write when left runs out: that one if
// once is set, and otherwise every one after it too.
type countdownCodec struct {
	Codec
	left atomic.Int64
	once bool
	err  error
}

func (c *countdownCodec) fail() error {
	if left := c.left.Add(-1); left == -1 || left < 0 && !c.once {
		return c.err
	}
	return nil
}

func (c *countdownCodec) Encrypt(dst, src []byte, pgno uint32, s *aeadScratch) ([]byte, error) {
	if err := c.fail(); err != nil {
		return nil, err
	}
	return c.Codec.Encrypt(dst, src, pgno, s)
}

func (c *countdownCodec) Decrypt(dst, src []byte, pgno uint32, s *aeadScratch, onError integrityHook) ([]byte, error) {
	if err := c.fail(); err != nil {
		return nil, err
	}
	return c.Codec.Decrypt(dst, src, pgno, s, onError)
}

// longKeyRows drives a namespace with keys up to three pages long and keeps
// the rows it should hold.
type longKeyRows struct {
	rows map[string]string
	keys []string // of rows, in no order
}

func (m *longKeyRows) clone() *longKeyRows {
	return &longKeyRows{rows: maps.Clone(m.rows), keys: slices.Clone(m.keys)}
}

func longKey(rng *rand.Rand, pageSize int) []byte {
	n := 8
	if rng.Intn(2) == 0 {
		n = 1 + rng.Intn(3*pageSize)
	}
	key := make([]byte, n)
	rng.Read(key)
	return key
}

// step deletes a row in deletes of ten steps and puts one in the others. The
// rows are changed only when the call succeeds.
func (m *longKeyRows) step(tx *WriteTx, ns *Namespace, rng *rand.Rand, pageSize, deletes int) error {
	if len(m.keys) > 0 && rng.Intn(10) < deletes {
		i := rng.Intn(len(m.keys))
		if err := tx.Delete(ns, []byte(m.keys[i])); err != nil {
			return err
		}
		delete(m.rows, m.keys[i])
		m.keys[i] = m.keys[len(m.keys)-1]
		m.keys = m.keys[:len(m.keys)-1]
		return nil
	}
	key, value := longKey(rng, pageSize), make([]byte, rng.Intn(pageSize/8))
	if err := tx.Put(ns, key, value); err != nil {
		return err
	}
	if _, found := m.rows[string(key)]; !found {
		m.keys = append(m.keys, string(key))
	}
	m.rows[string(key)] = string(value)
	return nil
}

// requireIn requires the committed namespace "t" of db to hold the rows and
// the file to be sound.
func (m *longKeyRows) requireIn(t *testing.T, db *DB) {
	t.Helper()
	tx, err := db.BeginRead()
	require.NoError(t, err)
	defer func() { require.NoError(t, tx.Rollback()) }()
	require.NoError(t, tx.IntegrityCheck())
	ns, err := tx.GetNamespace("t")
	require.NoError(t, err)
	c := tx.NewCursor(ns)
	defer c.Close()
	n := 0
	for err = c.First(); err == nil && c.Valid(); err = c.Next() {
		key, kerr := c.Key()
		require.NoError(t, kerr)
		value, verr := c.Value()
		require.NoError(t, verr)
		want, found := m.rows[string(key)]
		require.True(t, found && want == string(value), "row %d is not one of the model", n)
		n++
	}
	require.NoError(t, err)
	require.Equal(t, len(m.rows), n)
}

// dbImage is what a write transaction may change: the header, the size, and
// all pages but the freelist's leaves, whose bytes mean nothing.
type dbImage struct {
	header dbHeader
	size   uint32
	pages  map[uint32][]byte
}

func takeImage(t testing.TB, p *pager) dbImage {
	t.Helper()
	read := func(pgno uint32) []byte {
		pg, err := p.getPage(pgno)
		require.NoError(t, err)
		defer p.releasePage(pg)
		return bytes.Clone(pg.data)
	}
	im := dbImage{p.header, p.dbSize.Load(), map[uint32][]byte{}}
	free := map[uint32]bool{}
	for trunk := p.header.FirstFreelistPg; trunk != 0; {
		data := read(trunk)
		for i := range binary.BigEndian.Uint32(data[4:]) {
			free[binary.BigEndian.Uint32(data[8+4*i:])] = true
		}
		trunk = binary.BigEndian.Uint32(data)
	}
	for pgno := uint32(1); pgno <= im.size; pgno++ {
		if !free[pgno] {
			im.pages[pgno] = read(pgno)
		}
	}
	return im
}

// requireImage requires the database to be what it was when want was taken.
func requireImage(t testing.TB, want dbImage, p *pager, what string, args ...any) {
	t.Helper()
	got, msg := takeImage(t, p), fmt.Sprintf(what, args...)
	require.Equal(t, want.header, got.header, msg)
	require.Equal(t, want.size, got.size, msg)
	require.Equal(t, len(want.pages), len(got.pages), msg)
	for pgno, data := range want.pages {
		if !bytes.Equal(data, got.pages[pgno]) {
			require.FailNow(t, "a page has changed", "%s: page %d", msg, pgno)
		}
	}
}

// writeFaultStep makes one write of a workload over the whole tree code: rows
// with long keys in "t", and namespaces with long names, which come and go
// with rows of their own.
func writeFaultStep(tx *WriteTx, ns *Namespace, rng *rand.Rand, rows *longKeyRows, names map[string]bool, pageSize, deletes int) error {
	if rng.Intn(12) != 0 {
		return rows.step(tx, ns, rng, pageSize, deletes)
	}
	name := fmt.Sprintf("n%0*d", 3+pageSize/2*rng.Intn(3), rng.Intn(9))
	if names[name] {
		if err := tx.DeleteNamespace(name); err != nil {
			return err
		}
		delete(names, name)
		return nil
	}
	other, err := tx.CreateNamespace(name)
	if err != nil {
		return err
	}
	for range 12 {
		if err := tx.Put(other, longKey(rng, pageSize), nil); err != nil {
			return err
		}
	}
	names[name] = true
	return nil
}

// Each page read and each spill of a few writes fails in turn, that one only,
// so that an error nobody passes on is seen. The cache holds little, so that
// most pages are read again.
func TestWrite_EachReadAndSpillFails(t *testing.T) {
	const never = 1 << 40
	batches := 6
	if testing.Short() {
		batches = 2
	}
	inner, err := newCodecFromType(CipherAES256GCM, bytes.Repeat([]byte{7}, KeyLen))
	require.NoError(t, err)
	freshPageBufferPool(t)
	for _, tc := range []struct {
		pageSize, format uint32
		cache            int
	}{{512, 6, 12}, {512, 5, 20}, {4096, 6, 12}} {
		t.Run(fmt.Sprintf("page %d format %d", tc.pageSize, tc.format), func(t *testing.T) {
			codec := &countdownCodec{Codec: inner, once: true, err: errors.New("injected: input/output error")}
			codec.left.Store(never)
			db, err := testOpen(t, filepath.Join(t.TempDir(), "test.db"), Options{PageSize: tc.pageSize, SchemaFormat: tc.format, NoCommitSync: true, CacheSize: tc.cache, Codec: codec})
			require.NoError(t, err)
			defer func() { require.NoError(t, db.Close()) }()
			createNS(t, db, "t")
			begin := func() (*WriteTx, *Namespace) {
				tx, err := db.BeginWrite()
				require.NoError(t, err)
				ns, err := tx.GetNamespace("t")
				require.NoError(t, err)
				return tx, ns
			}
			rows, names := &longKeyRows{rows: map[string]string{}}, map[string]bool{}
			rng := rand.New(rand.NewSource(77))
			tx, ns := begin()
			for range 250 {
				require.NoError(t, writeFaultStep(tx, ns, rng, rows, names, int(tc.pageSize), 1))
			}
			require.NoError(t, tx.Commit())

			statements, transactions := 0, 0
			for batch := range batches {
				for n := int64(0); ; n++ {
					tx, ns := begin()
					before := takeImage(t, db.pager)
					after, afterNames := rows.clone(), maps.Clone(names)
					rng := rand.New(rand.NewSource(int64(batch)))
					codec.left.Store(n)
					id := 0
					for i := 0; i < 8 && err == nil; i++ {
						id, err = tx.Savepoint()
						require.NoError(t, err)
						err = writeFaultStep(tx, ns, rng, after, afterNames, int(tc.pageSize), 3+4*(batch%2))
						requireNoPins(t, db.pager)
					}
					failed := codec.left.Swap(never) < 0
					if !failed {
						require.NoError(t, err)
						require.NoError(t, tx.Commit())
						rows, names = after, afterNames
						rows.requireIn(t, db)
						break
					}
					require.ErrorIs(t, err, codec.err, "batch %d, fault %d", batch, n)
					err = nil
					if db.pager.errCode == nil {
						statements++
						require.NoError(t, tx.RollbackToSavepoint(id))
						require.NoError(t, tx.RollbackToSavepoint(0))
						requireImage(t, before, db.pager, "savepoint, batch %d, fault %d", batch, n)
					} else { // a failed spill ends the transaction
						transactions++
					}
					requireNoPins(t, db.pager)
					require.NoError(t, tx.Rollback())
					if n%5 == 0 {
						rows.requireIn(t, db)
					}
				}
			}
			t.Logf("%d reads and %d spills failed", statements, transactions)
			require.NotZero(t, statements)
			require.NotZero(t, transactions)
		})
	}
}

// damageFreelist leaves a freelist from which sound pages can be taken and
// then a page that is not in the file; with sound < 0 the first trunk is not,
// and every allocation and every free fails.
func damageFreelist(t *testing.T, p *pager, sound int) {
	t.Helper()
	if sound < 0 {
		p.header.FirstFreelistPg = p.dbSize.Load() + 1
		return
	}
	pg, err := p.getWritablePage(p.header.FirstFreelistPg)
	require.NoError(t, err)
	defer p.releasePage(pg)
	if have := int(binary.BigEndian.Uint32(pg.data[4:])); have <= sound {
		p.header.FirstFreelistPg = binary.BigEndian.Uint32(pg.data)
		require.NotZero(t, p.header.FirstFreelistPg, "too few free pages")
		damageFreelist(t, p, sound)
		return
	}
	// The last to be taken: by an allocation that asks for the page nearest to
	// another, and by one that takes the first and moves the last to its place.
	binary.BigEndian.PutUint32(pg.data[8+4*min(1, sound):], math.MaxUint32)
	binary.BigEndian.PutUint32(pg.data[4:], uint32(1+sound))
}

// Each allocation of a write fails in turn, and then every free.
func TestWrite_EachAllocationAndFreeFails(t *testing.T) {
	useCurrentFormat(t)
	writes := 160 // 40 with few deletes, then 40 with many, and so on
	if testing.Short() {
		writes = 80
	}
	for _, pageSize := range []uint32{512, 4096} {
		t.Run(fmt.Sprintf("page %d", pageSize), func(t *testing.T) {
			db := tempDBWithPageSize(t, pageSize)
			tx, err := db.BeginWrite()
			require.NoError(t, err)
			defer func() { require.NoError(t, tx.Rollback()) }()
			ns, err := tx.CreateNamespace("t")
			require.NoError(t, err)
			free, err := tx.CreateNamespace("free")
			require.NoError(t, err)
			rows, names := &longKeyRows{rows: map[string]string{}}, map[string]bool{}
			rng := rand.New(rand.NewSource(5))
			for range 200 {
				require.NoError(t, writeFaultStep(tx, ns, rng, rows, names, int(pageSize), 1))
			}
			require.NoError(t, tx.Put(free, []byte("k"), make([]byte, 2000*pageSize)))
			require.NoError(t, tx.DeleteNamespace("free"))

			allocations, frees := 0, 0
			for write := range writes {
				deletes := 3 + 5*(write/40%2)
				before := takeImage(t, db.pager)
				id, err := tx.Savepoint()
				require.NoError(t, err)
				run := func(rows *longKeyRows, names map[string]bool) error {
					return writeFaultStep(tx, ns, rand.New(rand.NewSource(int64(write))), rows, names, int(pageSize), deletes)
				}
				undo := func(what string, n int) {
					requireNoPins(t, db.pager)
					require.NoError(t, tx.RollbackToSavepoint(id))
					requireImage(t, before, db.pager, "write %d, %s %d", write, what, n)
				}
				require.NoError(t, run(rows.clone(), maps.Clone(names)))
				changed := db.pager.header.TotalFreelistPgs != before.header.TotalFreelistPgs
				undo("sound", 0)
				for n := -1; ; n++ {
					damageFreelist(t, db.pager, n)
					err := run(rows.clone(), maps.Clone(names))
					undo("allocation", n)
					if err != nil {
						require.ErrorIs(t, err, ErrCorrupt, "write %d, allocation %d", write, n)
						allocations++
						continue
					}
					if n >= 0 {
						break
					}
					require.False(t, changed, "write %d: a failed allocation or free is swallowed", write)
					frees++
				}
				require.NoError(t, run(rows, names))
				require.NoError(t, tx.ReleaseSavepoint(id))
			}
			t.Logf("%d failures, %d writes without any", allocations, frees)
			require.NotZero(t, allocations)
		})
	}
}
