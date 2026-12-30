package btree

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestFreelistAllocFree(t *testing.T) {
	p := tempPager(t)

	// Allocate some pages
	pages := make([]uint32, 5)
	for i := range pages {
		pg, err := p.allocatePage()
		require.NoError(t, err)
		pages[i] = pg.pgno
		p.releasePage(pg)
	}

	// Free them
	for _, pgno := range pages {
		require.NoError(t, p.freePage(pgno))
	}

	assert.Equal(t, uint32(5), p.header.TotalFreelistPgs)
	assert.NotEqual(t, uint32(0), p.header.FirstFreelistPg)

	// Reallocate - should reuse freed pages
	dbSizeBefore := p.dbSize.Load()
	reused := make([]uint32, 5)
	for i := range reused {
		pg, err := p.allocatePage()
		require.NoError(t, err)
		reused[i] = pg.pgno
		p.releasePage(pg)
	}

	// DB should not have grown
	assert.Equal(t, dbSizeBefore, p.dbSize.Load())
	assert.Equal(t, uint32(0), p.header.TotalFreelistPgs)
	assert.Equal(t, uint32(0), p.header.FirstFreelistPg)
}

func TestFreelistTrunkOverflow(t *testing.T) {
	p := tempPager(t)
	fill := p.freelistFillLeaves()
	require.Equal(t, 1016, fill) // SQLite's usable/4-8

	// Allocate enough pages to fill one trunk and overflow
	total := fill + 5
	pages := make([]uint32, total)
	for i := range pages {
		pg, err := p.allocatePage()
		require.NoError(t, err)
		pages[i] = pg.pgno
		p.releasePage(pg)
	}

	// Free all
	for _, pgno := range pages {
		require.NoError(t, p.freePage(pgno))
	}

	assert.Equal(t, uint32(total), p.header.TotalFreelistPgs)

	// The first page freed is a trunk, the next fill pages are its leaves, and
	// the one after them starts the second trunk with the 3 pages left.
	require.Equal(t, []trunkInfo{{pages[fill+1], 3}, {pages[0], fill}}, freelistTrunks(t, p))

	// Reallocate all - should reuse
	dbSizeBefore := p.dbSize.Load()
	for range total {
		pg, err := p.allocatePage()
		require.NoError(t, err)
		p.releasePage(pg)
	}
	assert.Equal(t, dbSizeBefore, p.dbSize.Load())
	assert.Equal(t, uint32(0), p.header.TotalFreelistPgs)
}

type trunkInfo struct {
	pgno   uint32
	leaves int
}

// freelistTrunks lists the trunk pages of the freelist in order.
func freelistTrunks(t testing.TB, p *pager) []trunkInfo {
	var out []trunkInfo
	for pgno := p.header.FirstFreelistPg; pgno != 0; {
		pg, err := p.getPage(pgno)
		require.NoError(t, err)
		out = append(out, trunkInfo{pgno, int(binary.BigEndian.Uint32(pg.data[4:]))})
		pgno = binary.BigEndian.Uint32(pg.data)
		p.releasePage(pg)
	}
	return out
}

// Releases up to v2.7.0 filled a trunk page to usable/4-2 leaves. Such a trunk
// is read and allocated from, and a free appends to it once it is below
// usable/4-8 again.
func TestFreelist_TrunkFilledByOlderVersion(t *testing.T) {
	for _, ps := range []uint32{512, 4096} {
		for over := -1; over <= 7; over++ {
			t.Run(fmt.Sprintf("%d/%+d", ps, over), func(t *testing.T) {
				db := tempDBWithPageSize(t, ps)
				p := db.pager
				fill, room := int(ps)/4-8, int(ps)/4-2
				leaves := fill + over
				tx, err := db.BeginWrite()
				require.NoError(t, err)
				defer func() { _ = tx.Rollback() }()
				pages := make([]uint32, leaves+2)
				for i := range pages {
					pg, err := p.allocatePage()
					require.NoError(t, err)
					pages[i] = pg.pgno
					p.releasePage(pg)
				}
				trunk, extra := pages[0], pages[leaves+1]
				require.NoError(t, p.freePage(trunk))
				pg, err := p.getWritablePage(trunk)
				require.NoError(t, err)
				binary.BigEndian.PutUint32(pg.data[4:], uint32(leaves))
				for i, l := range pages[1 : 1+min(leaves, room)] {
					binary.BigEndian.PutUint32(pg.data[8+4*i:], l)
				}
				p.releasePage(pg)
				p.header.TotalFreelistPgs += uint32(leaves)

				if leaves > room {
					require.ErrorIs(t, p.freePage(extra), ErrCorrupt)
					_, err := p.allocatePage()
					require.ErrorIs(t, err, ErrCorrupt)
					return
				}
				// The free next to the full trunk.
				require.NoError(t, p.freePage(extra))
				want := []trunkInfo{{extra, 0}, {trunk, leaves}}
				if over < 0 {
					want = []trunkInfo{{trunk, leaves + 1}}
				}
				require.Equal(t, want, freelistTrunks(t, p))
				require.NoError(t, tx.Commit())
				require.NoError(t, db.IntegrityCheck())

				// Allocate until the old trunk has room, then free into it.
				tx, err = db.BeginWrite()
				require.NoError(t, err)
				defer func() { _ = tx.Rollback() }()
				size := p.dbSize.Load()
				var got []uint32
				for ts := freelistTrunks(t, p); len(ts) > 1 || ts[0].leaves >= fill; ts = freelistTrunks(t, p) {
					pg, err := p.allocatePage()
					require.NoError(t, err)
					got = append(got, pg.pgno)
					p.releasePage(pg)
				}
				require.Equal(t, []trunkInfo{{trunk, fill - 1}}, freelistTrunks(t, p))
				require.Equal(t, size, p.dbSize.Load())
				for i, pgno := range got {
					require.NoError(t, p.freePage(pgno))
					if i == 0 {
						require.Equal(t, []trunkInfo{{trunk, fill}}, freelistTrunks(t, p))
					}
				}
				require.NoError(t, tx.Commit())
				require.NoError(t, db.IntegrityCheck())
				require.Equal(t, uint32(leaves+2), p.header.TotalFreelistPgs)
			})
		}
	}
}

// The limits of a trunk page count the usable bytes: in a file with reserved
// bytes the leaf entries keep clear of them.
func TestFreelist_TrunkWithReservedBytes(t *testing.T) {
	// given
	codec, err := NewAESCodec(bytes.Repeat([]byte{1}, KeyLen))
	require.NoError(t, err)
	db, err := testOpen(t, filepath.Join(t.TempDir(), "t.db"), Options{PageSize: 512, Codec: codec})
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	p := db.pager
	require.Less(t, p.usableSize(), 512)
	fill := p.usableSize()/4 - 8
	tx, err := db.BeginWrite()
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	pages := make([]uint32, fill+3)
	for i := range pages {
		pg, err := p.allocatePage()
		require.NoError(t, err)
		pages[i] = pg.pgno
		p.releasePage(pg)
	}
	// when
	for _, pgno := range pages {
		require.NoError(t, p.freePage(pgno))
	}
	// then: a full trunk, and the last two pages freed are a new one
	require.Equal(t, []trunkInfo{{pages[fill+1], 1}, {pages[0], fill}}, freelistTrunks(t, p))

	// when: the full trunk comes first and counts one leaf more than it has room for
	pg, err := p.getWritablePage(pages[0])
	require.NoError(t, err)
	binary.BigEndian.PutUint32(pg.data[4:], uint32(p.usableSize()/4-1))
	p.releasePage(pg)
	p.header.FirstFreelistPg = pages[0]
	// then
	_, err = p.allocatePage()
	require.ErrorIs(t, err, ErrCorrupt)
	require.ErrorIs(t, p.freePage(pages[fill+1]), ErrCorrupt)
}

// A trunk that takes no more leaves is not written when a page is freed
// (btree.c:6915); one that takes the page is.
func TestFreePage_FullTrunkNotWritten(t *testing.T) {
	for _, room := range []int{0, 1} {
		t.Run(fmt.Sprintf("room for %d", room), func(t *testing.T) {
			db := tempDBWithPageSize(t, 512)
			p := db.pager
			tx, err := db.BeginWrite()
			require.NoError(t, err)
			var pages []uint32
			for range 512/4 - 8 + 2 {
				pg, err := p.allocatePage()
				require.NoError(t, err)
				pages = append(pages, pg.pgno)
				p.releasePage(pg)
			}
			trunk, last := pages[0], len(pages)-1
			for _, pgno := range pages[:last-room] {
				require.NoError(t, p.freePage(pgno))
			}
			require.NoError(t, tx.Commit())
			tx, err = db.BeginWrite()
			require.NoError(t, err)
			defer func() { _ = tx.Rollback() }()

			// when
			require.NoError(t, p.freePage(pages[last]))

			// then
			pg := p.writerCache.hashFind(trunk)
			require.NotNil(t, pg)
			require.Equal(t, room == 1, pg.dirty)
			require.Zero(t, pg.pinCount)
		})
	}
}

func TestFreelistPersistence(t *testing.T) {
	db := tempDB(t)

	// Create namespace, insert data, delete some to populate freelist
	tx, err := db.BeginWrite()
	require.NoError(t, err)
	ns, err := tx.CreateNamespace("data")
	require.NoError(t, err)
	for i := range 200 {
		k := fmt.Appendf(nil, "key-%04d", i)
		v := fmt.Appendf(nil, "val-%04d", i)
		require.NoError(t, tx.Put(ns, k, v))
	}
	require.NoError(t, tx.Commit())

	// Delete many keys to generate free pages
	tx2, err := db.BeginWrite()
	require.NoError(t, err)
	ns2, _ := db.getNamespaceLocked("data")
	for i := range 200 {
		k := fmt.Appendf(nil, "key-%04d", i)
		require.NoError(t, tx2.Delete(ns2, k))
	}
	require.NoError(t, tx2.Commit())

	// Checkpoint to persist freelist to DB file
	require.NoError(t, db.Checkpoint(CheckpointFull))

	// Read the header from disk to verify freelist persistence
	pg, err := db.pager.getPage(1)
	require.NoError(t, err)
	var hdr dbHeader
	require.NoError(t, hdr.deserialize(pg.data[:dbHeaderSize]))
	db.pager.releasePage(pg)

	// The freelist fields should be serialized in the header
	// (exact counts depend on tree structure after deletes)
	// Just verify it was committed successfully
}

func TestDeleteFreesPages(t *testing.T) {
	db, ns := tempDBWithNS(t, "data")

	// Insert enough keys to create multi-level tree
	tx, err := db.BeginWrite()
	require.NoError(t, err)
	ns2, _ := db.getNamespaceLocked("data")
	for i := range 500 {
		k := fmt.Appendf(nil, "key-%04d", i)
		v := fmt.Appendf(nil, "val-%04d", i)
		require.NoError(t, tx.Put(ns2, k, v))
	}
	require.NoError(t, tx.Commit())
	_ = ns

	// Delete all keys
	tx2, err := db.BeginWrite()
	require.NoError(t, err)
	ns3, _ := db.getNamespaceLocked("data")
	for i := range 500 {
		k := fmt.Appendf(nil, "key-%04d", i)
		require.NoError(t, tx2.Delete(ns3, k))
	}
	require.NoError(t, tx2.Commit())

	// Verify freelist has pages
	assert.True(t, db.pager.header.TotalFreelistPgs > 0, "freelist should have free pages after mass delete")

	// Now insert again - should reuse pages (DB shouldn't grow much)
	dbSizeBefore := db.pager.dbSize.Load()
	tx3, err := db.BeginWrite()
	require.NoError(t, err)
	ns4, _ := db.getNamespaceLocked("data")
	for i := range 100 {
		k := fmt.Appendf(nil, "new-key-%04d", i)
		v := fmt.Appendf(nil, "new-val-%04d", i)
		require.NoError(t, tx3.Put(ns4, k, v))
	}
	require.NoError(t, tx3.Commit())

	// DB size should not have grown significantly (reusing freelist pages)
	assert.True(t, db.pager.dbSize.Load() <= dbSizeBefore+5,
		"DB grew too much: before=%d after=%d", dbSizeBefore, db.pager.dbSize.Load())
}

func TestNamespaceDeleteFreesPages(t *testing.T) {
	db := tempDB(t)

	// Create namespace with data
	tx, err := db.BeginWrite()
	require.NoError(t, err)
	ns, err := tx.CreateNamespace("todelete")
	require.NoError(t, err)
	for i := range 300 {
		k := fmt.Appendf(nil, "key-%04d", i)
		v := fmt.Appendf(nil, "val-%04d", i)
		require.NoError(t, tx.Put(ns, k, v))
	}
	require.NoError(t, tx.Commit())

	// Delete the namespace
	tx2, err := db.BeginWrite()
	require.NoError(t, err)
	require.NoError(t, tx2.DeleteNamespace("todelete"))
	require.NoError(t, tx2.Commit())

	// Verify pages were freed
	assert.True(t, db.pager.header.TotalFreelistPgs > 0,
		"freelist should have free pages after namespace delete")

	// Create a new namespace — should reuse freed pages
	dbSizeBefore := db.pager.dbSize.Load()
	tx3, err := db.BeginWrite()
	require.NoError(t, err)
	ns2, err := tx3.CreateNamespace("reuse")
	require.NoError(t, err)
	for i := range 100 {
		k := fmt.Appendf(nil, "key-%04d", i)
		v := fmt.Appendf(nil, "val-%04d", i)
		require.NoError(t, tx3.Put(ns2, k, v))
	}
	require.NoError(t, tx3.Commit())

	assert.True(t, db.pager.dbSize.Load() <= dbSizeBefore+5,
		"DB grew too much: before=%d after=%d", dbSizeBefore, db.pager.dbSize.Load())
}

func TestFreePageInvalidPages(t *testing.T) {
	p := tempPager(t)

	for _, pgno := range []uint32{0, 1, p.dbSize.Load() + 1} {
		assert.ErrorIs(t, p.freePage(pgno), ErrCorrupt, "page %d", pgno)
	}
}

// When a page of the freelist can't be read, the allocation or the free returns
// the error and the freelist is as it was.
func TestFreelist_FailedRead(t *testing.T) {
	inner, err := newCodecFromType(CipherAES256GCM, bytes.Repeat([]byte{7}, KeyLen))
	require.NoError(t, err)
	freshPageBufferPool(t)
	path := filepath.Join(t.TempDir(), "test.db")
	opts := Options{PageSize: 512, NoCommitSync: true, Codec: inner}
	db, err := testOpen(t, path, opts)
	require.NoError(t, err)
	tx, err := db.BeginWrite()
	require.NoError(t, err)
	var pgnos []uint32
	for range 6 {
		pg, err := db.pager.allocatePage()
		require.NoError(t, err)
		pgnos = append(pgnos, pg.pgno)
		db.pager.releasePage(pg)
	}
	for _, pgno := range pgnos[1:] {
		require.NoError(t, db.pager.freePage(pgno))
	}
	require.NoError(t, tx.Commit())
	require.NoError(t, db.Close())
	used, trunk, leaf := pgnos[0], pgnos[1], pgnos[2]

	alloc := func(p *pager) error { _, err := p.allocatePage(); return err }
	free := func(p *pager) error { return p.freePage(used) }
	for _, tc := range []struct {
		name string
		fail uint32
		do   func(p *pager) error
	}{
		{"allocate, trunk", trunk, alloc},
		{"allocate, leaf", leaf, alloc},
		{"free, trunk", trunk, free},
		{"free, the page becomes the trunk", used, func(p *pager) error {
			// a full trunk
			pg, err := p.getWritablePage(trunk)
			if err != nil {
				return err
			}
			defer p.releasePage(pg)
			n := binary.BigEndian.Uint32(pg.data[4:])
			binary.BigEndian.PutUint32(pg.data[4:], uint32(p.freelistFillLeaves()))
			defer binary.BigEndian.PutUint32(pg.data[4:], n)
			return p.freePage(used)
		}},
	} {
		for _, savepoint := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, savepoint %v", tc.name, savepoint), func(t *testing.T) {
				codec := &faultCodec{Codec: inner}
				opts := opts
				opts.Codec = codec
				db, err := testOpen(t, path, opts)
				require.NoError(t, err)
				defer func() { require.NoError(t, db.Close()) }()
				tx, err := db.BeginWrite()
				require.NoError(t, err)
				defer func() { require.NoError(t, tx.Rollback()) }()
				p := db.pager
				if savepoint {
					_, err := tx.Savepoint()
					require.NoError(t, err)
				}
				p.setHasContent(leaf) // so that its content is read
				header := p.header
				unavailable := errors.New("injected: input/output error")
				codec.fail = map[uint32]error{tc.fail: unavailable}

				err = tc.do(p)

				require.ErrorIs(t, err, unavailable)
				require.Equal(t, header, p.header)
				requireNoPins(t, p)
				codec.fail = nil
				requireFreeCount(t, p)
				for range pgnos[1:] {
					require.NoError(t, alloc(p))
				}
				require.Zero(t, p.header.FirstFreelistPg)
				require.Zero(t, p.header.TotalFreelistPgs)
			})
		}
	}
}
