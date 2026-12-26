package btree

import (
	"bytes"
	"fmt"
	"maps"
	"math/rand"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

// dividerKey returns a random key that is awkward for a divider of the last
// key on the left plus a zero byte.
func dividerKey(r *rand.Rand, family string, u, seq int) []byte {
	ends := func(b []byte, n int) []byte { // zeros and a few ones
		for range r.Intn(n + 1) {
			b = append(b, byte(r.Intn(5)/4))
		}
		return b
	}
	body := func(n int) []byte {
		b := bytes.Repeat([]byte{7}, n)
		b[r.Intn(3)] = byte(r.Intn(3))
		return b
	}
	maxLocal := maxLocalPayload(u)
	switch family {
	case "zeros": // the empty key too
		return ends(nil, 11)
	case "local": // the divider is local, or spills by a few bytes
		return ends(body(maxLocal-4), 7)
	case "chain": // the zero byte is alone on a chain page, or not
		n := maxLocal + 1 + r.Intn(2*u)
		for (n-interiorLocalPayloadSize(n, u))%(u-4) != 0 {
			n++
		}
		return ends(body(n-3), 6)
	case "limit": // up to the record size limit of 1500 set by the test
		return ends(body(1500-r.Intn(3)-4), 4)
	default: // appends
		return append(fmt.Appendf(nil, "%06d", seq/4), make([]byte, seq%4)...)
	}
}

// eachDivider calls fn for every divider with its key, the largest key left of
// it and the smallest right of it, and returns the range of the tree.
func eachDivider(t testing.TB, bt *btree, pgno uint32, fn func(div, left, right []byte)) (first, last []byte) {
	pg, err := bt.getPage(pgno)
	require.NoError(t, err)
	defer bt.pager.releasePage(pg)
	n := int(pg.header.cellCount)
	if pg.header.isLeaf() {
		key := func(i int) []byte {
			k, err := leafFullKey(pg.data, int(pg.getCellOffset(i)), bt.leafLimits(), bt.pager, bt.walMaxFrame, bt.cache)
			require.NoError(t, err)
			return bytes.Clone(k)
		}
		return key(0), key(n - 1)
	}
	var div []byte
	for i := range n + 1 {
		child, err := pg.childAt(i)
		require.NoError(t, err)
		l, r := eachDivider(t, bt, child, fn)
		if i == 0 {
			first = l
		} else {
			fn(div, last, l)
		}
		last = r
		if i < n {
			k, _, err := bt.interiorCellFullKey(pg.data, int(pg.getCellOffset(i)), bt.usablePageSize())
			require.NoError(t, err)
			div = bytes.Clone(k)
		}
	}
	return first, last
}

// writeOldDividers replaces about half of the dividers by the first key on the
// right, as releases up to v2.7.0 wrote them.
func writeOldDividers(t testing.TB, bt *btree, pgno uint32, r *rand.Rand) (first []byte) {
	pg, err := bt.pager.getWritablePage(pgno)
	require.NoError(t, err)
	defer bt.pager.releasePage(pg)
	if pg.header.isLeaf() {
		k, err := leafFullKey(pg.data, int(pg.getCellOffset(0)), bt.leafLimits(), bt.pager, bt.walMaxFrame, bt.cache)
		require.NoError(t, err)
		return bytes.Clone(k)
	}
	right := pg.header.rightChild
	cells, err := bt.collectInteriorCells(pg)
	require.NoError(t, err)
	for i := range cells { // they alias a buffer that the next call reuses
		cells[i].key = bytes.Clone(cells[i].key)
	}
	u := bt.usablePageSize()
	size := func() (n int) {
		for _, c := range cells {
			n += 2 + interiorCellSizeWithOverflow(c.key, u)
		}
		return n
	}
	first = writeOldDividers(t, bt, cells[0].leftChild, r)
	for i := range cells {
		child := right
		if i+1 < len(cells) {
			child = cells[i+1].leftChild
		}
		k := writeOldDividers(t, bt, child, r)
		if was := cells[i].key; r.Intn(2) == 0 {
			if cells[i].key = k; size() > u-12 {
				cells[i].key = was
			}
		}
	}
	require.NoError(t, bt.rebuildInteriorPage(pg, cells, right))
	return first
}

// TestBalance_LeafDivider: the divider of two leaves is the last key on the
// left plus a zero byte. Keys that end in zeros or run into one another at the
// divider are found by a lookup and by a cursor from either side, also with
// dividers of older releases in the tree.
func TestBalance_LeafDivider(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		for _, ps := range []uint32{512, 4096} {
			for _, family := range []string{"zeros", "local", "chain", "append", "limit"} {
				for _, mixed := range []bool{false, true} {
					t.Run(fmt.Sprintf("legacy=%v/%d/%s/mixed=%v", legacy, ps, family, mixed), func(t *testing.T) {
						if legacy {
							useLegacyFormat(t)
						} else {
							useCurrentFormat(t)
						}
						if family == "limit" {
							setPayloadLimit(t, 1500)
						}
						testLeafDividers(t, ps, family, mixed)
					})
				}
			}
		}
	}
}

func testLeafDividers(t *testing.T, ps uint32, family string, mixed bool) {
	db := openModelDB(t, Options{PageSize: ps, CacheSize: 30})
	m := newModel(t, db, "", 1)
	r := m.r
	tx, err := db.BeginWrite()
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	atLimit, belowLimit := 0, 0 // dividers after a key at the size limit, and one byte below it
	for op := range modelOps() {
		if grow := op < 400 || op/200%2 == 0; grow == (r.Intn(6) > 0 || op < 400) || len(m.keys) == 0 {
			k := dividerKey(r, family, m.u, op)
			v := make([]byte, r.Intn(m.u/3))
			if r.Intn(8) == 0 {
				v = make([]byte, r.Intn(3*m.u))
			}
			if family == "limit" {
				v = v[:min(len(v), payloadLimit-len(k))]
			}
			r.Read(v)
			require.NoError(t, tx.Put(m.ns, k, v))
			m.set(k, v)
		} else {
			k := []byte(m.keys[r.Intn(len(m.keys))])
			require.NoError(t, tx.Delete(m.ns, k))
			m.unset(k)
		}
		if op%100 != 99 {
			continue
		}
		bt := writerBtree(tx, m.ns)
		if mixed {
			writeOldDividers(t, bt, bt.rootPage, r)
		}
		var divs [][]byte
		eachDivider(t, bt, bt.rootPage, func(div, left, right []byte) {
			divs = append(divs, div)
			require.Negative(t, bytes.Compare(left, div))
			require.LessOrEqual(t, bytes.Compare(div, right), 0)
			switch own := bytes.Equal(append(left, 0), div); {
			case len(left) == payloadLimit:
				atLimit++
			case len(left) == payloadLimit-1 && own && !bytes.Equal(div, right):
				belowLimit++
			case op < 400 && !mixed && family != "limit": // nothing was deleted yet
				require.True(t, own)
			}
		})
		requireFoundAround(t, tx, m, divs)
		require.NoError(t, tx.Commit())
		requireNoPins(t, db.pager)
		require.NoError(t, db.IntegrityCheck(), "op %d", op)
		tx, err = db.BeginWrite()
		require.NoError(t, err)
	}
	requireModel(t, &tx.ReadTx, m.ns, m.ref)
	if family == "limit" && modelOps() >= 1000 {
		require.Positive(t, atLimit)
		require.Positive(t, belowLimit)
	}
}

// requireFoundAround looks up every key, and seeks to each divider and to the
// keys next to it.
func requireFoundAround(t testing.TB, tx *WriteTx, m *model, divs [][]byte) {
	keys := slices.Sorted(maps.Keys(m.ref))
	for _, k := range keys {
		v, err := tx.Get(m.ns, []byte(k))
		require.NoError(t, err)
		require.True(t, bytes.Equal(v, m.ref[k]))
	}
	c := tx.NewCursor(m.ns)
	defer c.Close()
	at := func(i int) {
		if i < 0 || i >= len(keys) {
			require.False(t, c.Valid())
			return
		}
		k, err := c.Key()
		require.NoError(t, err)
		require.True(t, string(k) == keys[i], "want key %d", i)
	}
	for _, d := range divs {
		d = d[:len(d):len(d)]
		probes := [][]byte{d, append(d, 0), append(d, 1)}
		if len(d) > 0 {
			probes = append(probes, d[:len(d)-1])
		}
		for _, p := range probes {
			i, found := slices.BinarySearch(keys, string(p))
			require.NoError(t, c.Seek(p))
			at(i)
			if i < len(keys) {
				require.NoError(t, c.Previous())
				at(i - 1)
				require.NoError(t, c.Seek(p))
				require.NoError(t, c.Next())
				at(i + 1)
			}
			if _, err := tx.Get(m.ns, p); !found {
				require.ErrorIs(t, err, ErrKeyNotFound)
			}
			if i > 3 {
				require.NoError(t, c.Seek([]byte(keys[i-3])))
				n, err := c.CountUntil(p, false)
				require.NoError(t, err)
				require.Equal(t, 3, n)
			}
		}
	}
}
