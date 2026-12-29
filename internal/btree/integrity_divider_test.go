package btree

import (
	"encoding/binary"
	"fmt"
	"math/rand"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestIntegrityCheck_DividerRange_PositiveRandom verifies that valid trees
// built via random insert / delete / update across several page sizes pass the
// strengthened divider-range check. This is the positive side of the proof:
// the new bound check does not produce false positives on healthy trees.
func TestIntegrityCheck_DividerRange_PositiveRandom(t *testing.T) {
	for _, pageSize := range []uint32{512, 1024, 4096} {
		pageSize := pageSize
		t.Run(fmt.Sprintf("pageSize=%d", pageSize), func(t *testing.T) {
			db := tempDBWithPageSize(t, pageSize)
			tx, err := db.BeginWrite()
			require.NoError(t, err)
			_, err = tx.CreateNamespace("t1")
			require.NoError(t, err)
			require.NoError(t, tx.Commit())

			rng := rand.New(rand.NewSource(int64(pageSize) * 7919))
			present := map[uint32]bool{}

			// Several rounds of mixed insert / delete / update with varying value
			// sizes (some forcing overflow), interleaved with integrity checks.
			for round := 0; round < 6; round++ {
				tx, err := db.BeginWrite()
				require.NoError(t, err)
				ns, err := db.getNamespaceLocked("t1")
				require.NoError(t, err)
				for op := 0; op < 400; op++ {
					k := uint32(rng.Intn(2000))
					key := binary.BigEndian.AppendUint32(nil, k)
					switch rng.Intn(3) {
					case 0, 1:
						valSize := rng.Intn(200)
						if rng.Intn(10) == 0 {
							valSize = pageSizeDependentBig(pageSize) // force overflow
						}
						require.NoError(t, tx.Put(ns, key, make([]byte, valSize)))
						present[k] = true
					case 2:
						if present[k] {
							require.NoError(t, tx.Delete(ns, key))
							delete(present, k)
						}
					}
				}
				require.NoError(t, tx.Commit())
				require.NoError(t, db.IntegrityCheck())
			}
		})
	}
}

func pageSizeDependentBig(pageSize uint32) int {
	// A value comfortably larger than maxLocalPayload to force overflow pages.
	return int(pageSize) * 3
}

// findInteriorPageWithCell walks the namespace tree and returns the page number
// of the first interior page that has >= 1 cell, along with that page's first
// divider key and its left child's largest key. Used to set up a precise
// divider-range violation.
func findFirstInterior(t *testing.T, bt *btree, pgno uint32) (interiorPgno uint32, ok bool) {
	t.Helper()
	pg, err := bt.getPage(pgno)
	require.NoError(t, err)
	if pg.header.isLeaf() {
		bt.pager.releasePage(pg)
		return 0, false
	}
	if pg.header.cellCount >= 1 {
		bt.pager.releasePage(pg)
		return pgno, true
	}
	rc := pg.header.rightChild
	bt.pager.releasePage(pg)
	return findFirstInterior(t, bt, rc)
}

// subtreeMaxKey returns the largest uint32 key in the subtree rooted at pgno.
func subtreeMaxKey(t *testing.T, bt *btree, pgno uint32) uint32 {
	t.Helper()
	pg, err := bt.getPage(pgno)
	require.NoError(t, err)
	usable := bt.usablePageSize()
	var maxKey uint32
	if pg.header.isLeaf() {
		n := int(pg.header.cellCount)
		for i := 0; i < n; i++ {
			off := int(pg.getCellOffset(i))
			k, _ := leafFullKey(pg.data, off, indexLimits(usable), bt.pager, bt.walMaxFrame, bt.cache)
			if len(k) == 4 {
				if v := binary.BigEndian.Uint32(k); v > maxKey {
					maxKey = v
				}
			}
		}
		bt.pager.releasePage(pg)
		return maxKey
	}
	n := int(pg.header.cellCount)
	children := make([]uint32, 0, n+1)
	for i := 0; i < n; i++ {
		off := int(pg.getCellOffset(i))
		_, lc, _ := bt.interiorCellFullKey(pg.data, off, usable)
		children = append(children, lc)
	}
	children = append(children, pg.header.rightChild)
	bt.pager.releasePage(pg)
	for _, c := range children {
		if v := subtreeMaxKey(t, bt, c); v > maxKey {
			maxKey = v
		}
	}
	return maxKey
}

// TestIntegrityCheck_DividerRange_CatchesPlantedViolation replaces the first
// divider of a valid multi-level tree. Keys at or above a divider go right, so it
// has to be larger than the largest key on its left and not larger than the first
// one on its right; the check must report every other one, and none of these.
//
// The dividers planted leave the parent page's own cells in order, so what is
// reported is the bound check, not the "key out of order" check.
func TestIntegrityCheck_DividerRange_CatchesPlantedViolation(t *testing.T) {
	key := func(i uint32) []byte { return binary.BigEndian.AppendUint32(nil, i) }
	for _, tc := range []struct {
		name    string
		divider func(leftMax uint32) []byte // the keys have no gaps: leftMax+1 is the first on the right
		want    string                      // the bound violated, "" for none
	}{
		{"the last key on the left and a zero byte", func(m uint32) []byte { return append(key(m), 0) }, ""},
		{"the first key on the right", func(m uint32) []byte { return key(m + 1) }, ""},
		{"the last key on the left", key, "divider upper bound"},
		{"the key before it and a zero byte", func(m uint32) []byte { return append(key(m-1), 0) }, "divider upper bound"},
		{"the first key on the right and a zero byte", func(m uint32) []byte { return append(key(m+1), 0) }, "divider lower bound"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// given
			db := tempDBWithPageSize(t, 1024)
			createNamespaces(t, db, "t1")
			putN(t, db, "t1", 200, 30)
			require.NoError(t, db.IntegrityCheck())
			ns, err := db.getNamespaceLocked("t1")
			require.NoError(t, err)
			tx, err := db.BeginWrite()
			require.NoError(t, err)
			defer func() { _ = tx.Rollback() }()
			bt := writerBtree(tx, ns)
			ip, ok := findFirstInterior(t, bt, bt.rootPage)
			require.True(t, ok, "expected a multi-level tree with an interior page")

			// when
			pg, err := db.pager.getWritablePage(ip)
			require.NoError(t, err)
			cells, err := bt.collectInteriorCells(pg)
			require.NoError(t, err)
			cells[0].key = tc.divider(subtreeMaxKey(t, bt, cells[0].leftChild))
			require.NoError(t, bt.rebuildInteriorPage(pg, cells, pg.header.rightChild))
			db.pager.releasePage(pg)
			require.NoError(t, tx.Commit())
			err = db.IntegrityCheck()

			// then
			if tc.want == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tc.want)
		})
	}
}
