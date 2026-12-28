package btree

import (
	"bytes"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var errRebuildInjected = errors.New("injected rebuild failure")

// failRebuildOf makes every rebuild of page pgno of p's writer cache fail
// until the test ends. The hook is process-wide, so matching the cache keeps
// other pagers' pages out of it.
func failRebuildOf(t *testing.T, p *pager, pgno uint32) {
	t.Helper()
	setRebuildPageFaultHook(func(pg *page) error {
		if pg.cache == p.writerCache && pg.pgno == pgno {
			return errRebuildInjected
		}
		return nil
	})
	t.Cleanup(func() { setRebuildPageFaultHook(nil) })
}

// nextAllocPgno returns the page number the next allocatePage hands out while
// the freelist is empty.
func nextAllocPgno(t *testing.T, p *pager) uint32 {
	t.Helper()
	require.Zero(t, p.header.FirstFreelistPg, "the test assumes an empty freelist")
	return p.dbSize.Load() + 1
}

// requireUnpinned asserts that pgno sits in the writer cache with no pins.
func requireUnpinned(t *testing.T, p *pager, pgno uint32) {
	t.Helper()
	pg := p.writerCache.hashFind(pgno)
	require.NotNil(t, pg, "page %d is not in the writer cache", pgno)
	assert.Equal(t, 0, pg.pinCount, "page %d pin count", pgno)
}

// leafCellsFor returns n sorted leaf cells with values of valSize bytes.
func leafCellsFor(n, valSize int) []cellData {
	cells := make([]cellData, n)
	for i := range n {
		cells[i] = cellData{key: fmt.Appendf(nil, "key-%06d", i), value: bytes.Repeat([]byte{'v'}, valSize)}
	}
	return cells
}

// rootLeafFaultCases runs run on a full leaf root, failing the rebuild of one
// page at a time: the root itself if run writes it again, the child
// balance_deeper allocates, or the page balance_nonroot allocates after it.
// Every page, the root included, must end unpinned.
func rootLeafFaultCases(t *testing.T, writesRoot bool, run func(bt *btree) error) {
	for _, tc := range []struct {
		name string
		// failed is the page whose rebuild fails, as an offset from the first
		// page the operation allocates; -1 is the root, -2 is no fault.
		failed int
	}{
		{name: "ok", failed: -2},
		{name: "root-rebuild-fails", failed: -1},
		{name: "child-rebuild-fails", failed: 0},
		{name: "sibling-rebuild-fails", failed: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.failed == -1 && !writesRoot {
				t.Skip("the root is not written again")
			}
			// given
			p := tempPager(t)
			bt := initLeafBtree(t, p)
			pg, err := p.getWritablePage(bt.rootPage)
			require.NoError(t, err)
			require.NoError(t, bt.rebuildLeafPage(pg, leafCellsFor(30, 100)))
			p.releasePage(pg)
			firstNew := nextAllocPgno(t, p)
			switch {
			case tc.failed == -1:
				failRebuildOf(t, p, bt.rootPage)
			case tc.failed >= 0:
				failRebuildOf(t, p, firstNew+uint32(tc.failed))
			}

			// when
			err = run(bt)

			// then
			if tc.failed == -2 {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, errRebuildInjected)
			}
			for pgno := firstNew; pgno <= p.dbSize.Load(); pgno++ {
				requireUnpinned(t, p, pgno)
			}
			requireUnpinned(t, p, bt.rootPage)
		})
	}
}

func TestUpdateLeafCell_ReleasesPagesOnRebuildError(t *testing.T) {
	rootLeafFaultCases(t, true, func(bt *btree) error {
		// A value nine times the old one cannot be written in place and
		// pushes the page over its size: the old cell is dropped and the new
		// one is balanced in.
		return bt.Put([]byte("key-000015"), bytes.Repeat([]byte{'w'}, 900))
	})
}

func TestSplitRootLeafAndInsert_ReleasesPagesOnRebuildError(t *testing.T) {
	rootLeafFaultCases(t, false, func(bt *btree) error {
		return bt.Put([]byte("key-000015x"), bytes.Repeat([]byte{'w'}, 900))
	})
}
