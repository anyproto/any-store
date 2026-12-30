package btree

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

// freshPageBufferPool empties the process-wide page buffer pool, now and when
// the test ends. Call it before the cleanup that closes the database, so that
// the pool is emptied after the close: a later test that opens a pager without
// a reset must not get buffers of this test's page size.
func freshPageBufferPool(t testing.TB) {
	t.Helper()
	resetPageBufferPool()
	t.Cleanup(resetPageBufferPool)
}

// tempDBWithPageSize creates a temp DB with a custom page size and registers cleanup.
func tempDBWithPageSize(t *testing.T, pageSize uint32) *DB {
	t.Helper()
	freshPageBufferPool(t)
	dir := t.TempDir()
	db, err := Open(filepath.Join(dir, "test.db"), Options{PageSize: pageSize})
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

// testOpen resets the page buffer pool and opens a database. Use in tests that
// call Open directly instead of tempDBWithPageSize.
func testOpen(t testing.TB, path string, opts Options) (*DB, error) {
	t.Helper()
	freshPageBufferPool(t)
	return Open(path, opts)
}

// needsSharedIndex skips a test of several handles on one file, or of the wal-index as a
// file: where the wal-index is the memory of one process, a file has one handle.
func needsSharedIndex(t testing.TB) {
	t.Helper()
	if !hasMmapShm {
		t.Skip("needs a wal-index in shared memory")
	}
}

// needsOpenFileRemoved skips a test that removes or renames a file under its open handle:
// Windows refuses both.
func needsOpenFileRemoved(t testing.TB) {
	t.Helper()
	f, err := os.Create(filepath.Join(t.TempDir(), "open"))
	require.NoError(t, err)
	defer func() { require.NoError(t, f.Close()) }()
	if err := os.Remove(f.Name()); err != nil {
		t.Skipf("an open file cannot be removed: %v", err)
	}
}

// headerOf reads the header of the last commit, as another process does.
func headerOf(t testing.TB, db *DB) (h dbHeader) {
	t.Helper()
	tx, err := db.BeginRead()
	require.NoError(t, err)
	defer func() { require.NoError(t, tx.Rollback()) }()
	pg, err := tx.txGetPage(1)
	require.NoError(t, err)
	defer db.pager.releasePage(pg)
	require.NoError(t, h.deserialize(pg.data[:dbHeaderSize]))
	return h
}

// putN inserts rows 1..n with 4-byte big-endian keys and zero-filled values of valSize.
func putN(t *testing.T, db *DB, nsName string, n int, valSize int) {
	t.Helper()
	tx, err := db.BeginWrite()
	require.NoError(t, err)
	ns, err := db.getNamespaceLocked(nsName)
	require.NoError(t, err)
	for i := 1; i <= n; i++ {
		key := binary.BigEndian.AppendUint32(nil, uint32(i))
		require.NoError(t, tx.Put(ns, key, make([]byte, valSize)))
	}
	require.NoError(t, tx.Commit())
}

// updateAll overwrites all n rows (keys 1..n) with a new value of valSize.
func updateAll(t *testing.T, db *DB, nsName string, n int, valSize int) {
	t.Helper()
	tx, err := db.BeginWrite()
	require.NoError(t, err)
	ns, err := db.getNamespaceLocked(nsName)
	require.NoError(t, err)
	for i := 1; i <= n; i++ {
		key := binary.BigEndian.AppendUint32(nil, uint32(i))
		require.NoError(t, tx.Put(ns, key, make([]byte, valSize)))
	}
	require.NoError(t, tx.Commit())
}

// updateOne overwrites a single row (key=idx) with a new value of valSize.
func updateOne(t *testing.T, db *DB, nsName string, idx int, valSize int) {
	t.Helper()
	tx, err := db.BeginWrite()
	require.NoError(t, err)
	ns, err := db.getNamespaceLocked(nsName)
	require.NoError(t, err)
	key := binary.BigEndian.AppendUint32(nil, uint32(idx))
	require.NoError(t, tx.Put(ns, key, make([]byte, valSize)))
	require.NoError(t, tx.Commit())
}

// corruptByte reads a file, patches one byte at offset, and writes it back.
func corruptByte(t *testing.T, path string, offset int, val byte) {
	t.Helper()
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	data[offset] = val
	require.NoError(t, os.WriteFile(path, data, 0644))
}

// countKeys counts the number of keys in a namespace using a cursor in a read tx.
func countKeys(t *testing.T, db *DB, nsName string) int {
	t.Helper()
	rtx, err := db.BeginRead()
	require.NoError(t, err)
	defer func() { require.NoError(t, rtx.Rollback()) }()
	ns, err := db.getNamespaceLocked(nsName)
	require.NoError(t, err)
	cur := rtx.NewCursor(ns)
	count := 0
	for err := cur.First(); err == nil && cur.Valid(); err = cur.Next() {
		count++
	}
	return count
}

// stressRebalance creates namespace "t1", inserts count rows at initSize,
// shrinks all to shrinkSize, then expands row target to expandSize,
// and runs IntegrityCheck.
func stressRebalance(t *testing.T, db *DB, count, initSize, shrinkSize, expandSize, target int) {
	t.Helper()

	// Create namespace "t1"
	tx, err := db.BeginWrite()
	require.NoError(t, err)
	_, err = tx.CreateNamespace("t1")
	require.NoError(t, err)
	require.NoError(t, tx.Commit())

	putN(t, db, "t1", count, initSize)
	updateAll(t, db, "t1", count, shrinkSize)
	updateOne(t, db, "t1", target, expandSize)
	require.NoError(t, db.IntegrityCheck())
}

// forgetPager removes a pager's registry entry for tests that close its
// files by hand instead of through pager.close.
func forgetPager(p *pager) {
	if p.registryKey != "" {
		openDBs.CompareAndDelete(p.registryKey, p)
		p.registryKey = ""
	}
}

// createNS creates namespace name in its own write transaction.
func createNS(t *testing.T, db *DB, name string) {
	t.Helper()
	tx, err := db.BeginWrite()
	require.NoError(t, err)
	_, err = tx.CreateNamespace(name)
	require.NoError(t, err)
	require.NoError(t, tx.Commit())
}

// putKey writes one row with a 4-byte big-endian key in its own write transaction.
func putKey(t *testing.T, db *DB, nsName string, key uint32, val []byte) {
	t.Helper()
	tx, err := db.BeginWrite()
	require.NoError(t, err)
	ns, err := db.getNamespaceLocked(nsName)
	require.NoError(t, err)
	require.NoError(t, tx.Put(ns, binary.BigEndian.AppendUint32(nil, key), val))
	require.NoError(t, tx.Commit())
}

// useLegacyFormat makes the databases this test creates schema format 5
// files: zero-padded magic and the index payload rule (997 bytes on 4 KiB
// pages) on leaf cells. For tests of that rule, which existing files keep,
// and for fixtures built around it.
func useLegacyFormat(t testing.TB) {
	t.Helper()
	SetCreateLegacyFormatForTest(true)
	t.Cleanup(func() { SetCreateLegacyFormatForTest(legacyFormatSuite) })
}

// useCurrentFormat makes the databases created from here on in this test
// files of the current schema format, whatever the suite runs on.
func useCurrentFormat(t testing.TB) {
	t.Helper()
	SetCreateLegacyFormatForTest(false)
	t.Cleanup(func() { SetCreateLegacyFormatForTest(legacyFormatSuite) })
}

// legacyFormatSuite is set when the whole suite runs on schema format 5
// (ANYSTORE_TEST_LEGACY_FORMAT=1, see TestMain).
var legacyFormatSuite bool

// skipInLegacyFormatSuite skips a test that is about schema format 6.
func skipInLegacyFormatSuite(t testing.TB) {
	t.Helper()
	if legacyFormatSuite {
		t.Skip("schema format 6 only")
	}
}

// TestMain runs the suite on schema format 5 files when
// ANYSTORE_TEST_LEGACY_FORMAT=1, so the rule existing files keep stays covered
// by every test, not only the ones that pin it.
func TestMain(m *testing.M) {
	SetCheckPage1ForTest(true)
	if os.Getenv("ANYSTORE_TEST_LEGACY_FORMAT") == "1" {
		legacyFormatSuite = true
		SetCreateLegacyFormatForTest(true)
	}
	os.Exit(m.Run())
}

// requireNoPins fails if a page of the writer's cache is still pinned.
func requireNoPins(t testing.TB, p *pager) {
	t.Helper()
	for pgno := uint32(1); pgno <= p.dbSize.Load(); pgno++ {
		if pg := p.writerCache.hashFind(pgno); pg != nil && pg.pinCount != 0 {
			t.Fatalf("page %d keeps %d pins", pgno, pg.pinCount)
		}
	}
}

// treeShape lists the pages of a tree in path order, as SQLite's dbstat does:
// page number, depth, kind, cell count, free bytes. The chains of a leaf come
// after it.
func treeShape(t testing.TB, bt *btree, pgno uint32, depth int, out []string) []string {
	pg, err := bt.getPage(pgno)
	require.NoError(t, err)
	n := int(pg.header.cellCount)
	off, err := pg.contentAreaOffset(bt.usablePageSize())
	require.NoError(t, err)
	kind := "leaf"
	var children []uint32
	var chains []string
	if pg.header.isInterior() {
		kind = "internal"
		for i := range n + 1 {
			c, err := pg.childAt(i, len(pg.data))
			require.NoError(t, err)
			children = append(children, c)
		}
	} else {
		perPage := bt.usablePageSize() - 4
		for i := range n {
			cell := pg.data[pg.getCellOffset(i):]
			c, _, err := parseLeafCellWithSize(cell, 0, bt.leafLimits())
			require.NoError(t, err)
			key, k := getVarint(cell)
			val, _ := getVarint(cell[k:])
			left := int(key+val) - len(c.key) - len(c.value)
			for next := c.overflowPg; next != 0; left -= perPage {
				chains = append(chains, fmt.Sprintf("p%d %d overflow 0 %d", next, depth, max(perPage-left, 0)))
				ovfl, err := bt.getPage(next)
				require.NoError(t, err)
				next = binary.BigEndian.Uint32(ovfl.data)
				bt.pager.releasePage(ovfl)
			}
		}
	}
	free := off - pg.cellPointerOffset() - 2*n + int(pg.header.fragBytes)
	out = append(out, fmt.Sprintf("p%d %d %s %d %d", pgno, depth, kind, n, free))
	out = append(out, chains...)
	bt.pager.releasePage(pg)
	for _, c := range children {
		out = treeShape(t, bt, c, depth+1, out)
	}
	return out
}

// writerBtree is the namespace's tree as the write transaction sees it.
func writerBtree(tx *WriteTx, ns *Namespace) *btree {
	return &btree{pager: tx.pager, rootPage: ns.rootPage, walMaxFrame: tx.walHdr.mxFrame, writable: true}
}

// requireDepth fails if the namespace's tree has fewer than want levels.
func requireDepth(t testing.TB, db *DB, name string, want int) {
	t.Helper()
	tx, err := db.BeginWrite()
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	ns, err := db.getNamespaceLocked(name)
	require.NoError(t, err)
	require.GreaterOrEqual(t, treeDepth(t, writerBtree(tx, ns)), want)
}

// getVarint reads a varint from buf and returns the value and number of bytes consumed.
func getVarint(buf []byte) (uint64, int) {
	if buf[0] < 0x80 {
		return uint64(buf[0]), 1
	}

	var v uint64
	for i := range 8 {
		b := buf[i]
		if b < 0x80 {
			v = (v << 7) | uint64(b)
			return v, i + 1
		}
		v = (v << 7) | uint64(b&0x7f)
	}
	// 9th byte uses all 8 bits
	v = (v << 8) | uint64(buf[8])
	return v, 9
}

// rebuildLeafPage makes pg a leaf with these records.
func (bt *btree) rebuildLeafPage(pg *page, records []cellData) error {
	var buf []byte
	lim, cells := bt.leafLimits(), make([]cellRef, len(records))
	for i, r := range records {
		size := leafCellSizeWithOverflow(r.key, r.value, lim)
		cells[i] = cellRef{uint32(len(buf)), uint32(size)}
		buf = append(buf, make([]byte, size)...)
		if err := bt.fillInCell(cells[i].in(buf), r.key, r.value, lim); err != nil {
			return err
		}
	}
	pg.header = pageHeader{pageType: pageTypeLeafIdx}
	return bt.writeCells(pg, buf, cells)
}

// collectInteriorCells reads the cells of an interior page with their whole
// keys and frees the keys' chains: rebuildInteriorPage writes new ones.
func (bt *btree) collectInteriorCells(pg *page) ([]cellData, error) {
	usable := bt.usablePageSize()
	cells := make([]cellData, pg.header.cellCount)
	for i := range cells {
		off := int(pg.getCellOffset(i))
		c, _, err := parseInteriorCell(pg.data, off, usable)
		if err != nil {
			return nil, err
		}
		key, _, err := bt.interiorCellFullKey(pg.data, off, usable)
		if err != nil {
			return nil, err
		}
		if err := bt.pager.freeOverflowChain(c); err != nil {
			return nil, err
		}
		cells[i] = cellData{leftChild: c.leftChild, key: bytes.Clone(key)}
	}
	return cells, nil
}

// interiorCellSize returns the serialized size of an interior cell (no overflow).
func interiorCellSize(key []byte) int {
	return 4 + varintSize(uint64(len(key))) + len(key)
}

// interiorCellSizeWithOverflow returns the in-page size of an interior cell,
// accounting for overflow. Matches SQLite's cellSizePtr() for index btrees.
func interiorCellSizeWithOverflow(key []byte, usableSize int) int {
	keyLen := len(key)
	maxLocal := maxLocalPayload(usableSize)
	if keyLen > maxLocal {
		localSize := interiorLocalPayloadSize(keyLen, usableSize)
		return 4 + varintSize(uint64(keyLen)) + localSize + overflowPtrSize
	}
	return interiorCellSize(key)
}

// writeInteriorCell writes an interior cell to buf and returns bytes written.
func writeInteriorCell(buf []byte, leftChild uint32, key []byte) int {
	binary.BigEndian.PutUint32(buf[0:4], leftChild)
	pos := 4
	pos += putVarint(buf[pos:], uint64(len(key)))
	copy(buf[pos:], key)
	pos += len(key)
	return pos
}

// rebuildInteriorPage makes pg an interior page with these cells and right child.
func (bt *btree) rebuildInteriorPage(pg *page, cells []cellData, rightChild uint32) error {
	var buf []byte
	usable, refs := bt.usablePageSize(), make([]cellRef, len(cells))
	for i, c := range cells {
		size := interiorCellSizeWithOverflow(c.key, usable)
		refs[i] = cellRef{uint32(len(buf)), uint32(size)}
		buf = append(buf, make([]byte, size)...)
		if len(c.key) <= maxLocalPayload(usable) {
			writeInteriorCell(refs[i].in(buf), c.leftChild, c.key)
			continue
		}
		local := interiorLocalPayloadSize(len(c.key), usable)
		first, err := bt.pager.writeOverflowChainMulti(c.key[local:])
		if err != nil {
			return err
		}
		writeInteriorCellOverflow(refs[i].in(buf), c.leftChild, len(c.key), c.key[:local], first)
	}
	pg.header = pageHeader{pageType: pageTypeIntIdx, rightChild: rightChild}
	return bt.writeCells(pg, buf, refs)
}

// beginRead begins a read that also ends with a test that fails, before the
// database is closed, which waits for it.
func beginRead(t testing.TB, db *DB) *ReadTx {
	t.Helper()
	tx, err := db.BeginRead()
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	return tx
}

func beginWrite(t testing.TB, db *DB) *WriteTx {
	t.Helper()
	tx, err := db.BeginWrite()
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	return tx
}
