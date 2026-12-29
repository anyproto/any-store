package btree

import (
	"cmp"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
)

// vacuum_build.go builds a compact copy of a database in another one, as vacuum.c
// does: all trees are created first, and then each is filled in key order by
// appending its cells.

// image is the database a vacuum builds: a temporary one, whose pages go to a
// temporary file or to the output of a VACUUM INTO (openTemp). A vacuum touches
// it through these methods only, and they read nothing of the database the
// vacuum is of: whose an error is, is known by where it comes from. tx is a write
// transaction of the image that nothing else uses, and that is never committed.
type image struct{ tx *WriteTx }

// createTree creates a tree, which has no name yet, and returns a cursor at its
// end. ~ OP_CreateBtree and OP_SeekEnd
func (m *image) createTree() (*appendCursor, error) {
	root, err := m.tx.pager.createTree()
	if err != nil {
		return nil, imageErr(err)
	}
	return m.cursor(root), nil
}

// cursor returns a cursor at the end of the tree at root, which is empty. All
// trees are filled by the balance of ordinary writes, which here cuts long dividers.
// DRIFT: no bulk mode; SQLite fills indexes with BTREE_BULKLOAD. See docs/btree/NOTES.md#drift-2026-12-29-1-the-copy-is-made-without-bulk-mode
func (m *image) cursor(root uint32) *appendCursor {
	return &appendCursor{bt: btree{pager: m.tx.pager, rootPage: root, writable: true, cutDividers: true}, leaf: root}
}

// allocatePage returns a new page, writable and all zero, for the caller to
// fill and release.
func (m *image) allocatePage() (*page, error) {
	pg, err := m.tx.pager.allocatePage()
	return pg, imageErr(err)
}

// page returns a page of the image, for the caller to release.
func (m *image) page(pgno uint32) (*page, error) {
	pg, err := m.tx.pager.getPage(pgno)
	return pg, imageErr(err)
}

func (m *image) release(pg *page) { m.tx.pager.releasePage(pg) }

// size returns the number of pages.
func (m *image) size() uint32 { return m.tx.pager.dbSize.Load() }

// appendCell puts a cell behind the last one of c's tree: its raw bytes, whose
// overflow chain, if it has one, is in the image already (rowTransfer). Its key is greater than
// all of the tree. cell is the caller's again after the call.
// ~ sqlite3BtreeInsert with BTREE_APPEND|BTREE_PREFORMAT (btree.c:9394-9695)
func (m *image) appendCell(c *appendCursor, cell []byte) error {
	return imageErr(c.append(cell))
}

// appendRow is appendCell for a row that is no cell of the source: it makes the
// cell, and the overflow chain before it, as rowTransfer does. ~ fillInCell (btree.c:7059-7242)
func (m *image) appendRow(c *appendCursor, key, value []byte) error {
	if err := recordSizeErr(len(key), len(value)); err != nil {
		return err
	}
	lim := c.bt.leafLimits()
	cell := make([]byte, leafCellSizeWithOverflow(key, value, lim))
	if err := c.bt.fillInCell(cell, key, value, lim); err != nil {
		return imageErr(err)
	}
	return m.appendCell(c, cell)
}

// setMeta gives the image the meta values of the database it is a copy of, main
// being the header of the snapshot that was copied, and cookie as its schema
// cookie. An image that replaces main's pages (inPlace) also has main's change
// counter, which the commit moves on. The output of a VACUUM INTO has its own, of
// one commit, which made its size valid too (pager_write_changecounter,
// pager.c:3084-3097).
// The header is set and not only page 1, because a commit writes it there.
// ~ aCopy (vacuum.c:358-376)
func (m *image) setMeta(main *dbHeader, cookie uint32, inPlace bool) error {
	p := m.tx.pager
	pg, err := p.getWritablePage(1)
	if err != nil {
		return imageErr(err)
	}
	defer p.releasePage(pg)
	h := &p.header
	h.DatabaseSize = p.dbSize.Load()
	h.SchemaCookie = cookie
	h.DefaultCacheSize = main.DefaultCacheSize
	h.TextEncoding = main.TextEncoding
	h.UserVersion = main.UserVersion
	h.AppID = main.AppID
	if inPlace {
		h.FileChangeCount = main.FileChangeCount
		h.VersionValidFor = main.VersionValidFor
	} else {
		h.VersionValidFor = h.FileChangeCount
	}
	h.serialize(pg.data[:dbHeaderSize])
	return nil
}

// writeOut writes the pages the cache still has, page 1 among them, into the
// output, which has the others. ~ pager_write_pagelist (pager.c:4442-4530) in the
// order of sqlite3PcacheDirtyList. poll is called for every page.
func (m *image) writeOut(poll func() error) error {
	p := m.tx.pager
	pages := p.writerCache.dirtyPages()
	slices.SortFunc(pages, func(a, b *page) int { return cmp.Compare(a.pgno, b.pgno) })
	for _, pg := range pages {
		if err := poll(); err != nil {
			return err
		}
		if err := p.temp.writePage(pg.pgno, pg.data); err != nil {
			return imageErr(err)
		}
	}
	return nil
}

// appendCursor stands behind the last row of a tree of an image.
type appendCursor struct {
	bt   btree
	leaf uint32 // the last leaf
}

// append puts cell behind the last row. A leaf that has no room for it is balanced
// with cell as its overflow cell; the balance can move the end of the tree to
// another page.
func (c *appendCursor) append(cell []byte) error {
	if done, err := c.addToLeaf(cell); done || err != nil {
		return err
	}
	var pathBuf [8]pathEntry
	leaf, path, err := c.seekEnd(pathBuf[:0])
	if err != nil {
		return err
	}
	ov := c.bt.newOverflow()
	copy(ov.push(int(leaf.header.cellCount), len(cell)), cell)
	if err = c.bt.balance(leaf, path, ov); err != nil {
		return err
	}
	if leaf, path, err = c.seekEnd(pathBuf[:0]); err != nil {
		return err
	}
	c.leaf = leaf.pgno
	c.bt.releasePath(leaf, path)
	return nil
}

// addToLeaf writes cell to the last leaf if it has room for it.
// ~ insertCellFast (btree.c:7419-7486)
func (c *appendCursor) addToLeaf(cell []byte) (done bool, err error) {
	pg, err := c.bt.treePage(c.leaf)
	if err != nil {
		return false, err
	}
	defer c.bt.pager.releasePage(pg)
	contentOff, err := pg.contentAreaOffset(c.bt.usablePageSize())
	if err != nil {
		return false, err
	}
	ptr := pg.cellPointerOffset() + 2*int(pg.header.cellCount)
	if ptr+2+len(cell) > contentOff {
		return false, nil
	}
	if err = c.bt.pager.makeWritable(pg); err != nil {
		return false, err
	}
	contentOff -= len(cell)
	copy(pg.data[contentOff:], cell)
	binary.BigEndian.PutUint16(pg.data[ptr:], uint16(contentOff))
	pg.header.cellCount++
	pg.header.cellContentOff = uint16(contentOff)
	pg.header.serialize(pg.data[pg.hdrOffset():])
	return true, nil
}

// seekEnd goes down to the last leaf and returns it with the path to it, appended
// to path. All of them are pinned.
// ~ moveToRightmost (btree.c:5653-5669)
func (c *appendCursor) seekEnd(path []pathEntry) (leaf *page, down []pathEntry, err error) {
	bt := &c.bt
	pg, err := bt.treePage(bt.rootPage)
	if err != nil {
		return nil, nil, err
	}
	for pg.header.isInterior() {
		if len(path) >= btCursorMaxDepth-1 {
			bt.releasePath(pg, path)
			return nil, nil, ErrCorrupt
		}
		path = append(path, pathEntry{pg, int(pg.header.cellCount)})
		if pg, err = bt.descendChild(pg.header.rightChild); err != nil {
			bt.releasePath(nil, path)
			return nil, nil, err
		}
	}
	return pg, path, nil
}

// rowTransfer copies rows of a sourceView into m. poll is called for each overflow
// page and ends the copy with its error.
type rowTransfer struct {
	m    *image
	poll func() error
	cell []byte // of the last row
}

// row copies the row cur stands on: its overflow chain into new pages of m, and the
// cell that goes with them into tr.cell, which it returns, for appendCell. The cell is
// the source's with another chain, because page size, reserve and format are the same
// in both. Errors of the source are returned as they are. After any error m has pages
// that nothing names.
//
// As in SQLite the payload's length says how many pages a chain has, and
// nothing is read behind the last one: a chain that is longer, or runs in a
// circle, is copied as every read of the row returns it. Three kinds of damage
// that C would copy, and nothing could find in the copy, are ErrCorrupt: a
// payload larger than the database, a page number past its end, and a cell that
// ends in the reserved bytes (docs/btree/NOTES.md, section 11).
// ~ sqlite3BtreeTransferRow (btree.c:9712-9807)
// DRIFT: a payload larger than the database is refused; SQLite copies what its chain gives. See docs/btree/NOTES.md#drift-2026-12-25-8-a-damaged-row-is-not-copied
func (tr *rowTransfer) row(cur *Cursor) ([]byte, error) {
	src, frame := cur.bt, &cur.stack[len(cur.stack)-1]
	off, err := frame.pg.getCellOffsetSafe(frame.cellIdx)
	if err != nil {
		return nil, err
	}
	c, _, err := parseLeafCellWithSize(frame.pg.data, int(off), src.leafLimits())
	if err != nil {
		return nil, err
	}
	keyLen, _, err := getVarintSafe(frame.pg.data[off:])
	if err != nil {
		return nil, err
	}
	total := len(c.key) + len(c.value) + int(c.spilled)
	var header [2 * 9]byte // two varints
	n := putVarint(header[:], keyLen)
	n += putVarint(header[n:], uint64(total)-keyLen)
	tr.cell = append(tr.cell[:0], header[:n]...)
	tr.cell = append(tr.cell, c.key...)
	tr.cell = append(tr.cell, c.value...)
	if c.spilled == 0 {
		return tr.cell, nil
	}
	if !payloadInFile(src.pager, src.cache, total) {
		return nil, ErrCorrupt
	}
	head, err := tr.chain(src, c.overflowPg, int(c.spilled))
	if err != nil {
		return nil, err
	}
	tr.cell = binary.BigEndian.AppendUint32(tr.cell, head)
	return tr.cell, nil
}

// chain copies the n bytes of payload in the overflow chain at pgno of src into a
// new chain of m and returns its first page.
func (tr *rowTransfer) chain(src *btree, pgno uint32, n int) (head uint32, err error) {
	perPage := overflowPageUsable(src.usablePageSize())
	var last *page // of the new chain, held until the next one is linked to it
	defer func() {
		tr.m.release(last)
	}()
	for ; n > 0; n -= perPage {
		if err = tr.poll(); err != nil {
			return 0, err
		}
		var pg *page
		if pg, pgno, err = tr.overflowPage(src, pgno, min(n, perPage)); err != nil {
			return 0, err
		}
		if last == nil {
			head = pg.pgno
		} else {
			binary.BigEndian.PutUint32(last.data, pg.pgno)
			tr.m.release(last)
		}
		last = pg
	}
	return head, nil
}

// overflowPage copies overflow page pgno of src, which holds n bytes of payload,
// into a new page of m that names no next one, and returns that page and the number
// of the source's next one. A chain that ends too early or leaves the database is
// ErrCorrupt, as in every read of one (accessPayload).
func (tr *rowTransfer) overflowPage(src *btree, pgno uint32, n int) (pg *page, next uint32, err error) {
	if pgno < 2 || pgno > src.pager.readerDbSizeBound(src.cache) {
		return nil, 0, ErrCorrupt
	}
	from, err := src.getPage(pgno)
	if err != nil {
		return nil, 0, err
	}
	defer src.pager.releasePage(from)
	if pg, err = tr.m.allocatePage(); err != nil {
		return nil, 0, err
	}
	copy(pg.data[4:], from.data[4:4+n])
	return pg, binary.BigEndian.Uint32(from.data), nil
}

// sourceTree is a namespace of the database that is copied.
type sourceTree struct {
	name string
	root uint32
	end  *appendCursor // of its copy
}

// sourceView returns a read view of tx's snapshot with a page cache of its own,
// for a vacuum to copy from. Every page is read into it anew and verified,
// whatever the database's setting and whatever other caches hold. The view ends
// with release, which can be called again, before tx does.
//
// The view of a read transaction keeps to the transaction's own frame floor and
// size: a commit that starts the log over meanwhile puts frames of its own where
// the live values would find them. A write transaction has no other writer beside
// it, and the live values are its own. It must have written nothing (HasChanges):
// the view does not see its dirty pages, but can see the ones it has spilled, and
// the copy is then a mixture of two states, without an error. Its view is used
// inside the writer gate, which the view's reads do not enter: Close would not
// wait for them.
// DRIFT: a page that fails its checksum ends the vacuum, also where a read would serve it; cksumvfs with checksum_verification off copies it. See docs/btree/NOTES.md#drift-2026-12-25-5-vacuum-verifies-every-page-it-reads
func (tx *ReadTx) sourceView() (view *ReadTx, release func()) {
	p := tx.pager
	cache := newPcache(int(p.pageSize), tx.db.opts.CacheSize, true)
	cache.useSlab = p.useSlab
	cache.codecAEAD.strict = true
	if tx.cache != nil {
		cache.minFrame, cache.dbSize = tx.cache.minFrame, tx.cache.dbSize
	}
	view = &ReadTx{
		db: tx.db, pager: p, cache: cache,
		walMaxFrame: tx.walMaxFrame, walHdr: tx.walHdr,
		snapFileChangeCounter: tx.snapFileChangeCounter, snapSchemaCookie: tx.snapSchemaCookie,
	}
	return view, cache.destroy
}

// buildImage recreates every namespace of src, a sourceView, in m, which holds
// nothing yet, with rec's value for its record if rec is not nil. The roots come
// first, in the order of the old ones, then the names, in key order, and then the
// rows, tree after tree in the order of the roots. Apart from its root each tree is
// one run of pages, that of the names too, with the leaves in key order. A balance
// under long keys of different lengths can free a page: the next one that is needed
// takes it, or it stays free (docs/btree/NOTES.md, drift-2026-12-25-2). The copy of a
// copy is the same, page for page. poll is called for the
// leaves of src's master tree, for every root and every name, and for every leaf and
// overflow page of the rows, and ends the copy with its error. An error that matches
// ErrCorrupt or ErrPageIntegrity is damage of src.
//
// The order of the keys is not looked at, as in SQLite: rows out of order are copied as
// they are. Only an empty key behind the first row is refused, because the pages of the
// copy could be unsound with it.
// ~ the statements sqlite3RunVacuum runs (vacuum.c:293-342)
// DRIFT: an empty key behind the first row is refused; SQLite copies rows in any order. See docs/btree/NOTES.md#drift-2026-12-25-8-a-damaged-row-is-not-copied
// DRIFT: trees are created in the order of their old roots, before the first name is written; SQLite creates tables and then indexes, in the order of sqlite_schema, each with its row. See docs/btree/NOTES.md#drift-2026-12-25-2-vacuum-recreates-trees-in-root-page-order
func buildImage(m *image, src *ReadTx, rec *VacuumRecord, poll func() error) error {
	trees, err := sourceTrees(src, poll)
	if err != nil {
		return err
	}
	for i := range trees {
		if err = poll(); err != nil {
			return err
		}
		if trees[i].end, err = m.createTree(); err != nil {
			return err
		}
	}
	names := slices.Clone(trees)
	slices.SortFunc(names, func(a, b sourceTree) int { return cmp.Compare(a.name, b.name) })
	master := m.cursor(1)
	for _, tree := range names {
		if err = poll(); err != nil {
			return err
		}
		root := binary.BigEndian.AppendUint32(nil, tree.end.bt.rootPage)
		if err = m.appendRow(master, []byte(tree.name), root); err != nil {
			return err
		}
	}
	tr := rowTransfer{m: m, poll: poll}
	for _, tree := range trees {
		first := true
		err = eachRow(src, tree.root, poll, func(cur *Cursor) error {
			isFirst := first
			first = false
			if rec != nil && rec.Namespace == tree.name {
				if found, err := cur.currentKeyEqual(rec.Key); err != nil {
					return err
				} else if found {
					return m.appendRow(tree.end, rec.Key, rec.Value)
				}
			}
			cell, err := tr.row(cur)
			if err != nil {
				return err
			}
			if cell[0] == 0 && !isFirst {
				return fmt.Errorf("%w: a row behind the first of %q has an empty key", ErrCorrupt, tree.name)
			}
			return m.appendCell(tree.end, cell)
		})
		if err != nil {
			return err
		}
	}
	return nil
}

// sourceTrees returns the namespaces of src by ascending root page. A value that
// is not the number of a page, names that do not ascend in the master tree and a
// root two names share are ErrCorrupt. Of the last, and of names that are only
// out of order, a sound copy could be made, as SQLite does for two tables. But
// only damage leaves them, and the copy would hide it: the rows of one namespace
// would be there under both names, or a name no search has found would be found.
// DRIFT: names out of order and a shared root are refused. See docs/btree/NOTES.md#drift-2026-12-25-2-vacuum-recreates-trees-in-root-page-order
func sourceTrees(src *ReadTx, poll func() error) ([]sourceTree, error) {
	nPage, err := src.DatabaseSize()
	if err != nil {
		return nil, err
	}
	var trees []sourceTree
	err = eachRow(src, 1, poll, func(cur *Cursor) error {
		key, err := cur.Key()
		if err != nil {
			return err
		}
		value, err := cur.Value()
		if err != nil {
			return err
		}
		tree := sourceTree{name: string(key)}
		if len(value) == 4 {
			tree.root = binary.BigEndian.Uint32(value)
		}
		if tree.root < 2 || tree.root > nPage {
			return fmt.Errorf("%w: namespace %q: root page %d is outside the database's pages 2..%d", ErrCorrupt, tree.name, tree.root, nPage)
		}
		if n := len(trees); n > 0 && trees[n-1].name >= tree.name {
			return fmt.Errorf("%w: namespace %q follows %q", ErrCorrupt, tree.name, trees[n-1].name)
		}
		trees = append(trees, tree)
		return nil
	})
	if err != nil {
		return nil, err
	}
	slices.SortFunc(trees, func(a, b sourceTree) int { return cmp.Compare(a.root, b.root) })
	for i := 1; i < len(trees); i++ {
		if trees[i].root == trees[i-1].root {
			return nil, fmt.Errorf("%w: namespaces %q and %q have one root page, %d", ErrCorrupt, trees[i-1].name, trees[i].name, trees[i].root)
		}
	}
	return trees, nil
}

// eachRow calls f with a cursor on every row of the tree of src at root, in key
// order, and poll before the first row of every leaf.
func eachRow(src *ReadTx, root uint32, poll func() error, f func(cur *Cursor) error) error {
	cur := src.NewCursor(&Namespace{rootPage: root})
	defer cur.Close()
	if err := cur.First(); err != nil {
		return err
	}
	for cur.Valid() {
		if cur.stack[len(cur.stack)-1].cellIdx == 0 {
			if err := poll(); err != nil {
				return err
			}
		}
		if err := f(cur); err != nil {
			return err
		}
		if err := cur.Next(); err != nil {
			return err
		}
	}
	return nil
}

// imageErr is an error of the database a vacuum builds, or of its files: never
// matching ErrCorrupt, or ErrPageIntegrity, which wraps it. They tell the
// application that the files of its own database are damaged and may be
// discarded. Any other is returned as it is.
// DRIFT: damage of the temporary database is no ErrCorrupt; SQLite returns SQLITE_CORRUPT for either database. See docs/btree/NOTES.md#drift-2026-12-25-1-vacuum-temporary-file
func imageErr(err error) error {
	if errors.Is(err, ErrCorrupt) {
		return fmt.Errorf("btree: the database a vacuum builds is damaged: %v", err)
	}
	return err
}
