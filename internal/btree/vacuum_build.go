package btree

import (
	"encoding/binary"
	"errors"
	"fmt"
)

// vacuum_build.go builds a compact copy of a database in another one, as vacuum.c
// does: all trees are created first, and then each is filled in key order by
// appending its cells.

// image is the database a vacuum builds: a temporary one, whose pages go to a
// temporary file (openTemp). A vacuum touches it through these methods only, and
// they read nothing of the database the vacuum is of: whose an error is, is known
// by where it comes from. tx is a write transaction of the image that nothing else
// uses, and that is never committed.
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
// overflow chain, if it has one, is in the image already. Its key is greater than
// all of the tree. cell is the caller's again after the call.
// ~ sqlite3BtreeInsert with BTREE_APPEND|BTREE_PREFORMAT (btree.c:9394-9695)
func (m *image) appendCell(c *appendCursor, cell []byte) error {
	return imageErr(c.append(cell))
}

// appendRow is appendCell for a row that is no cell of the source: it makes the
// cell, and the overflow chain before it. ~ fillInCell (btree.c:7059-7242)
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
