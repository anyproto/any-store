package btree

import "encoding/binary"

// NamespaceSize is a physical-storage summary of a single namespace's B-tree.
// It is produced by walking every page of the tree, so it is O(pages) and
// reflects the namespace's snapshot as seen by the originating ReadTx.
type NamespaceSize struct {
	Pages         int // interior + leaf pages in the B-tree
	OverflowPages int // overflow-chain pages referenced by cells
	Entries       int // leaf cells (key/value pairs)
	PayloadBytes  int // sum of full key+value byte lengths across all entries
}

// TotalPages returns the total page count, including overflow pages. Multiply
// by DB.PageSize to get the namespace's on-disk footprint in bytes.
func (ns NamespaceSize) TotalPages() int {
	return ns.Pages + ns.OverflowPages
}

// NamespaceSize walks the namespace's B-tree and returns its physical size.
// Read-only; safe to call concurrently with the writer goroutine.
func (tx *ReadTx) NamespaceSize(ns *Namespace) (NamespaceSize, error) {
	if tx.closed {
		return NamespaceSize{}, ErrTxClosed
	}
	if tx.writable {
		if err := tx.pager.wgate.enter(); err != nil {
			return NamespaceSize{}, err
		}
		defer tx.pager.wgate.leave()
	}
	bt := &btree{
		pager:       tx.pager,
		cache:       tx.cache,
		rootPage:    ns.rootPage,
		walMaxFrame: tx.walHdr.mxFrame,
		writable:    tx.writable,
	}
	var res NamespaceSize
	if err := bt.walkSize(ns.rootPage, 0, &res); err != nil {
		return NamespaceSize{}, tx.halt(err)
	}
	return res, nil
}

// walkSize recursively accumulates page and payload counts for the subtree
// rooted at pgno. depth guards against circular page references.
// DRIFT: no visited-page set. See docs/btree/NOTES.md#drift-2026-06-25-18-walksize-has-no-visited-page-set-so-a-corrupt-dag-cycle-triggers-expon
func (bt *btree) walkSize(pgno uint32, depth int, res *NamespaceSize) error {
	if depth > btCursorMaxDepth {
		return ErrCorrupt
	}
	pg, err := bt.walkPage(pgno, depth)
	if err != nil {
		return err
	}
	res.Pages++
	n := int(pg.header.cellCount)
	first := pg.cellPointerOffset() + 2*n // where a cell can start, as in freeTreePages
	usable := bt.usablePageSize()

	if pg.header.isLeaf() {
		for i := range n {
			off, oErr := pg.getCellOffsetSafe(i)
			if oErr == nil && int(off) < first {
				oErr = ErrCorrupt
			}
			if oErr != nil {
				bt.pager.releasePage(pg)
				return oErr
			}
			c, _, pErr := parseLeafCellWithSize(pg.data, int(off), bt.leafLimits())
			if pErr != nil {
				bt.pager.releasePage(pg)
				return pErr
			}
			keyLen, valLen, dErr := leafCellPayloadLen(pg.data, int(off))
			if dErr != nil {
				bt.pager.releasePage(pg)
				return dErr
			}
			res.Entries++
			res.PayloadBytes += keyLen + valLen
			ovf, ovErr := bt.countOverflowChain(c)
			if ovErr != nil {
				bt.pager.releasePage(pg)
				return ovErr
			}
			res.OverflowPages += ovf
		}
		bt.pager.releasePage(pg)
		return nil
	}

	// Interior page: recurse into each child, then the right-most child.
	for i := range n {
		off, oErr := pg.getCellOffsetSafe(i)
		if oErr == nil && int(off) < first {
			oErr = ErrCorrupt
		}
		if oErr != nil {
			bt.pager.releasePage(pg)
			return oErr
		}
		c, _, pErr := parseInteriorCell(pg.data, int(off), usable)
		if pErr != nil {
			bt.pager.releasePage(pg)
			return pErr
		}
		ovf, ovErr := bt.countOverflowChain(c)
		if ovErr != nil {
			bt.pager.releasePage(pg)
			return ovErr
		}
		res.OverflowPages += ovf
		if cErr := bt.walkSize(c.leftChild, depth+1, res); cErr != nil {
			bt.pager.releasePage(pg)
			return cErr
		}
	}
	rightChild := pg.header.rightChild
	bt.pager.releasePage(pg)
	return bt.walkSize(rightChild, depth+1, res)
}

// leafCellPayloadLen decodes the full key and value lengths from a leaf cell.
// For overflow cells these are the full logical lengths, not the on-page
// portions.
func leafCellPayloadLen(data []byte, offset int) (keyLen, valLen int, err error) {
	if offset >= len(data) {
		return 0, 0, ErrCorrupt
	}
	kl, n, e := getVarintSafe(data[offset:])
	if e != nil {
		return 0, 0, ErrCorrupt
	}
	if offset+n >= len(data) {
		return 0, 0, ErrCorrupt
	}
	vl, _, e := getVarintSafe(data[offset+n:])
	if e != nil {
		return 0, 0, ErrCorrupt
	}
	if int64(kl) < 0 || int64(vl) < 0 || kl > uint64(payloadLimit) || vl > uint64(payloadLimit) {
		return 0, 0, ErrCorrupt
	}
	return int(kl), int(vl), nil
}

// countOverflowChain counts the pages of a cell's overflow chain, as many as its
// payload needs (pager.freeOverflowChain), and follows their pointers.
func (bt *btree) countOverflowChain(c cellData) (int, error) {
	n, pgno := bt.pager.overflowPages(c.spilled), c.overflowPg
	// Snapshot bound, not pager.dbSize: a read-only process never refreshes
	// pager.dbSize, so chains through pages a peer process allocated after we
	// opened would be falsely rejected as corrupt. See readerDbSizeBound.
	dbSize := bt.pager.readerDbSizeBound(bt.cache)
	// A chain has fewer pages than the file: a longer one goes in a circle.
	if n > 0 && n >= dbSize {
		return 0, ErrCorrupt
	}
	for left := n; left > 0; left-- {
		if pgno < 2 || pgno > dbSize {
			return 0, ErrCorrupt
		}
		if left == 1 {
			break // the last page's pointer is not read
		}
		pg, err := bt.getPage(pgno)
		if err != nil {
			return 0, err
		}
		pgno = binary.BigEndian.Uint32(pg.data[0:4])
		bt.pager.releasePage(pg)
	}
	return int(n), nil
}
