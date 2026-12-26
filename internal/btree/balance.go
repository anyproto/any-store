package btree

import (
	"cmp"
	"encoding/binary"
	"slices"
)

// The balancer: balance(), balance_quick, balance_deeper and balance_nonroot of
// SQLite 3.52.0 (btree.c:7992-9244). It takes SQLite's decisions in SQLite's
// order, so that the same inserts and deletes give a tree with the same pages,
// page numbers and free bytes. What differs:
//
//  1. An output page is written whole, from a copy of all cells, and the packing
//     starts from their sizes. SQLite edits the page in place (editPage,
//     btree.c:7858), which needs a freeblock chain, and starts from the free
//     bytes its header gives (btree.c:8539). The two agree on a sound page.
//  2. A divider taken out of a parent leaves no hole: the cells before it move
//     up at once (dropInteriorCell). The reason is the same.
//  3. The divider between two leaves is the last key on the left plus a zero
//     byte, with an overflow chain of its own when it is long (dividerFor).
//  4. Entries are on leaves only, as in SQLite's tables, so what SQLite does for
//     the entries of an interior page of an index has no counterpart.
//  5. The cells a page has no room for are held by balance, not by the page:
//     only one page has some at a time, and page structs serve readers too.
//  6. There can be four of them. SQLite asserts three (btree.c:7348); it has no
//     tree with both leaf cells over half a page and long dividers.
//  7. All siblings are read and checked before the parent is changed, where
//     SQLite takes the dividers out as it goes. There is no statement journal
//     here, so an error had better come before the first change.
//  8. A root in use is found by its pin count, not by anotherValidCursor: the
//     cursors on the tree have just been saved. Page 1 as a child is refused by
//     its number: no pBt->pPage1 holds a reference to it.
//  9. There is no pointer map, no secure delete and no bulk load.
//  10. A leaf cell can be smaller than four bytes, which is SQLite's minimum
//     (btree.c:1341). See
//     docs/btree/NOTES.md#drift-26-leaf-cell-size-missing-four-byte-minimum-clamp

const (
	// nbSiblings is SQLite's NB (btree.c:7505), nbMaxOut the size of its apNew.
	nbSiblings = 3
	nbMaxOut   = nbSiblings + 2
	// maxOvfl is the size of MemPage.apOvfl: a balance writes at most nbMaxOut
	// pages, so it hands its parent at most nbMaxOut-1 dividers.
	maxOvfl = nbMaxOut - 1
)

// cellRef is the place of a cell in a page or a buffer: SQLite's apCell[i] and
// szCell[i].
type cellRef struct {
	off, size uint32
}

func (c cellRef) in(buf []byte) []byte {
	return buf[c.off : c.off+c.size]
}

func (c cellRef) overlaps(o cellRef) bool {
	return c.off < o.off+o.size && o.off < c.off+c.size
}

// cellAt finds the cell of slot i, which has to lie in the content area.
func (p *page) cellAt(i int, lim payloadLimits) (cellRef, error) {
	contentOff, err := p.contentAreaOffset(lim.usable)
	if err != nil {
		return cellRef{}, err
	}
	off := int(p.getCellOffset(i))
	size, err := p.cellSize(off, lim)
	if err != nil {
		return cellRef{}, err
	}
	if off < contentOff || off+size > lim.usable {
		return cellRef{}, ErrCorrupt
	}
	return cellRef{uint32(off), uint32(size)}, nil
}

// cellSize is cellSizePtr, with a short way for a small leaf cell. lim is the
// rule for leaf cells.
func (p *page) cellSize(off int, lim payloadLimits) (int, error) {
	if p.header.isInterior() {
		_, size, err := parseInteriorCell(p.data, off, lim.usable)
		return size, err
	}
	if off+2 <= len(p.data) && p.data[off] < 0x80 && p.data[off+1] < 0x80 {
		if n := int(p.data[off]) + int(p.data[off+1]); n <= lim.maxLocal {
			return 2 + n, nil
		}
	}
	_, size, err := parseLeafCellWithSize(p.data, off, lim)
	return size, err
}

// overflowCells are the cells that did not fit the page being balanced:
// MemPage.nOverflow, apOvfl and aiOvfl. They are adjacent, so the slot of the
// first is enough. space is balance()'s pSpace.
type overflowCells struct {
	n     int
	idx   int
	cells [maxOvfl]cellRef
	space []byte
}

// push returns size bytes for the cell of slot i.
func (ov *overflowCells) push(i, size int) []byte {
	if ov.n == 0 {
		ov.idx = i
	}
	off := len(ov.space)
	ov.space = ov.space[:off+size]
	ov.cells[ov.n] = cellRef{uint32(off), uint32(size)}
	ov.n++
	return ov.space[off:]
}

func (ov *overflowCells) reset() {
	ov.n = 0
	ov.space = ov.space[:0]
}

// balanceScratch is the memory of one balance. The pager has one, for its
// writer.
type balanceScratch struct {
	arena []byte    // the cells being balanced
	cells []cellRef // where they are, in the order of their keys
	ovfl  [2]overflowCells
	div   []byte // a leaf divider
}

func (p *pager) takeBalanceScratch() *balanceScratch {
	if p.balScratch == nil {
		usable, divSize := p.usableSize(), maxInteriorCell(p.usableSize())
		s := &balanceScratch{
			// three siblings, a new leaf cell, four new dividers
			arena: make([]byte, 0, (nbSiblings+1)*usable+maxOvfl*divSize),
			div:   make([]byte, divSize),
		}
		for i := range s.ovfl {
			s.ovfl[i].space = make([]byte, 0, max(maxOvfl*divSize, usable))
		}
		p.balScratch = s
	}
	return p.balScratch
}

// maxInteriorCell is the most an interior cell takes: child, length (a cell
// copied from a page can have a varint of any size), local key, overflow page.
func maxInteriorCell(usable int) int {
	return 4 + 9 + maxLocalPayload(usable) + overflowPtrSize
}

// add copies a cell to the arena.
func (s *balanceScratch) add(cell []byte) cellRef {
	ref := cellRef{uint32(len(s.arena)), uint32(len(cell))}
	s.arena = append(s.arena, cell...)
	return ref
}

// gather adds the cells of a page, with its overflow cells among them, and
// returns the space they would take on it. ov is nil for a page without any.
func (s *balanceScratch) gather(pg *page, ov *overflowCells, lim payloadLimits) (int, error) {
	contentOff, err := pg.contentAreaOffset(lim.usable)
	if err != nil {
		return 0, err
	}
	first, base := len(s.cells), len(s.arena)-contentOff
	s.arena = append(s.arena, pg.data[contentOff:lim.usable]...)
	used := 0
	for i := range int(pg.header.cellCount) {
		c, err := pg.cellAt(i, lim)
		if err != nil {
			return 0, err
		}
		s.cells = append(s.cells, cellRef{uint32(base + int(c.off)), c.size})
		used += int(c.size) + 2
	}
	if ov == nil || ov.n == 0 {
		return used, nil
	}
	if ov.idx > int(pg.header.cellCount) {
		return 0, ErrCorrupt
	}
	var refs [maxOvfl]cellRef
	for i, c := range ov.cells[:ov.n] {
		refs[i] = s.add(c.in(ov.space))
		used += int(c.size) + 2
	}
	s.cells = slices.Insert(s.cells, first+ov.idx, refs[:ov.n]...)
	return used, nil
}

// packing is the distribution of a balance's cells over n pages: SQLite's k,
// cntNew and szNew. cnt[i] is the index of the first cell after page i, sz[i]
// the space the cells of page i take.
type packing struct {
	n       int
	cnt, sz [nbMaxOut]int
}

// pack turns the distribution over the old pages into the one over the new
// pages (btree.c:8545-8631). skip is 1 for interior pages, between which one
// cell goes to the parent, and 0 for leaves.
func (p *packing) pack(cells []cellRef, usableSpace, skip int) error {
	// The space cell i takes on a page. After the last cell comes nothing.
	size := func(i int) int {
		if i == len(cells) {
			return 0
		}
		return int(cells[i].size) + 2
	}
	// Fill the pages from the left.
	for i := 0; i < p.n; i++ {
		for p.sz[i] > usableSpace {
			if i+1 >= p.n {
				if p.n = i + 2; p.n > nbMaxOut {
					return ErrCorrupt
				}
				p.sz[i+1], p.cnt[i+1] = 0, len(cells)
			}
			p.cnt[i]--
			p.sz[i] -= size(p.cnt[i])
			p.sz[i+1] += size(p.cnt[i] + skip)
		}
		for p.cnt[i] < len(cells) && p.sz[i]+size(p.cnt[i]) <= usableSpace {
			p.sz[i] += size(p.cnt[i])
			p.sz[i+1] -= size(p.cnt[i] + skip)
			p.cnt[i]++
		}
		if p.cnt[i] >= len(cells) {
			p.n = i + 1
		} else if p.cnt[i] <= 0 || i > 0 && p.cnt[i] <= p.cnt[i-1] {
			return ErrCorrupt
		}
	}
	// The last page may be nearly empty, or empty. Move cells to the right as long
	// as the right page stays the smaller one.
	for i := p.n - 1; i > 0; i-- {
		slack := 0
		if i == p.n-1 {
			slack = 2
		}
		for r := p.cnt[i-1] - 1; r >= 0; r-- {
			szR, szD := size(r), size(r+skip)
			if p.sz[i] != 0 && p.sz[i]+szD > p.sz[i-1]-szR+slack {
				break
			}
			p.sz[i] += szD
			p.sz[i-1] -= szR
			p.cnt[i-1] = r
		}
		if p.cnt[i-1] <= 0 || i > 1 && p.cnt[i-1] <= p.cnt[i-2] {
			return ErrCorrupt
		}
	}
	return nil
}

// balance is balance() (btree.c:9115-9244). pg is the page an insert or a delete
// changed, path the way down to it, ov the cell that did not fit pg (see
// newOverflow). balance releases pg and the path. They stay pinned until then:
// the pin counts show a page that is its own ancestor or is linked twice.
func (bt *btree) balance(pg *page, path []pathEntry, ov *overflowCells) error {
	p, usable := bt.pager, bt.usablePageSize()
	up := &p.takeBalanceScratch().ovfl[1] // the cells the parent has no room for
	defer func() { bt.releasePath(pg, path) }()
	for {
		if ov.n == 0 {
			// A root is never too empty.
			free, err := pg.nFree(usable)
			if err != nil || free*3 <= usable*2 || len(path) == 0 {
				return err
			}
		}
		// A page that is its own ancestor (btree.c:9155), or page 1 as a child.
		if pg.pinCount > 1 || len(path) > 0 && pg.pgno == 1 {
			return ErrCorrupt
		}
		if len(path) == 0 {
			child, err := bt.balanceDeeper(pg)
			if err != nil {
				return err
			}
			path = append(path, pathEntry{pg, 0})
			pg = child // and ov is the child's now
			continue
		}
		parent, idx := path[len(path)-1].pg, path[len(path)-1].idx
		err := p.makeWritable(parent)
		if err != nil {
			return err
		}
		up.reset()
		if pg.header.isLeaf() && ov.n == 1 && ov.idx == int(pg.header.cellCount) &&
			parent.pgno != 1 && idx == int(parent.header.cellCount) {
			err = bt.balanceQuick(parent, pg, ov, up)
		} else {
			err = bt.balanceNonroot(parent, idx, len(path) == 1, ov, up)
		}
		if err != nil {
			return err
		}
		if n := int64(up.n); n > p.maxBalanceNUp.Load() {
			p.maxBalanceNUp.Store(n)
		}
		p.releasePage(pg)
		ov, up = up, ov
		pg, path = parent, path[:len(path)-1]
	}
}

// newOverflow returns the overflow cells a balance starts with, none yet.
func (bt *btree) newOverflow() *overflowCells {
	ov := &bt.pager.takeBalanceScratch().ovfl[0]
	ov.reset()
	return ov
}

// leafOverflow writes a new leaf cell as the overflow cell of slot idx.
func (bt *btree) leafOverflow(idx int, key, value []byte) (*overflowCells, error) {
	ov, lim := bt.newOverflow(), bt.leafLimits()
	cell := ov.push(idx, leafCellSizeWithOverflow(key, value, lim))
	total := len(key) + len(value)
	if total <= lim.maxLocal {
		writeLeafCell(cell, key, value)
		return ov, nil
	}
	nLocal := localPayloadSize(total, lim)
	localKey := min(nLocal, len(key))
	first, err := bt.pager.writeOverflowChainMulti(key[localKey:], value[nLocal-localKey:])
	if err != nil {
		return nil, err
	}
	writeLeafCellOverflow(cell, key, value, nLocal, first)
	return ov, nil
}

// balanceDeeper is balance_deeper (btree.c:9034-9079): the content of the root
// moves to a new child, and the root becomes an interior page without cells.
func (bt *btree) balanceDeeper(root *page) (*page, error) {
	if err := bt.pager.makeWritable(root); err != nil {
		return nil, err
	}
	child, err := bt.pager.allocatePageNear(root.pgno)
	if err != nil {
		return nil, err
	}
	if err := bt.copyNodeContent(root, child); err != nil {
		bt.pager.releasePage(child)
		return nil, err
	}
	bt.zeroPage(root, pageTypeIntIdx)
	root.setChild(0, child.pgno)
	return child, nil
}

// zeroPage makes pg an empty page. The file header on page 1 and the reserved
// bytes at the end of a page stay.
func (bt *btree) zeroPage(pg *page, pageType uint8) {
	usable := bt.usablePageSize()
	clear(pg.data[pg.hdrOffset():usable])
	pg.header = pageHeader{pageType: pageType, cellContentOff: uint16(usable)}
	pg.header.serialize(pg.data[pg.hdrOffset():])
}

// copyNodeContent makes to a copy of from (btree.c:8148-8176). When to is page 1,
// from has the 100 bytes to spare that the file header takes there.
func (bt *btree) copyNodeContent(from, to *page) error {
	usable := bt.usablePageSize()
	contentOff, err := from.contentAreaOffset(usable)
	if err != nil {
		return err
	}
	hdr := from.data[from.hdrOffset() : from.cellPointerOffset()+2*int(from.header.cellCount)]
	copy(to.data[contentOff:usable], from.data[contentOff:usable])
	clear(to.data[to.hdrOffset()+len(hdr) : contentOff])
	copy(to.data[to.hdrOffset():], hdr)
	to.header = from.header
	return nil
}

// balanceQuick is balance_quick (btree.c:7992-8086): a new cell after all others
// of the tree gets a page of its own. pg, which has no room for it, is not
// written.
func (bt *btree) balanceQuick(parent, pg *page, ov, up *overflowCells) error {
	if pg.header.cellCount == 0 { // btree.c:8002
		return ErrCorrupt
	}
	last, err := pg.cellAt(int(pg.header.cellCount)-1, bt.leafLimits())
	if err != nil {
		return err
	}
	newPg, err := bt.pager.allocatePage()
	if err != nil {
		return err
	}
	defer bt.pager.releasePage(newPg)
	newPg.header = pageHeader{pageType: pg.header.pageType}
	if err := bt.writeCells(newPg, ov.space, ov.cells[:1]); err != nil {
		return err
	}
	bt.pager.balanceQuickDispatchCount.Add(1)
	div, err := bt.dividerFor(last.in(pg.data), ov.cells[0].in(ov.space))
	if err != nil {
		return err
	}
	if err := bt.insertInteriorCell(parent, up, int(parent.header.cellCount), div, pg.pgno); err != nil {
		return err
	}
	parent.setChild(int(parent.header.cellCount), newPg.pgno)
	return nil
}

// balanceNonroot is balance_nonroot (btree.c:8230-9012): it spreads the cells of
// the page in slot parentIdx, those of ov included, and of up to two siblings
// over as many pages as they need. The dividers that parent has no room for go
// to up.
// DRIFT: the differences at the top of this file. See docs/btree/NOTES.md#old-drift-balance-nonroot-3sibling-index-btree-deviations
func (bt *btree) balanceNonroot(parent *page, parentIdx int, isRoot bool, ov, up *overflowCells) error {
	p, lim := bt.pager, bt.leafLimits()
	p.balanceNonrootDispatchCount.Add(1)
	if ov.n == 0 {
		p.deleteRebalanceDispatchCount.Add(1)
	}

	// The siblings are the page and one on each side, or two on one side
	// (btree.c:8296-8310). nxDiv is the slot of the first.
	nParent := int(parent.header.cellCount)
	nOld := min(nParent+1, nbSiblings)
	nxDiv := max(0, min(parentIdx-1, nParent-2))

	var apOld [nbSiblings]*page
	var apNew [nbMaxOut]*page
	defer func() {
		for _, pg := range apOld {
			p.releasePage(pg)
		}
		for _, pg := range apNew {
			p.releasePage(pg)
		}
	}()

	s := p.takeBalanceScratch()
	s.arena, s.cells = s.arena[:0], s.cells[:0]
	pk := packing{n: nOld}
	var oldDiv [nbSiblings - 1]cellRef  // the dividers in the parent
	var oldChain [nbSiblings - 1]uint32 // their chains, if they go
	leaf := false
	for i := range nOld {
		slot := nxDiv + i
		pgno, err := parent.childAt(slot)
		if err != nil {
			return err
		}
		if pgno < 2 || pgno > p.dbSize.Load() {
			return ErrCorrupt
		}
		pg, err := p.getPage(pgno)
		if err != nil {
			return err
		}
		apOld[i] = pg
		pins, its := 1, (*overflowCells)(nil)
		if slot == parentIdx {
			pins, its = 2, ov
		}
		// One pin more is a page linked twice, or a page above (btree.c:8658).
		if pg.pinCount != pins || pg.header.pageType != apOld[0].header.pageType {
			return ErrCorrupt
		}
		if leaf = pg.header.isLeaf(); !leaf && !pg.header.isInterior() {
			return ErrCorrupt
		}
		if pk.sz[i], err = s.gather(pg, its, lim); err != nil {
			return err
		}
		pk.cnt[i] = len(s.cells)
		if i == nOld-1 {
			break
		}
		if oldDiv[i], err = parent.cellAt(slot, lim); err != nil {
			return err
		}
		div := oldDiv[i].in(parent.data)
		if leaf {
			c, _, err := parseInteriorCell(div, 0, lim.usable)
			if err != nil {
				return err
			}
			oldChain[i] = c.overflowPg
			continue
		}
		// Between interior pages the divider is one of the cells. Its child is the
		// right child of the page before it (btree.c:8493).
		ref := s.add(div)
		binary.BigEndian.PutUint32(s.arena[ref.off:], pg.header.rightChild)
		s.cells = append(s.cells, ref)
	}
	// SQLite finds dividers that share bytes when it frees the second one
	// (freeSpace, btree.c:1965, 1981).
	if nOld == nbSiblings && oldDiv[0].overlaps(oldDiv[1]) {
		return ErrCorrupt
	}

	usableSpace, skip := lim.usable-12, 1
	if leaf {
		usableSpace, skip = lim.usable-8, 0
	}
	if err := pk.pack(s.cells, usableSpace, skip); err != nil {
		return err
	}
	nNew := pk.n
	p.lastBalanceNOld.Store(int64(nOld))
	p.lastBalanceNNew.Store(int64(nNew))

	// The old pages are used again as far as they are needed, and new ones are
	// allocated after that (btree.c:8651-8687). The cells go to them in the order
	// of the page numbers, for a scan of the file (btree.c:8695-8723).
	pageType, lastChild := apOld[0].header.pageType, apOld[nOld-1].header.rightChild
	near := apOld[0].pgno
	for i := range nNew {
		if i < nOld {
			if err := p.makeWritable(apOld[i]); err != nil {
				return err
			}
			apNew[i], apOld[i] = apOld[i], nil
			continue
		}
		pg, err := p.allocatePageNear(near)
		if err != nil {
			return err
		}
		apNew[i], near = pg, pg.pgno
	}
	slices.SortFunc(apNew[:nNew], func(a, b *page) int { return cmp.Compare(a.pgno, b.pgno) })

	// The new dividers. Between interior pages they are the cells at the cuts.
	var newDiv [maxOvfl]cellRef
	for i, cut := range pk.cnt[:nNew-1] {
		newDiv[i] = s.cells[cut]
		if leaf {
			div, err := bt.dividerFor(s.cells[cut-1].in(s.arena), s.cells[cut].in(s.arena))
			if err != nil {
				return err
			}
			newDiv[i] = s.add(div)
		}
	}

	// The parent gives up the old dividers, and the slot that is left leads to
	// the last page (btree.c:8741). Each other page brings its divider.
	for i := nOld - 2; i >= 0; i-- {
		if err := bt.dropInteriorCell(parent, nxDiv+i, int(oldDiv[i].size)); err != nil {
			return err
		}
	}
	parent.setChild(nxDiv, apNew[nNew-1].pgno)
	start := 0
	for i, pg := range apNew[:nNew] {
		pg.header = pageHeader{pageType: pageType}
		if !leaf {
			pg.header.rightChild = lastChild
			if i < nNew-1 {
				pg.header.rightChild = binary.BigEndian.Uint32(newDiv[i].in(s.arena))
			}
		}
		if err := bt.writeCells(pg, s.arena, s.cells[start:pk.cnt[i]]); err != nil {
			return err
		}
		start = pk.cnt[i] + skip
		if i < nNew-1 {
			if err := bt.insertInteriorCell(parent, up, nxDiv+i, newDiv[i].in(s.arena), pg.pgno); err != nil {
				return err
			}
		}
	}

	for _, first := range oldChain {
		if first != 0 {
			if err := p.freeOverflowChain(first); err != nil {
				return err
			}
		}
	}
	// Balance-shallower (btree.c:8942): a root with one child takes over its
	// content. Page 1 has 100 bytes less, so it can stay without a cell.
	if isRoot && parent.header.cellCount == 0 && up.n == 0 && parent.hdrOffset() <= usableSpace-pk.sz[0] {
		if err := bt.copyNodeContent(apNew[0], parent); err != nil {
			return err
		}
		if err := p.freePage(apNew[0].pgno); err != nil {
			return err
		}
	}
	for _, pg := range apOld { // those not used again
		if pg != nil {
			if err := p.freePage(pg.pgno); err != nil {
				return err
			}
		}
	}
	return nil
}

// zeroByte is the last byte of a leaf divider.
var zeroByte = []byte{0}

// dividerFor makes the divider between two leaves from the last cell before the
// cut and the first one after it: the last key on the left, as in SQLite
// (btree.c:8830-8842), and a zero byte. In SQLite a key equal to the divider goes
// left, here it goes right, and key+0x00 is the smallest key above key. A key at
// the record size limit takes no more bytes; then the divider is the first key
// on the right. The divider has no child yet and is valid until the next call.
// DRIFT: the divider is a copy of a key plus a zero byte, with a chain of its own; SQLite's is the last rowid on the left. See docs/btree/NOTES.md#old-drift-balance-quick-first-key-divider
func (bt *btree) dividerFor(left, right []byte) ([]byte, error) {
	key, err := bt.leafCellKey(left)
	tail := zeroByte
	if err == nil && !payloadFits(uint64(len(key))+1, 0) {
		key, err = bt.leafCellKey(right)
		tail = nil
	}
	if err != nil {
		return nil, err
	}
	buf, usable := bt.pager.takeBalanceScratch().div, bt.usablePageSize()
	n := len(key) + len(tail)
	if n <= maxLocalPayload(usable) {
		size := 4 + putVarint(buf[4:], uint64(n))
		size += copy(buf[size:], key)
		size += copy(buf[size:], tail)
		return buf[:size], nil
	}
	local := interiorLocalPayloadSize(n, usable) // never more than len(key)
	first, err := bt.pager.writeOverflowChainMulti(key[local:], tail)
	if err != nil {
		return nil, err
	}
	return buf[:writeInteriorCellOverflow(buf, 0, n, key[:local], first)], nil
}

// leafCellKey returns the whole key of a leaf cell.
func (bt *btree) leafCellKey(cell []byte) ([]byte, error) {
	c, _, err := parseLeafCellWithSize(cell, 0, bt.leafLimits())
	if err != nil {
		return nil, err
	}
	c.rawCell = cell
	return bt.cellFullKey(&c)
}

// dropInteriorCell is dropCell (btree.c:7252) for a cell that cellAt has checked.
// The cells before it on the page move up by its size, so an interior page has
// no free bytes outside the gap. A cell that begins in the gap or inside the
// dropped one would then lead to other bytes, so it is refused; SQLite moves
// nothing here and doesn't look.
func (bt *btree) dropInteriorCell(pg *page, i, size int) error {
	usable := bt.usablePageSize()
	contentOff, err := pg.contentAreaOffset(usable)
	if err != nil {
		return err
	}
	off := int(pg.getCellOffset(i))
	copy(pg.data[contentOff+size:off+size], pg.data[contentOff:off])
	clear(pg.data[contentOff : contentOff+size])

	n, ptr := int(pg.header.cellCount), pg.cellPointerOffset()
	copy(pg.data[ptr+2*i:ptr+2*n], pg.data[ptr+2*i+2:ptr+2*n])
	binary.BigEndian.PutUint16(pg.data[ptr+2*n-2:], 0)
	for j := range n - 1 {
		o := int(pg.getCellOffset(j))
		if o >= off+size {
			continue
		}
		// A cell that overlaps the dropped one can end up past the page.
		if o < contentOff || o >= off || o+size+4 > usable {
			return ErrCorrupt
		}
		pg.setCellOffset(j, uint16(o+size))
	}
	pg.header.cellCount--
	pg.header.cellContentOff = uint16(contentOff + size)
	pg.header.serialize(pg.data[pg.hdrOffset():])
	return nil
}

// insertInteriorCell is insertCell (btree.c:7316-7407): the cell, with child in
// it, goes to slot i, or to up if the page has no room for it. After one cell
// went there the rest follow.
func (bt *btree) insertInteriorCell(pg *page, up *overflowCells, i int, cell []byte, child uint32) error {
	contentOff, err := pg.contentAreaOffset(bt.usablePageSize())
	if err != nil {
		return err
	}
	n, ptr := int(pg.header.cellCount), pg.cellPointerOffset()
	var dst []byte
	if up.n > 0 || len(cell)+2 > contentOff-ptr-2*n {
		dst = up.push(i, len(cell))
	} else {
		contentOff -= len(cell)
		dst = pg.data[contentOff:]
		copy(pg.data[ptr+2*i+2:ptr+2*n+2], pg.data[ptr+2*i:ptr+2*n])
		pg.setCellOffset(i, uint16(contentOff))
		pg.header.cellCount++
		pg.header.cellContentOff = uint16(contentOff)
		pg.header.serialize(pg.data[pg.hdrOffset():])
	}
	copy(dst, cell)
	binary.BigEndian.PutUint32(dst, child)
	return nil
}

// writeCells is rebuildPage (btree.c:7629): the page gets these cells of src and
// no others. The caller has set its type and right child.
func (bt *btree) writeCells(pg *page, src []byte, cells []cellRef) error {
	if hook := rebuildPageFaultHook.Load(); hook != nil {
		if err := (*hook)(pg); err != nil {
			return err
		}
	}
	ptr, contentOff := pg.cellPointerOffset(), bt.usablePageSize()
	end := ptr + 2*len(cells)
	for _, c := range cells {
		contentOff -= int(c.size)
		if contentOff < end { // btree.c:7675
			return ErrCorrupt
		}
		copy(pg.data[contentOff:], c.in(src))
		binary.BigEndian.PutUint16(pg.data[ptr:], uint16(contentOff))
		ptr += 2
	}
	clear(pg.data[end:contentOff])
	pg.header.cellCount = uint16(len(cells))
	pg.header.cellContentOff = uint16(contentOff)
	pg.header.serialize(pg.data[pg.hdrOffset():])
	return nil
}
