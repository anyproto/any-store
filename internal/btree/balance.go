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
//     byte, with an overflow chain of its own when it is long (dividerFor). The
//     copy of a vacuum has long ones cut (cutDivider).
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
//     cursors on the tree have just been saved. Page 1 as a sibling is refused
//     by its number: no pBt->pPage1 holds a reference to it.
//  9. There is no pointer map and no secure delete, and no bulk load, also not in
//     the copy of a vacuum. See
//     docs/btree/NOTES.md#drift-2026-12-29-1-the-copy-is-made-without-bulk-mode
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

// add copies a cell to the arena.
func (s *balanceScratch) add(cell []byte) cellRef {
	ref := cellRef{uint32(len(s.arena)), uint32(len(cell))}
	s.arena = append(s.arena, cell...)
	return ref
}

// gather adds the cells of a page, with its overflow cells among them, and
// returns the space they would take on it. ov is nil for a page without any.
func (s *balanceScratch) gather(pg *page, ov *overflowCells, lim payloadLimits) (int, error) {
	// Too many fragment bytes are refused as well (btree.c:8325-8331).
	if _, err := pg.nFree(lim.usable); err != nil {
		return 0, err
	}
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
		// A page that is its own ancestor (btree.c:9155).
		if pg.pinCount > 1 {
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
		if err == nil {
			_, err = parent.nFree(usable) // btree.c:9165-9167
		}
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
	if err := bt.fillInCell(cell, key, value, lim); err != nil {
		return nil, err
	}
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

// copyNodeContent makes to a copy of from (btree.c:8148-8188). When to is page 1,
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
	var oldDiv [nbSiblings - 1]cellRef    // the dividers in the parent
	var oldChain [nbSiblings - 1]cellData // they themselves, if their chains go
	leaf := false
	for i := range nOld {
		slot := nxDiv + i
		pgno, err := parent.childAt(slot, lim.usable)
		if err != nil {
			return err
		}
		if pgno < 2 || pgno > p.dbSize.Load() {
			return ErrCorrupt
		}
		// A sibling may have no cells, as in getAndInitPage (btree.c:8319).
		pg, err := p.verifyTreePage(p.getPage(pgno))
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
		leaf = pg.header.isLeaf()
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
			// Asked before the first change; freeOverflowChain asks again.
			if c.spilled != 0 && (c.overflowPg < 2 || c.overflowPg > p.dbSize.Load()) {
				return ErrCorrupt
			}
			oldChain[i] = c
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
	// allocated after that (btree.c:8651-8681). The cells go to them in the order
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

	for _, c := range oldChain {
		if err := p.freeOverflowChain(c); err != nil {
			return err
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
	key, tail, err := bt.dividerKey(left, right)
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

// dividerKey returns the key of dividerFor, in two parts.
func (bt *btree) dividerKey(left, right []byte) (key, tail []byte, err error) {
	if bt.cutDividers {
		_, n, err := leafLocalKey(left, 0, bt.leafLimits())
		if err != nil {
			return nil, nil, err
		}
		if n >= maxLocalPayload(bt.usablePageSize()) { // with the zero byte it needs a chain
			key, err = bt.cutDivider(left, right)
			return key, nil, err
		}
	}
	if key, err = bt.leafCellKey(left); err == nil && !payloadFits(uint64(len(key))+1, 0) {
		key, err = bt.leafCellKey(right)
		return key, nil, err
	}
	return key, zeroByte, err
}

// cutDivider returns the divider in the copy of a vacuum between two leaves whose last
// key on the left is long: the first key on the right without the pages at the end of its
// overflow chain that the divider can do without, being greater than the key on the
// left. Its cell holds as much in its page as one with the whole key would. So the
// interior pages have as many children as with whole keys, and the planner's estimate
// of a range, which takes these for equally large (Cursor.keyRank), is no worse.
//
// In one case the cell holds more: the divider needs more bytes than the page would
// hold of the whole key, but not so many that it needs a chain itself. The estimate
// can be wrong then; a chain would cost a page for every leaf.
//
// The chains of the two keys are read only where their cells do not hold what is
// needed.
// DRIFT: a long divider in the copy of a vacuum is the start of a key; SQLite's is an integer or an entry of the index. See docs/btree/NOTES.md#drift-2026-12-25-7-the-copy-cuts-long-dividers
func (bt *btree) cutDivider(left, right []byte) ([]byte, error) {
	lim, usable := bt.leafLimits(), bt.usablePageSize()
	key, keyLen, err := leafLocalKey(right, 0, lim)
	if err != nil {
		return nil, err
	}
	least := interiorLocalPayloadSize(keyLen, usable)
	if least == keyLen {
		return bt.leafCellKey(right)
	}
	last, lastLen, err := leafLocalKey(left, 0, lim)
	if err != nil {
		return nil, err
	}
	n := commonPrefix(last, key)
	if n == len(last) && n < lastLen || n == len(key) && n < keyLen {
		if last, err = bt.leafCellKey(left); err != nil {
			return nil, err
		}
		if key, err = bt.leafCellKey(right); err != nil {
			return nil, err
		}
		n = commonPrefix(last, key)
	}
	size := max(n+1, least)
	if size > maxLocalPayload(usable) {
		perPage := overflowPageUsable(usable)
		size = min(keyLen, least+(size-least+perPage-1)/perPage*perPage)
	}
	if size > len(key) {
		if key, err = bt.leafCellKey(right); err != nil {
			return nil, err
		}
	}
	return key[:size], nil
}

// commonPrefix returns how many bytes a and b begin with alike.
func commonPrefix(a, b []byte) int {
	n := min(len(a), len(b))
	for i := range n {
		if a[i] != b[i] {
			return i
		}
	}
	return n
}

// leafCellKey returns the whole key of a leaf cell.
func (bt *btree) leafCellKey(cell []byte) ([]byte, error) {
	return leafFullKey(cell, 0, bt.leafLimits(), bt.pager, bt.walMaxFrame, bt.cache)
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

// insertInteriorCell is insertCell (btree.c:7316-7401): the cell, with child in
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
	pg.header.firstFreeBlk, pg.header.fragBytes = 0, 0
	pg.header.cellCount = uint16(len(cells))
	pg.header.cellContentOff = uint16(contentOff)
	pg.header.serialize(pg.data[pg.hdrOffset():])
	return nil
}
