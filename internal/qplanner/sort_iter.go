package qplanner

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"math"
	"slices"

	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-store/v2/internal/btree"
	"github.com/anyproto/any-store/v2/query"
	"github.com/anyproto/any-store/v2/syncpool"
)

// SortIter collects all results from the source iterator, fetches documents,
// computes sort keys, sorts in memory, then yields results in sorted order.
// When TopK > 0, uses a max-heap of size TopK to keep only the smallest K entries,
// reducing sort from O(N log N) to O(N log K) and memory from O(N) to O(K) entries.
//
// Arena bounding: a row's packed sort-key + docId is built in the arena's spare
// tail capacity and kept ONLY when the row enters/stays in the top-K heap, as
// SQLite's pushOntoSorter decides before it inserts a record: "inserted into
// the sorter if either (a) there are currently less than LIMIT+OFFSET items or
// (b) the new record is smaller than the largest record currently in the
// sorter", and otherwise the row is skipped (select.c:833-846). A losing row
// simply truncates the tail back — zero retained bytes, zero allocation. When a
// smaller row evicts the heap root and the root's vacated slot is exactly the
// new row's size, the row overwrites that slot in place (reuse, no growth);
// otherwise the row stays at the tail and the root's bytes become dead, later
// reclaimed by a compaction guard that rebuilds the arena from the live entries
// when fragmentation grows large. This keeps the arena's high-water mark O(K)
// without any per-eviction memmove. With TopK <= 0 (full sort) every row is
// materialized.
//
// The entries address the arena with 32-bit offsets, so what the sort keeps
// must fit sortArenaLimit bytes; the limit applies to a row when it is kept,
// after slot reuse and compaction, never to a candidate that loses. A sort
// whose kept rows pass it returns errSortTooLarge.
//
// Group mode (GroupFields > 0): the source yields its rows in the order of
// the sorter's first GroupFields fields, so only the rows that agree on those
// fields are sorted together, by the rest of the key. The iterator collects
// one such group, yields it, then collects the next: it holds one group and
// the first row of the next, and under TopK it stops reading the source once
// the groups it yielded hold TopK rows. This is SQLite's sorter when the loop
// satisfies a prefix of the ORDER BY (nOBSat > 0): pushOntoSorter compares
// the prefix with the previous row's, on a change emits the sorted block and
// resets the sorter, and ends the loop once LIMIT+OFFSET rows were pushed,
// the counter running across the blocks; the sorter record leaves the
// satisfied prefix out (select.c:789-829, makeSorterRecord).
//
// The plan sorts in groups only over an index proven to hold one entry per
// document. A row whose entry is flagged multikey (the source's flag, or the
// stop's where a stage between them drops it) is then of a document written
// since, through the iterator's own transaction, and its sort key need not
// be the one of the group its entry lies in: it ends no group and opens
// none, and is sorted with the group the scan met it in, so the rows around
// it keep their order.
type SortIter struct {
	Source Iterator
	Data   *CursorSource
	Sorter query.Sort
	Buf    *syncpool.DocBuffer
	Plan   *Plan
	TopK   int // if > 0, keep only the top K entries (limit + offset)

	// GroupFields is the number of leading sort fields the source's order
	// provides; 0 sorts the whole stream. A sorter that cannot be cut after
	// them (splitSort: one that holds a custom sorter) sorts the whole
	// stream as well.
	GroupFields int
	// Stop, when set, sits above the source index scan: it is armed once
	// the group being read fills TopK, and the scan then ends with that
	// group.
	Stop *GroupStop

	arena   []byte
	entries []sortEntry
	idx     int
	// liveBytes is the sum of keyLen over the entries currently in the heap.
	// Used by the compaction guard to detect when arena waste (dead bytes left
	// by evicted entries whose slot could not be reused in place) is large.
	liveBytes int
	order     []int // reusable scratch: live-entry indices sorted by arena offset (compaction)
	inited    bool
	// keySorter builds the key the arena holds: Sorter, or in group mode its
	// part after the first GroupFields fields.
	keySorter query.Sort
	// rawSorter is Sorter's RawSort fast path, resolved once in init.
	// When the source yields no pre-parsed document, the sort key is built by
	// seeking the sort fields' raw fragments instead of parsing the whole
	// document (see appendSortKey). rawFallbacks counts consecutive documents
	// the raw path could not handle (e.g. an array container on the sort
	// path); after a few the fast path is disabled for the rest of this sort —
	// field shapes are homogeneous within a collection, so early fallbacks
	// predict wasted walks on every remaining document. Unused in group mode,
	// whose rows need the parsed document for two keys.
	rawSorter    query.RawSort
	rawFallbacks int

	// Group mode. prefixSorter builds the key of the first GroupFields
	// fields; groupKey is that key for the group being collected or yielded
	// and rowKey the scratch for the row just read (the two swap when a group
	// opens). pending is the packed key + docId of the row that closed the
	// last group and opens the next, built when it was read: the rows yielded
	// in between let the caller reuse Buf and move the source's cursors.
	// emitted counts the rows yielded, against TopK; sourceDone says nothing
	// more is read.
	prefixSorter query.Sort
	groupKey     []byte
	rowKey       []byte
	pending      []byte
	pendingDocMK uint32
	hasPending   bool
	sourceDone   bool
	emitted      int
}

// sortRawFallbackMax disables the raw sort-key path after this many
// consecutive unhandled documents.
const sortRawFallbackMax = 8

// sortEntry locates one row's packed sort key + docId in the arena. The
// lengths are 32-bit: a sort key is the whole marshaled field value (a long
// string, or an object or array sorted whole), so it has no bound below the
// arena's own, and a narrower length would wrap and slice the docId out of
// the wrong bytes. The struct stays 12 bytes — the entries are what the sort
// swaps — by keeping the multiKey flag in the top bit of the docId length.
type sortEntry struct {
	off    uint32 // offset into arena
	keyLen uint32 // total length (sort key + docId suffix)
	// docMK is the docId length (the trailing portion of the key) in the low
	// 31 bits and the multiKey flag in the top bit: set = upstream marked this
	// entry multiKey; clear = unique. The flag is forwarded as-is on emit so
	// consumer-side DocDedup can skip the seen-set for unique streams.
	docMK uint32
}

const sortEntryMultiKey = 1 << 31

func (e sortEntry) docLen() uint32 { return e.docMK &^ sortEntryMultiKey }
func (e sortEntry) multiKey() bool { return e.docMK&sortEntryMultiKey != 0 }

// errSortTooLarge is returned when the packed sort keys of the rows one sort
// keeps do not fit the 32-bit offsets of its entries.
var errSortTooLarge = errors.New("any-store: the sort keys of one in-memory sort exceed 4 GiB")

// sortArenaLimit is the most arena bytes a sort keeps: the end of every kept
// entry must be a uint32. A variable so tests can reach it without
// allocating 4 GiB. On a 32-bit platform memory runs out before a slice
// reaches it.
var sortArenaLimit uint64 = math.MaxUint32

// fitsSortArena reports whether an arena of n bytes can be addressed by the
// entries.
func fitsSortArena(n int) bool { return uint64(n) <= sortArenaLimit }

func (it *SortIter) Next() (key []byte, docId []byte, multiKey bool, err error) {
	if !it.inited {
		it.inited = true
		if err := it.init(); err != nil {
			it.release()
			return nil, nil, false, err
		}
	}

	for it.idx >= len(it.entries) {
		// Group mode: the group is yielded, collect the next. Not past TopK
		// rows: the caller's LimitIter pulls one row more than it yields, and
		// that pull must not read another group.
		if it.GroupFields == 0 || it.sourceDone || (it.TopK > 0 && it.emitted >= it.TopK) {
			if it.GroupFields > 0 {
				it.release()
			}
			return nil, nil, false, nil
		}
		if err := it.collectGroup(); err != nil {
			it.release()
			return nil, nil, false, err
		}
	}

	e := it.entries[it.idx]
	it.idx++
	it.emitted++
	docId = it.arena[e.off+e.keyLen-e.docLen() : e.off+e.keyLen]

	// Clear DocParsed so planIterator.Doc() does a lazy fetch by docId.
	// Collecting leaves DocParsed pointing at the last row read, which is
	// NOT the doc for this sorted entry. DocRaw likewise.
	if it.Plan != nil {
		it.Plan.DocParsed = nil
		it.Plan.DocRaw = nil
	}

	return docId, docId, e.multiKey(), nil
}

// init resolves the key sorters and, outside group mode, collects and sorts
// the whole stream.
func (it *SortIter) init() error {
	it.keySorter = it.Sorter
	if it.GroupFields > 0 {
		if prefix, suffix, ok := splitSort(it.Sorter, it.GroupFields); ok {
			it.prefixSorter, it.keySorter = prefix, suffix
			return nil
		}
		it.GroupFields = 0
	}
	if rs, isRaw := it.Sorter.(query.RawSort); isRaw {
		it.rawSorter = rs
	}
	return it.collectAndSort()
}

// splitSort cuts s after its first n fields: prefix builds the key of those
// fields and suffix the key of the rest, so prefix's key followed by suffix's
// is the key s builds. ok is false when s is not a standard sort
// (StandardSort), or holds no field after the n-th.
func splitSort(s query.Sort, n int) (prefix, suffix query.Sort, ok bool) {
	leaves, standard := sortLeaves(s)
	if n <= 0 || !standard {
		return nil, nil, false
	}
	cut, fields := 0, 0
	for cut < len(leaves) && fields < n {
		if _, isField := leaves[cut].(*query.SortField); isField {
			fields++
		}
		cut++
	}
	if fields < n || cut >= len(leaves) {
		return nil, nil, false
	}
	prefix, suffix = leaves[0], leaves[cut]
	if cut > 1 {
		prefix = query.Sorts(leaves[:cut])
	}
	if len(leaves)-cut > 1 {
		suffix = query.Sorts(leaves[cut:])
	}
	return prefix, suffix, true
}

// StandardSort reports whether s is made of standard fields alone: a
// query.SortField, or a query.Sorts, of any depth, of them and of
// TextScoreSort, which has no field and no key bytes. Only such a sort is
// sorted in groups: its key is the fields' keys one after another, each
// starting with a type tag, so comparing whole keys compares field by field.
// A custom sorter builds its key its own way: grouping its rows by other
// fields could order them differently from one sort by its whole key.
func StandardSort(s query.Sort) bool {
	if _, isField := s.(*query.SortField); isField {
		return true
	}
	_, standard := sortLeaves(s)
	return standard
}

// sortLeaves is a query.Sorts as a flat list, the elements of the lists
// nested in it in their place; a list with no list inside is returned as it
// is. standard says s is a list and every leaf is a query.SortField or a
// TextScoreSort.
func sortLeaves(s query.Sort) (leaves []query.Sort, standard bool) {
	list, isList := s.(query.Sorts)
	if !isList {
		return nil, false
	}
	leaves = list
	for _, e := range list {
		if _, nested := e.(query.Sorts); nested {
			leaves = appendSortLeaves(make([]query.Sort, 0, len(list)+2), list)
			break
		}
	}
	for _, l := range leaves {
		switch l.(type) {
		case *query.SortField, query.TextScoreSort, *query.TextScoreSort:
		default:
			return leaves, false
		}
	}
	return leaves, true
}

func appendSortLeaves(dst []query.Sort, list query.Sorts) []query.Sort {
	for _, e := range list {
		if nested, isList := e.(query.Sorts); isList {
			dst = appendSortLeaves(dst, nested)
		} else {
			dst = append(dst, e)
		}
	}
	return dst
}

// growArena ensures the arena has at least need bytes of free capacity,
// growing in tiered steps to avoid frequent small reallocations
// and excessive doubling at large sizes.
func (it *SortIter) growArena(need int) {
	if cap(it.arena)-len(it.arena) >= need {
		return
	}
	grow := 100 << 10 // 100KB
	switch c := cap(it.arena); {
	case c < 1<<10:
		grow = 1 << 10 // 1KB
	case c < 10<<10:
		grow = 10 << 10 // 10KB
	}
	if grow < need {
		grow = need
	}
	it.arena = slices.Grow(it.arena, grow)
}

// appendSortKey appends the row's sort key for doc (pre-parsed upstream
// document, may be nil) to dst. With no pre-parsed document it prefers the
// RawSort fast path over raw (the decoded document bytes): the sort fields'
// fragments are seeked and encoded without parsing the rest of the document —
// the full parse just to read the sort fields dominated the unindexed-sort
// profile. When the raw path cannot handle the document (array container on a
// sort path) it parses raw — the already-decoded bytes, so the s2 decode is
// not repeated — and takes the exact old path.
func (it *SortIter) appendSortKey(dst []byte, doc *anyenc.Value, raw []byte) ([]byte, error) {
	if doc == nil {
		if raw != nil && it.rawSorter != nil {
			if k, handled := it.rawSorter.AppendKeyRaw(dst, raw, it.Buf); handled {
				it.rawFallbacks = 0
				return k, nil
			}
			it.rawFallbacks++
			if it.rawFallbacks >= sortRawFallbackMax {
				it.rawSorter = nil
			}
		}
		var perr error
		if doc, perr = it.parseRow(raw); perr != nil {
			return dst, perr
		}
	}
	return it.keySorter.AppendKey(dst, doc), nil
}

// parseRow parses the row rowDoc left unparsed: raw, its decoded bytes, or
// the fetched bytes in Buf.
func (it *SortIter) parseRow(raw []byte) (*anyenc.Value, error) {
	src := it.Buf.DocBuf
	if raw != nil {
		src = raw
	}
	return it.Buf.Parser.ParseOwned(src)
}

// rowDoc returns the document of the row the source just yielded: doc when
// a stage upstream parsed it, else raw, its decoded bytes, when the scan
// handed them over or the raw sort path wants them, else neither, the
// fetched bytes left in Buf. gone says the row's document no longer exists.
func (it *SortIter) rowDoc(docId []byte) (doc *anyenc.Value, raw []byte, gone bool, err error) {
	// Prefer already-parsed doc from upstream (FullScanIter/FetchIter/FilterIter)
	if doc = it.Plan.DocParsed; doc != nil {
		return doc, nil, false, nil
	}
	// Decoded bytes handed over by a RawForSort FullScanIter: the scan
	// cursor already read the row, so no point lookup is needed.
	if it.Plan.DocRaw != nil {
		raw = it.Plan.DocRaw
		it.Plan.DocRaw = nil
		return nil, raw, false, nil
	}
	// Cursor-free point lookup: avoids Cursor allocation
	it.Buf.DocBuf, err = it.Data.AppendValue(docId, it.Buf.DocBuf[:0])
	if err != nil {
		if err == btree.ErrKeyNotFound {
			return nil, nil, true, nil // doc gone since the index entry
		}
		return nil, nil, false, err
	}
	if it.rawSorter != nil {
		if d, derr := it.Buf.Parser.DecodedDoc(it.Buf.DocBuf); derr == nil {
			raw = d
		}
	}
	return nil, raw, false, nil
}

// packDocMK is the docId length + multiKey flag as sortEntry.docMK packs
// them. A docId is a b-tree key and far below 2 GiB, so the flag bit is free.
func packDocMK(docId []byte, multiKey bool) uint32 {
	docMK := uint32(len(docId))
	if multiKey {
		docMK |= sortEntryMultiKey
	}
	return docMK
}

func (it *SortIter) cmpEntry(a, b sortEntry) int {
	ak := it.arena[a.off : a.off+a.keyLen]
	bk := it.arena[b.off : b.off+b.keyLen]
	return bytes.Compare(ak, bk)
}

// collectAndSort reads the whole source and sorts what it keeps.
func (it *SortIter) collectAndSort() error {
	for {
		_, docId, mk, err := it.Source.Next()
		if err != nil {
			return err
		}
		if docId == nil {
			break
		}
		// The common rows stay in the loop, without a call: a document the
		// stage upstream parsed or handed over raw (rowDoc's first cases),
		// and a row that loses against a full heap (admit's last).
		doc := it.Plan.DocParsed
		var raw []byte
		if doc == nil {
			if it.Plan.DocRaw != nil {
				raw = it.Plan.DocRaw
				it.Plan.DocRaw = nil
			} else {
				var gone bool
				if doc, raw, gone, err = it.rowDoc(docId); err != nil {
					return err
				}
				if gone {
					continue
				}
			}
		}
		base := len(it.arena)
		it.growArena(256)
		if it.arena, err = it.appendSortKey(it.arena, doc, raw); err != nil {
			return err
		}
		it.arena = append(it.arena, docId...)
		wins := false
		if it.TopK > 0 && len(it.entries) >= it.TopK {
			root := it.entries[0]
			if bytes.Compare(it.arena[base:], it.arena[root.off:root.off+root.keyLen]) >= 0 {
				it.arena = it.arena[:base]
				continue
			}
			wins = true
		}
		if err = it.admit(base, packDocMK(docId, mk), it.TopK, wins); err != nil {
			return err
		}
	}

	slices.SortFunc(it.entries, it.cmpEntry)
	return nil
}

// collectGroup reads the source up to the first row whose leading
// GroupFields fields differ from the group's and sorts the group, kept to
// the rows TopK still has room for. The row that ends the group is the next
// group's first: its key is packed into pending at once, before any row of
// this group is yielded (see SortIter).
func (it *SortIter) collectGroup() error {
	it.arena, it.entries = it.arena[:0], it.entries[:0]
	it.idx, it.liveBytes = 0, 0
	keep := 0
	if it.TopK > 0 {
		keep = it.TopK - it.emitted
	}
	open := it.hasPending
	if open {
		it.hasPending = false
		it.arena = append(it.arena, it.pending...)
		if err := it.admit(0, it.pendingDocMK, keep, false); err != nil {
			return err
		}
		if keep > 0 && len(it.entries) >= keep {
			it.Stop.Arm()
		}
	}
	for {
		_, docId, mk, err := it.Source.Next()
		if err != nil {
			return err
		}
		if docId == nil {
			it.sourceDone = true
			break
		}
		doc, raw, gone, err := it.rowDoc(docId)
		if err != nil {
			return err
		}
		if gone {
			continue
		}
		if doc == nil {
			if doc, err = it.parseRow(raw); err != nil {
				return err
			}
		}
		// A row of a multikey entry tells nothing of the groups (see
		// SortIter): its leading fields are not compared.
		if !mk && !it.Stop.Multi() {
			it.rowKey = it.prefixSorter.AppendKey(it.rowKey[:0], doc)
			if open && !bytes.Equal(it.rowKey, it.groupKey) {
				if keep > 0 && len(it.entries) >= keep {
					// This group fills TopK: no later row is yielded.
					it.sourceDone = true
					break
				}
				// Not held to the arena limit here: this group's rows are
				// yielded first, and the row meets the limit when it opens
				// its own group (admit).
				it.pending = it.keySorter.AppendKey(it.pending[:0], doc)
				it.pending = append(it.pending, docId...)
				it.pendingDocMK = packDocMK(docId, mk)
				it.hasPending = true
				it.groupKey, it.rowKey = it.rowKey, it.groupKey
				break
			}
			if !open {
				open = true
				it.groupKey, it.rowKey = it.rowKey, it.groupKey
			}
		}
		base := len(it.arena)
		it.growArena(256)
		it.arena = it.keySorter.AppendKey(it.arena, doc)
		it.arena = append(it.arena, docId...)
		if err = it.admit(base, packDocMK(docId, mk), keep, false); err != nil {
			return err
		}
		// The row just admitted is the one the source scan yielded last:
		// with the heap full, its group is the last one read.
		if keep > 0 && len(it.entries) >= keep {
			it.Stop.Arm()
		}
	}

	// An index scan polls its context where it leaves a page, and a group
	// read without leaving one meets no poll there: the sort polls once per
	// group, so a context that ended while a short group was read ends the
	// read all the same.
	if it.Data != nil && it.Data.Ctx != nil {
		if err := it.Data.Ctx.Err(); err != nil {
			return err
		}
	}
	if len(it.entries) > 1 {
		slices.SortFunc(it.entries, it.cmpEntry)
	}
	return nil
}

// admit decides whether the candidate at the arena's tail, arena[base:] (a
// row's packed key + docId), is kept. keep <= 0 keeps every row; keep > 0
// keeps the smallest keep rows in a max-heap.
//
// The candidate is built at the arena TAIL (in spare capacity) WITHOUT being
// committed, so membership is decided before its bytes are kept. A "loser"
// row truncates the tail back and keeps no entry, though a loser longer than
// the spare capacity grows the arena's backing array, and that capacity stays
// until the arena is released. SQLite's pushOntoSorter also keeps no record
// of a row that would not stay among LIMIT+OFFSET records
// (select.c:833-846). When the loop's order satisfies no prefix of the ORDER
// BY (nOBSat==0), it compares the row's key registers with the largest kept
// entry before it builds a record at all (OP_IdxLE at select.c:852,
// makeSorterRecord at :857-858); when it satisfies a prefix, the record is
// built first (:789-797). The candidate's offset and length are native ints
// until it is kept: a loser past sortArenaLimit is no error. wins says the
// caller has compared the candidate with a full heap's root, and it is smaller.
func (it *SortIter) admit(base int, docMK uint32, keep int, wins bool) (err error) {
	candLen := len(it.arena) - base
	candKey := it.arena[base:] // view of the candidate at the tail

	switch {
	case keep <= 0:
		// Full sort: materialize every row.
		if !fitsSortArena(len(it.arena)) {
			return errSortTooLarge
		}
		it.entries = append(it.entries, sortEntry{off: uint32(base), keyLen: uint32(candLen), docMK: docMK})
	case len(it.entries) < keep:
		// Heap not yet full: admit unconditionally, keeping the tail bytes.
		// Nothing has been evicted yet, so the arena holds only live
		// entries: past the limit, the kept rows do not fit.
		if !fitsSortArena(len(it.arena)) {
			return errSortTooLarge
		}
		it.entries = append(it.entries, sortEntry{off: uint32(base), keyLen: uint32(candLen), docMK: docMK})
		it.liveBytes += candLen
		it.heapUp(len(it.entries) - 1)
	case wins || bytes.Compare(candKey, it.arena[it.entries[0].off:it.entries[0].off+it.entries[0].keyLen]) < 0:
		// Candidate is smaller than the current heap max (the root): the root
		// loses. If the root's vacated slot is exactly the candidate's size,
		// overwrite it in place and drop the tail copy (reuse, no growth);
		// the slot cannot overlap any live entry, so surviving entries stay
		// byte-exact. Otherwise keep the candidate at the tail and let the
		// root's bytes become dead, reclaimed by the next compaction. We
		// deliberately do NOT memmove-compact the arena on every eviction —
		// that would be O(N*K) copy churn.
		root := it.entries[0]
		it.liveBytes += candLen - int(root.keyLen)
		var off int
		switch {
		case int(root.keyLen) == candLen:
			copy(it.arena[root.off:int(root.off)+candLen], candKey)
			it.arena = it.arena[:base] // uncommit tail; reuse root's slot
			off = int(root.off)
		case fitsSortArena(len(it.arena)):
			off = base
		default:
			// The tail is past the limit: pack the live entries, the
			// root's bytes now dead, and move the candidate after them.
			if off, err = it.admitAfterCompact(base, candLen); err != nil {
				return err
			}
		}
		it.entries[0] = sortEntry{off: uint32(off), keyLen: uint32(candLen), docMK: docMK}
		it.heapDown(0)
		it.maybeCompact()
	default:
		// Loser: never materialized — discard the tail bytes.
		it.arena = it.arena[:base]
	}
	return nil
}

// maybeCompact rebuilds the arena from the live heap entries when fragmentation
// (freed-but-unreused bytes) grows beyond live data, guaranteeing the arena
// high-water mark stays O(K * keylen) even for adversarial key-length streams
// (e.g. strictly decreasing keys of all-distinct lengths, where exact-size
// reuse never hits). Compaction is O(K log K) and can only run after at least
// liveBytes worth of appends have accumulated, so the amortized cost is O(1)
// per row; it does NOT run per eviction.
//
// In-place safety: we visit live entries in ascending arena-offset order and
// pack them toward offset 0. For the i-th entry in that order, the destination
// dst (the sum of the lengths of all earlier entries) satisfies dst <= off,
// because those earlier entries occupy disjoint regions that all lie below off.
// Thus each copy moves bytes to a position at or before their source, and
// destinations are strictly increasing and disjoint — so no entry's source is
// clobbered before it is copied. it.entries stays in heap order; only each
// entry's .off field is rewritten, so the heap invariant is preserved.
func (it *SortIter) maybeCompact() {
	if sortNeedsCompact(len(it.arena), it.liveBytes) {
		it.compact()
	}
}

// sortNeedsCompact reports whether an arena of arenaLen bytes holding
// liveBytes of live entries has more dead bytes than live ones, and enough of
// them to be worth a pass. Written without liveBytes*2, which overflows a
// 32-bit int from 1 GiB of live keys on.
func sortNeedsCompact(arenaLen, liveBytes int) bool {
	const minWaste = 64 << 10 // don't bother compacting tiny arenas
	waste := arenaLen - liveBytes
	return waste > liveBytes && waste >= minWaste
}

// compact packs the live entries toward offset 0 (see maybeCompact) and
// returns the packed length; the arena is cut to it.
func (it *SortIter) compact() int {
	it.order = it.order[:0]
	for i := range it.entries {
		it.order = append(it.order, i)
	}
	slices.SortFunc(it.order, func(a, b int) int {
		return cmp.Compare(it.entries[a].off, it.entries[b].off)
	})
	dst := uint32(0)
	for _, i := range it.order {
		e := &it.entries[i]
		copy(it.arena[dst:dst+e.keyLen], it.arena[e.off:e.off+e.keyLen])
		e.off = dst
		dst += e.keyLen
	}
	it.arena = it.arena[:dst]
	return int(dst)
}

// admitAfterCompact keeps the candidate built at arena[base:base+candLen]
// when the arena's tail is past sortArenaLimit: it packs the live entries,
// with the evicted root (entries[0], about to be overwritten) counted as
// dead, and moves the candidate after them. Every live entry lies below base,
// so packing never reaches the candidate's bytes. Returns the candidate's
// new offset, or errSortTooLarge when the kept rows do not fit even packed.
func (it *SortIter) admitAfterCompact(base, candLen int) (int, error) {
	cand := it.arena[base : base+candLen]
	it.entries[0].keyLen = 0 // the evicted root's bytes are dead
	dst := it.compact()
	if !fitsSortArena(dst + candLen) {
		return 0, errSortTooLarge
	}
	it.arena = append(it.arena, cand...) // within capacity; copy handles the overlap
	return dst, nil
}

// heapUp restores the max-heap property by moving entries[i] up.
func (it *SortIter) heapUp(i int) {
	for i > 0 {
		p := (i - 1) / 2
		if it.heapLess(p, i) {
			it.entries[p], it.entries[i] = it.entries[i], it.entries[p]
			i = p
		} else {
			break
		}
	}
}

// heapDown restores the max-heap property by moving entries[i] down.
func (it *SortIter) heapDown(i int) {
	n := len(it.entries)
	for {
		largest := i
		l, r := 2*i+1, 2*i+2
		if l < n && it.heapLess(largest, l) {
			largest = l
		}
		if r < n && it.heapLess(largest, r) {
			largest = r
		}
		if largest == i {
			break
		}
		it.entries[i], it.entries[largest] = it.entries[largest], it.entries[i]
		i = largest
	}
}

// heapLess returns true if entries[i] < entries[j] (for max-heap, parent should be largest).
func (it *SortIter) heapLess(i, j int) bool {
	a, b := it.entries[i], it.entries[j]
	ak := it.arena[a.off : a.off+a.keyLen]
	bk := it.arena[b.off : b.off+b.keyLen]
	return bytes.Compare(ak, bk) < 0
}

// release drops the arena and the entries: after an error, at the end of a
// grouped sort, or once the iterator is closed, nothing reads them, and a
// caller that keeps the closed iterator must not keep a sort's memory alive
// with it. A grouped sort reads no more of its source either: Next reports
// the end from then on, as a whole sort does.
func (it *SortIter) release() {
	it.arena, it.entries, it.order = nil, nil, nil
	it.liveBytes, it.idx = 0, 0
	it.groupKey, it.rowKey, it.pending, it.hasPending = nil, nil, nil, false
	it.sourceDone = true
}

// Close closes the source iterator and releases the sort's memory.
func (it *SortIter) Close() {
	if it.Source != nil {
		it.Source.Close()
	}
	it.release()
}

func (it *SortIter) String() string {
	switch {
	case it.GroupFields > 0 && it.TopK > 0:
		return fmt.Sprintf("%s -> TopK(%d,group)", it.Source, it.TopK)
	case it.GroupFields > 0:
		return fmt.Sprintf("%s -> Sort(group)", it.Source)
	case it.TopK > 0:
		return fmt.Sprintf("%s -> TopK(%d)", it.Source, it.TopK)
	}
	return fmt.Sprintf("%s -> Sort", it.Source)
}
