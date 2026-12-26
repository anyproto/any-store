package btree

// B-tree implementation modeled after SQLite's btree.c.
// Uses index-style B-tree where both keys and values are stored as byte slices.
// Keys are sorted in byte order. Each cell stores: key-length | key | value-length | value.

import (
	"bytes"
	"context"
	"encoding/binary"
	"slices"
	"sync/atomic"
)

// debugOverflowReadErrors is a test-only toggle retained as a stricter-debug
// aid. collectLeafCells propagates overflow read/parse errors directly (instead
// of silently ignoring them), so this flag no longer gates a panic there; real
// error propagation supersedes it. Set via atomic for test use only.
var debugOverflowReadErrors atomic.Int32

// SetDebugOverflowReadErrors enables or disables the test-only debug toggle.
// collectLeafCells surfaces overflow read errors directly, so this is a no-op
// for production behavior; kept for test compatibility.
func SetDebugOverflowReadErrors(enabled bool) {
	if enabled {
		debugOverflowReadErrors.Store(1)
	} else {
		debugOverflowReadErrors.Store(0)
	}
}

// Events reported by searchLeafOverflowProbe (test-only).
const (
	// searchProbePrefixShortCircuit is reported when the on-page local key
	// prefix alone decides the ordering for an overflow cell, so the full
	// overflow key is NOT read (the intended optimization win).
	searchProbePrefixShortCircuit = iota
	// searchProbeFullKeyRead is reported when the prefix compares equal on
	// cmpLen and the search therefore falls through to a full leafFullKey
	// read instead of making a truncated decision.
	searchProbeFullKeyRead
)

// searchLeafOverflowProbe is a test-only hook for searchLeafWithOverflow's
// overflow-key prefix shortcut. It is nil in production (the only cost is a
// nil-check, and only on the overflow-key branch). Tests set it to pin the
// by-design invariant documented at
// docs/btree/NOTES.md#old-drift-binsearch-rawbytes-prefix-no-overflow-cache:
// a truncated prefix decision (prefixCmp != 0) may short-circuit, but whenever
// the prefix compares EQUAL on cmpLen the code MUST fall through to a full key
// read so no decision is made on truncated bytes.
var searchLeafOverflowProbe func(event int)

// pathEntry is an interior page on the way down to a leaf and the slot the
// descent took: SQLite's apPage[i] and aiIdx[i] (btreeInt.h:553-556). A slot is
// the index of a cell, for its left child, or the cell count, for the right
// child. The page stays pinned, as the cursor's do in C, until the insert or the
// delete is done: whatever would allocate or free it meanwhile finds it in use.
type pathEntry struct {
	pg  *page
	idx int
}

// btree represents a single B-tree (one namespace).
type btree struct {
	pager       *pager
	cache       *pcache // per-reader private page cache (nil for writers)
	rootPage    uint32
	walMaxFrame uint32 // WAL snapshot for this operation (0 = use pager default)
	writable    bool   // true if this btree is used by a write transaction
}

// getPage returns a page using this btree's walMaxFrame for snapshot isolation.
func (bt *btree) getPage(pgno uint32) (*page, error) {
	if bt.writable {
		// Use pager.getPage which uses wal.nFrame (not the frozen
		// bt.walMaxFrame) so the writer sees its own spilled pages.
		return bt.pager.getPage(pgno)
	}
	// Reader: use private cache for snapshot isolation. Falls back to
	// uncached reads when bt.cache is nil.
	return bt.pager.getPageReader(pgno, bt.walMaxFrame, bt.cache)
}

// descendChild fetches a child page reached from an interior cell during
// cursor descent, after rejecting an out-of-range pgno as corruption.
// ~ C's getAndInitPage upfront guard `if( pgno>btreePagecount(pBt) ) return
// SQLITE_CORRUPT_BKPT` (btree.c:2386-2389), the getter used for every
// interior->child step in moveToChild / the inlined seek (btree.c:5457,6234).
// The pager getters keep zero-filling above-bound pages (drift-4); this guard
// lives at the descent call site so a wild or freed child pointer fails fast
// with ErrCorrupt instead of descending into a fabricated zero page. The bound
// is the snapshot page count: the writer's live p.dbSize (cache==nil) or the
// reader cache's frozen snapshot bound, exactly as readerDbSizeBound resolves.
//
// It additionally rejects a descended INTERIOR child with cellCount<1, mirroring
// moveToChild's `pPage->nCell<1 -> SQLITE_CORRUPT_PGNO` guard (btree.c:5459-5464,
// inlined at btree.c:6235-6240). On a valid any-store tree this is unreachable —
// balance never leaves a zero-cell non-root interior, and the one legal 0-cell
// interior is page 1 as root (its last child had less than 100 bytes free when
// it was balanced, btree.c:8942), which callers route via rightChild before
// descending — so this is pure corruption-hardening (see the drift-11 invariant
// test, docs/btree/NOTES.md#drift-11-movetochild-child-page-ncell-greater-than-equal-one-descent-).
// Without it, searchInterior on a corrupt n==0 interior would dereference the
// cleared first cell-pointer slot as a bogus child pgno instead of routing to
// rightChild; failing fast here yields ErrCorrupt instead of a wild descent.
func (bt *btree) descendChild(childPgno uint32) (*page, error) {
	if childPgno == 0 || childPgno > bt.pager.readerDbSizeBound(bt.cache) {
		return nil, ErrCorrupt
	}
	pg, err := bt.getPage(childPgno)
	if err != nil {
		return nil, err
	}
	if pg.header.isInterior() && pg.header.cellCount < 1 {
		bt.pager.releasePage(pg)
		return nil, ErrCorrupt
	}
	return pg, nil
}

// usablePageSize returns the usable page size, accounting for reserved space.
func (bt *btree) usablePageSize() int {
	return bt.pager.usableSize()
}

// leafLimits returns the local-payload rule of this file's leaf cells.
func (bt *btree) leafLimits() payloadLimits {
	return bt.pager.leafLimits()
}

// cellData represents a parsed cell from a B-tree page.
// DRIFT: one kind of tree for documents and indexes: blob keys, a value on the leaf, index page types. See docs/btree/NOTES.md#old-drift-index-only-btrees-no-intkey-table
type cellData struct {
	key        []byte
	value      []byte
	leftChild  uint32 // only for interior pages
	overflowPg uint32 // overflow page number (0 = no overflow)
	rawCell    []byte // raw on-page cell bytes for passthrough during splits
}

// parseLeafCell parses a leaf cell at the given offset in page data.
// Leaf cell format (v5): [varint(keyLen)] [varint(valLen)] [key||value] [4-byte overflow?]
// When usableSize is 0 (via this wrapper), overflow detection is skipped.
func parseLeafCell(data []byte, offset int) (cellData, int, error) {
	return parseLeafCellWithSize(data, offset, payloadLimits{})
}

// parseLeafCellWithSize is like parseLeafCell but uses usableSize to detect overflow.
// If usableSize is 0, overflow detection is skipped.
//
// IMPORTANT: For overflow cells, c.key and c.value are the LOCAL portions only.
// c.key may be a prefix (not the full key). Callers needing the full key must
// check c.overflowPg != 0 and use leafFullKey.
// DRIFT: leaf cell-size computation omits SQLite's `if nSize<4 nSize=4` clamp See docs/btree/NOTES.md#drift-26-leaf-cell-size-missing-four-byte-minimum-clamp
// DRIFT: a cell whose key and value lengths sum over maxPayloadAlloc (1 GiB) is ErrCorrupt (payloadFits); SQLite's cell parsers cap no payload length. See docs/btree/NOTES.md#old-drift-corruption-fixed-1gb-payload-cap-vs-npage-validation
func parseLeafCellWithSize(data []byte, offset int, lim payloadLimits) (cellData, int, error) {
	var c cellData
	pos := offset
	dataLen := len(data)

	if pos >= dataLen {
		return c, 0, ErrCorrupt
	}

	// Read keyLen varint
	keyLen, n, err := getVarintSafe(data[pos:])
	if err != nil {
		return c, 0, ErrCorrupt
	}
	pos += n

	if pos >= dataLen {
		return c, 0, ErrCorrupt
	}

	// Read valLen varint (immediately after keyLen in new format)
	valLen, n, err := getVarintSafe(data[pos:])
	if err != nil {
		return c, 0, ErrCorrupt
	}
	pos += n

	if !payloadFits(keyLen, valLen) {
		return c, 0, ErrCorrupt
	}
	totalPayload := int(keyLen) + int(valLen)
	maxLocal := 0
	if lim.usable > 0 {
		maxLocal = lim.maxLocal
	}

	if lim.usable > 0 && totalPayload > maxLocal {
		// Overflow cell: payload is (key||value) contiguous blob,
		// only nLocal bytes stored on-page.
		nLocal := localPayloadSize(totalPayload, lim)
		if pos+nLocal+4 > dataLen {
			return c, 0, ErrCorrupt
		}
		// Distribute local bytes between key and value
		localKeyBytes := min(nLocal, int(keyLen))
		localValBytes := nLocal - localKeyBytes
		c.key = data[pos : pos+localKeyBytes]
		pos += localKeyBytes
		if localValBytes > 0 {
			c.value = data[pos : pos+localValBytes]
			pos += localValBytes
		}
		c.overflowPg = binary.BigEndian.Uint32(data[pos : pos+4])
		pos += 4
		// The payload does not fit the page, so a chain must follow. Page 0
		// is no page: callers tell an overflowing cell by overflowPg != 0,
		// and would hand back the local part as if it were the whole.
		// accessPayload reports the same state when the chain ends with
		// payload left to read (btree.c:5309-5311).
		if c.overflowPg == 0 {
			return c, 0, ErrCorrupt
		}
	} else {
		if int(keyLen) < 0 || pos+int(keyLen) > dataLen {
			return c, 0, ErrCorrupt
		}
		c.key = data[pos : pos+int(keyLen)]
		pos += int(keyLen)
		if int(valLen) < 0 || pos+int(valLen) > dataLen {
			return c, 0, ErrCorrupt
		}
		c.value = data[pos : pos+int(valLen)]
		pos += int(valLen)
	}

	return c, pos - offset, nil
}

// parseInteriorCell parses an interior cell at the given offset.
// Interior cell format: 4-byte left child | varint(keyLen) | key_local | [4-byte overflow pgno]
// When keyLen exceeds maxLocal, only localPayloadSize bytes of key are stored
// in-page and the rest is on overflow pages (matching SQLite's index btree interior cells).
// If usableSize is 0, overflow detection is skipped.
// keyLen is validated against maxPayloadAlloc (mirroring parseLeafCellWithSize and
// C's btreeParseCellPtrIndex u32 nPayload truncation) to reject oversized/negative lengths.
func parseInteriorCell(data []byte, offset int, usableSize ...int) (cellData, int, error) {
	var c cellData
	pos := offset
	dataLen := len(data)

	if pos+4 > dataLen {
		return c, 0, ErrCorrupt
	}
	c.leftChild = binary.BigEndian.Uint32(data[pos : pos+4])
	pos += 4

	if pos >= dataLen {
		return c, 0, ErrCorrupt
	}
	keyLen, n, err := getVarintSafe(data[pos:])
	if err != nil {
		return c, 0, ErrCorrupt
	}
	pos += n

	if !payloadFits(keyLen, 0) {
		return c, 0, ErrCorrupt
	}

	us := 0
	if len(usableSize) > 0 {
		us = usableSize[0]
	}

	if us > 0 && int(keyLen) > maxLocalPayload(us) {
		localSize := interiorLocalPayloadSize(int(keyLen), us)
		if pos+localSize+4 > dataLen {
			return c, 0, ErrCorrupt
		}
		c.key = data[pos : pos+localSize]
		pos += localSize
		c.overflowPg = binary.BigEndian.Uint32(data[pos : pos+4])
		pos += 4
	} else {
		if int(keyLen) < 0 || pos+int(keyLen) > dataLen {
			return c, 0, ErrCorrupt
		}
		c.key = data[pos : pos+int(keyLen)]
		pos += int(keyLen)
	}

	return c, pos - offset, nil
}

// leafCellSize returns the serialized size of a leaf cell (no overflow).
// Format: [varint(keyLen)] [varint(valLen)] [key] [value]
// DRIFT: leaf cell-size computation omits SQLite's `if nSize<4 nSize=4` clamp See docs/btree/NOTES.md#drift-26-leaf-cell-size-missing-four-byte-minimum-clamp
func leafCellSize(key, value []byte) int {
	return varintSize(uint64(len(key))) + varintSize(uint64(len(value))) + len(key) + len(value)
}

// leafCellSizeWithOverflow returns the in-page size of a leaf cell, accounting for overflow.
// The payload (key||value) is treated as a single blob for overflow purposes.
// DRIFT: leaf cell-size computation omits SQLite's `if nSize<4 nSize=4` clamp See docs/btree/NOTES.md#drift-26-leaf-cell-size-missing-four-byte-minimum-clamp
func leafCellSizeWithOverflow(key, value []byte, lim payloadLimits) int {
	totalPayload := len(key) + len(value)
	hdr := varintSize(uint64(len(key))) + varintSize(uint64(len(value)))
	maxLocal := lim.maxLocal
	if totalPayload > maxLocal {
		nLocal := localPayloadSize(totalPayload, lim)
		return hdr + nLocal + overflowPtrSize
	}
	return hdr + totalPayload
}

// leafCellSizeFromLengths returns the in-page size of a leaf cell from key/value lengths.
// Same as leafCellSizeWithOverflow but takes int lengths instead of byte slices.
// DRIFT: leaf cell-size computation omits SQLite's `if nSize<4 nSize=4` clamp See docs/btree/NOTES.md#drift-26-leaf-cell-size-missing-four-byte-minimum-clamp
func leafCellSizeFromLengths(keyLen, valLen int, lim payloadLimits) int {
	totalPayload := keyLen + valLen
	hdr := varintSize(uint64(keyLen)) + varintSize(uint64(valLen))
	maxLocal := lim.maxLocal
	if totalPayload > maxLocal {
		nLocal := localPayloadSize(totalPayload, lim)
		return hdr + nLocal + overflowPtrSize
	}
	return hdr + totalPayload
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

// writeLeafCell writes a leaf cell to buf and returns bytes written.
// DRIFT: Leaf cell uses 2 varints (keyLen,valLen) vs SQLite's 1 varint(nPayload) for key/value sema See docs/btree/NOTES.md#old-drift-leaf-cell-two-varint-keyvalue-format
func writeLeafCell(buf []byte, key, value []byte) int {
	pos := 0
	pos += putVarint(buf[pos:], uint64(len(key)))
	pos += putVarint(buf[pos:], uint64(len(value)))
	copy(buf[pos:], key)
	pos += len(key)
	copy(buf[pos:], value)
	pos += len(value)
	return pos
}

// writeLeafCellOverflow writes a leaf cell with overflow.
// nLocal is the number of bytes of (key||value) stored on-page.
// DRIFT: Leaf cell uses 2 varints (keyLen,valLen) vs SQLite's 1 varint(nPayload) for key/value sema See docs/btree/NOTES.md#old-drift-leaf-cell-two-varint-keyvalue-format
func writeLeafCellOverflow(buf []byte, key []byte, value []byte, nLocal int, overflowPgno uint32) int {
	pos := 0
	pos += putVarint(buf[pos:], uint64(len(key)))
	pos += putVarint(buf[pos:], uint64(len(value)))
	// Write first nLocal bytes of (key || value)
	localKeyBytes := min(nLocal, len(key))
	copy(buf[pos:], key[:localKeyBytes])
	pos += localKeyBytes
	localValBytes := nLocal - localKeyBytes
	if localValBytes > 0 {
		copy(buf[pos:], value[:localValBytes])
		pos += localValBytes
	}
	binary.BigEndian.PutUint32(buf[pos:], overflowPgno)
	pos += 4
	return pos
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

// writeInteriorCellOverflow writes an interior cell with overflow pointer.
// localKey is the portion of key stored in-page, fullKeyLen is the total key length.
func writeInteriorCellOverflow(buf []byte, leftChild uint32, fullKeyLen int, localKey []byte, overflowPgno uint32) int {
	binary.BigEndian.PutUint32(buf[0:4], leftChild)
	pos := 4
	pos += putVarint(buf[pos:], uint64(fullKeyLen))
	copy(buf[pos:], localKey)
	pos += len(localKey)
	binary.BigEndian.PutUint32(buf[pos:], overflowPgno)
	pos += 4
	return pos
}

// searchLeafPage does binary search on a leaf page, returns the cell index
// where key should be inserted. If found, returns (index, true, nil).
// Returns ErrCorrupt if the page data is malformed.
//
// This function does NOT support overflow keys (it reads the local key prefix).
// For pages that may have overflow keys, use bt.searchLeaf or
// searchLeafWithOverflow instead. For non-overflow cells (the common case),
// this is the fastest path.
// DRIFT: searchLeafPage lacks indexCellCompare's overflow-cell classification guard See docs/btree/NOTES.md#drift-28-searchleafpage-missing-overflow-cell-compare-guard
func searchLeafPage(pg *page, key []byte) (int, bool, error) {
	n := int(pg.header.cellCount)
	data := pg.data
	dataLen := len(data)
	cpOff := pg.cellPointerOffset()
	lo, hi := 0, n
	for lo < hi {
		mid := lo + (hi-lo)/2
		cpBase := cpOff + mid*2
		if cpBase+2 > dataLen {
			return 0, false, ErrCorrupt
		}
		off := int(binary.BigEndian.Uint16(data[cpBase:]))
		if off >= dataLen {
			return 0, false, ErrCorrupt
		}
		// New format: [varint(keyLen)] [varint(valLen)] [key||value...]
		// Fast path: 1-byte keyLen varint (< 128)
		var cellKey []byte
		b := data[off]
		if b < 0x80 {
			kl := int(b)
			// Skip valLen varint (1-byte fast path)
			valOff := off + 1
			if valOff >= dataLen {
				return 0, false, ErrCorrupt
			}
			if data[valOff] < 0x80 {
				// Both varints are 1-byte — common fast path
				keyStart := valOff + 1
				end := keyStart + kl
				if end > dataLen {
					return 0, false, ErrCorrupt
				}
				cellKey = data[keyStart:end]
			} else {
				// Multi-byte valLen varint
				_, vn, verr := getVarintSafe(data[valOff:])
				if verr != nil {
					return 0, false, ErrCorrupt
				}
				keyStart := valOff + vn
				end := keyStart + kl
				if end > dataLen {
					return 0, false, ErrCorrupt
				}
				cellKey = data[keyStart:end]
			}
		} else {
			keyLen, kn, err := getVarintSafe(data[off:])
			if err != nil {
				return 0, false, ErrCorrupt
			}
			pos := off + kn
			if pos >= dataLen {
				return 0, false, ErrCorrupt
			}
			_, vn, verr := getVarintSafe(data[pos:])
			if verr != nil {
				return 0, false, ErrCorrupt
			}
			keyStart := pos + vn
			end := keyStart + int(keyLen)
			if int(keyLen) < 0 || end > dataLen {
				return 0, false, ErrCorrupt
			}
			cellKey = data[keyStart:end]
		}
		cmp := bytes.Compare(cellKey, key)
		if cmp == 0 {
			return mid, true, nil
		}
		if cmp < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo, false, nil
}

// searchLeaf does binary search on a leaf page with overflow key support.
// Used by btree methods that need to search leaves where keys may overflow.
func (bt *btree) searchLeaf(pg *page, key []byte) (int, bool, error) {
	lim := bt.leafLimits()
	return searchLeafWithOverflow(pg, key, lim, bt.pager, bt.walMaxFrame, bt.cache)
}

// searchLeafWithOverflow is a standalone function for searching leaf pages
// with overflow key support. Used by ReadTx which doesn't have a btree struct.
// DRIFT: Search uses raw bytes.Compare + prefix-before-overflow-read and has no aOverflow page cach See docs/btree/NOTES.md#old-drift-binsearch-rawbytes-prefix-no-overflow-cache
func searchLeafWithOverflow(pg *page, key []byte, lim payloadLimits, p *pager, walMaxFrame uint32, cache *pcache) (int, bool, error) {
	n := int(pg.header.cellCount)
	data := pg.data
	dataLen := len(data)
	cpOff := pg.cellPointerOffset()
	maxLocal := lim.maxLocal
	lo, hi := 0, n
	for lo < hi {
		mid := lo + (hi-lo)/2
		cpBase := cpOff + mid*2
		if cpBase+2 > dataLen {
			return 0, false, ErrCorrupt
		}
		off := int(binary.BigEndian.Uint16(data[cpBase:]))
		if off >= dataLen {
			return 0, false, ErrCorrupt
		}

		// Read keyLen and valLen varints
		keyLen, kn, kerr := getVarintSafe(data[off:])
		if kerr != nil {
			return 0, false, ErrCorrupt
		}
		pos := off + kn
		if pos >= dataLen {
			return 0, false, ErrCorrupt
		}
		valLen, vn, verr := getVarintSafe(data[pos:])
		if verr != nil {
			return 0, false, ErrCorrupt
		}
		payloadStart := pos + vn

		// A probe reads the cell's key and nothing else, so only the key's
		// length is bounded here. The value's length, whatever it declares,
		// only places the key's local part, and is used without adding it
		// to the key's: a damaged length can wrap the sum. leafFullKey,
		// which rebuilds a spilled key for the compare, tests the same way
		// and holds only the key to the file size. SQLite's index probe sizes
		// what it reads from the key alone (btree.c:6159-6168). A match is
		// tested below.
		if keyLen > uint64(payloadLimit) {
			return 0, false, ErrCorrupt
		}
		var cellKey []byte
		if valLen <= uint64(maxLocal) && keyLen <= uint64(maxLocal)-valLen {
			// Fast path: no overflow, key fully on-page
			end := payloadStart + int(keyLen)
			if end > dataLen {
				return 0, false, ErrCorrupt
			}
			cellKey = data[payloadStart:end]
		} else {
			// Overflow cell — may need to read full key
			nLocal := spilledLocalSize(keyLen, valLen, lim)
			localKeyBytes := min(nLocal, int(keyLen))
			if localKeyBytes == int(keyLen) {
				// Key fits fully in local portion
				end := payloadStart + localKeyBytes
				if end > dataLen {
					return 0, false, ErrCorrupt
				}
				cellKey = data[payloadStart:end]
			} else {
				// Key overflows — compare prefix first for early exit
				if payloadStart+localKeyBytes > dataLen {
					return 0, false, ErrCorrupt
				}
				prefix := data[payloadStart : payloadStart+localKeyBytes]
				cmpLen := min(localKeyBytes, len(key))
				prefixCmp := bytes.Compare(prefix[:cmpLen], key[:cmpLen])
				if prefixCmp != 0 {
					// Prefix alone determines ordering
					if searchLeafOverflowProbe != nil {
						searchLeafOverflowProbe(searchProbePrefixShortCircuit)
					}
					if prefixCmp < 0 {
						lo = mid + 1
					} else {
						hi = mid
					}
					continue
				}
				// Need full key — read from overflow
				if searchLeafOverflowProbe != nil {
					searchLeafOverflowProbe(searchProbeFullKeyRead)
				}
				var fkerr error
				cellKey, fkerr = leafFullKey(data, off, lim, p, walMaxFrame, cache)
				if fkerr != nil {
					return 0, false, fkerr
				}
			}
		}

		cmp := bytes.Compare(cellKey, key)
		if cmp == 0 {
			// The cell found is the one a Get goes on to parse whole:
			// report it only if its key and value together are within the
			// record size limit, which that parse requires. The test is
			// the search's, so every exact match is held to it, Has and an
			// exact seek included. The value is not tested against the
			// file here; that runs where the value is read, so Has can
			// answer true for a record whose Get is ErrCorrupt by that
			// bound. SQLite's table seek skips a cell's payload size and
			// compares its rowid only (btree.c:5880-5886).
			if !payloadFits(keyLen, valLen) {
				return 0, false, ErrCorrupt
			}
			return mid, true, nil
		}
		if cmp < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo, false, nil
}

// interiorCellKey extracts the key from an interior cell at the given offset
// without allocating a cellData struct. Returns the key slice (pointing into
// the page buffer for non-overflow keys) and the left child page number.
// For keys that fit locally, the returned slice points into the page buffer.
// For overflow keys, this function cannot read the full key — use
// interiorCellFullKey instead.
func interiorCellKey(data []byte, offset int) (key []byte, leftChild uint32, err error) {
	dataLen := len(data)
	if offset+5 > dataLen {
		return nil, 0, ErrCorrupt
	}
	leftChild = binary.BigEndian.Uint32(data[offset : offset+4])
	// Fast path: 1-byte varint for key lengths < 128 (common case)
	b := data[offset+4]
	if b < 0x80 {
		keyStart := offset + 5
		keyEnd := keyStart + int(b)
		if keyEnd > dataLen {
			return nil, 0, ErrCorrupt
		}
		return data[keyStart:keyEnd], leftChild, nil
	}
	keyLen, n, verr := getVarintSafe(data[offset+4:])
	if verr != nil {
		return nil, 0, ErrCorrupt
	}
	keyStart := offset + 4 + n
	keyEnd := keyStart + int(keyLen)
	if int(keyLen) < 0 || keyEnd > dataLen {
		return nil, 0, ErrCorrupt
	}
	return data[keyStart:keyEnd], leftChild, nil
}

// interiorCellFullKey extracts the full key from an interior cell, reading
// overflow pages if necessary. Returns an allocated copy for overflow keys.
func (bt *btree) interiorCellFullKey(data []byte, offset int, usableSize int) (key []byte, leftChild uint32, err error) {
	dataLen := len(data)
	if offset+4 > dataLen {
		return nil, 0, ErrCorrupt
	}
	leftChild = binary.BigEndian.Uint32(data[offset : offset+4])
	key, err = interiorFullKey(data, offset, usableSize, bt.pager, bt.walMaxFrame, bt.cache)
	return key, leftChild, err
}

// searchInteriorPage is a package-level wrapper for backward compatibility
// with tests. It does not support overflow keys. Use bt.searchInterior instead.
func searchInteriorPage(pg *page, key []byte) (childPgno uint32, cellIdx int, err error) {
	n := int(pg.header.cellCount)
	// 0-cell interior: the whole tree lives under rightChild. Legal only on
	// page 1, which keeps its last child if that had no room for the 100-byte
	// file header when it was balanced (balanceNonroot, btree.c:8942); anywhere
	// else it is corruption. Mirrors moveToRoot (btree.c:5606-5613): `if( pRoot->pgno!=1 )
	// return SQLITE_CORRUPT_BKPT` then descend into rightChild.
	if n == 0 {
		if pg.pgno != 1 {
			return 0, 0, ErrCorrupt
		}
		return pg.header.rightChild, 0, nil
	}
	data := pg.data
	dataLen := len(data)
	cpOff := pg.cellPointerOffset()
	lo, hi := 0, n
	for lo < hi {
		mid := lo + (hi-lo)/2
		cpBase := cpOff + mid*2
		if cpBase+2 > dataLen {
			return 0, 0, ErrCorrupt
		}
		off := int(binary.BigEndian.Uint16(data[cpBase:]))
		cellKey, _, kerr := interiorCellKey(data, off)
		if kerr != nil {
			return 0, 0, kerr
		}
		cmp := bytes.Compare(cellKey, key)
		if cmp == 0 {
			lo = mid + 1
			break
		}
		if cmp < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo == 0 {
		if cpOff+2 > dataLen {
			return 0, 0, ErrCorrupt
		}
		off := int(binary.BigEndian.Uint16(data[cpOff:]))
		_, lc, kerr := interiorCellKey(data, off)
		if kerr != nil {
			return 0, 0, kerr
		}
		return lc, 0, nil
	}
	if lo < n {
		cpBase := cpOff + lo*2
		if cpBase+2 > dataLen {
			return 0, 0, ErrCorrupt
		}
		off := int(binary.BigEndian.Uint16(data[cpBase:]))
		_, lc, kerr := interiorCellKey(data, off)
		if kerr != nil {
			return 0, 0, kerr
		}
		return lc, lo, nil
	}
	return pg.header.rightChild, n, nil
}

// searchInteriorWithOverflow is a standalone function for searching interior pages
// with overflow key support. Used by ReadTx which doesn't have a btree struct.
func searchInteriorWithOverflow(pg *page, key []byte, usableSize int, p *pager, walMaxFrame uint32, cache *pcache) (childPgno uint32, cellIdx int, err error) {
	n := int(pg.header.cellCount)
	// 0-cell interior: page 1 only, descend rightChild (see searchInteriorPage).
	if n == 0 {
		if pg.pgno != 1 {
			return 0, 0, ErrCorrupt
		}
		return pg.header.rightChild, 0, nil
	}
	data := pg.data
	dataLen := len(data)
	cpOff := pg.cellPointerOffset()
	lo, hi := 0, n
	for lo < hi {
		mid := lo + (hi-lo)/2
		cpBase := cpOff + mid*2
		if cpBase+2 > dataLen {
			return 0, 0, ErrCorrupt
		}
		off := int(binary.BigEndian.Uint16(data[cpBase:]))
		cellKey, kerr := interiorFullKey(data, off, usableSize, p, walMaxFrame, cache)
		if kerr != nil {
			return 0, 0, kerr
		}
		cmp := bytes.Compare(cellKey, key)
		if cmp == 0 {
			lo = mid + 1
			break
		}
		if cmp < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo == 0 {
		if cpOff+2 > dataLen {
			return 0, 0, ErrCorrupt
		}
		off := int(binary.BigEndian.Uint16(data[cpOff:]))
		if off+4 > dataLen {
			return 0, 0, ErrCorrupt
		}
		lc := binary.BigEndian.Uint32(data[off : off+4])
		return lc, 0, nil
	}
	if lo < n {
		cpBase := cpOff + lo*2
		if cpBase+2 > dataLen {
			return 0, 0, ErrCorrupt
		}
		off := int(binary.BigEndian.Uint16(data[cpBase:]))
		if off+4 > dataLen {
			return 0, 0, ErrCorrupt
		}
		lc := binary.BigEndian.Uint32(data[off : off+4])
		return lc, lo, nil
	}
	return pg.header.rightChild, n, nil
}

// leafKeySpills reports whether leafFullKey reads the key of the leaf cell
// at offset from its overflow chain, through the pager. A cell header that
// does not parse reports true, so the caller takes the path that returns
// leafFullKey's error.
func leafKeySpills(data []byte, offset int, lim payloadLimits) bool {
	if offset >= len(data) {
		return true
	}
	keyLen, n, err := getVarintSafe(data[offset:])
	if err != nil || offset+n >= len(data) {
		return true
	}
	valLen, _, err := getVarintSafe(data[offset+n:])
	if err != nil || keyLen > uint64(payloadLimit) {
		return true
	}
	maxLocal := uint64(lim.maxLocal)
	if valLen <= maxLocal && keyLen <= maxLocal-valLen {
		return false
	}
	return spilledLocalSize(keyLen, valLen, lim) < int(keyLen)
}

// leafLocalKey returns the part of the key of the leaf cell at offset that
// the page holds, and the key's length. A key that spills keeps its first
// bytes in the cell: those are returned, and no overflow page is read. The
// key is bounded as leafFullKey bounds it.
// Matches sqlite3BtreePayloadFetch (btree.c:5428), which hands out the
// payload a cell keeps on its page and the amount of it, with
// sqlite3BtreePayloadSize (btree.c:4958) for the length.
func leafLocalKey(data []byte, offset int, lim payloadLimits) (local []byte, size int, err error) {
	dataLen := len(data)
	if offset >= dataLen {
		return nil, 0, ErrCorrupt
	}
	keyLen, n, err := getVarintSafe(data[offset:])
	if err != nil {
		return nil, 0, ErrCorrupt
	}
	pos := offset + n
	if pos >= dataLen {
		return nil, 0, ErrCorrupt
	}
	valLen, n, err := getVarintSafe(data[pos:])
	if err != nil || keyLen > uint64(payloadLimit) {
		return nil, 0, ErrCorrupt
	}
	pos += n
	onPage := int(keyLen)
	if maxLocal := uint64(lim.maxLocal); valLen > maxLocal || keyLen > maxLocal-valLen {
		if nLocal := spilledLocalSize(keyLen, valLen, lim); nLocal < onPage {
			// The key spills: its cell ends in the overflow pointer, as
			// leafFullKey requires of it.
			if pos+nLocal+overflowPtrSize > dataLen {
				return nil, 0, ErrCorrupt
			}
			onPage = nLocal
		}
	}
	if pos+onPage > dataLen {
		return nil, 0, ErrCorrupt
	}
	return data[pos : pos+onPage], int(keyLen), nil
}

// leafFullKey reads the full key from a leaf cell, reading overflow pages
// if the key spills. Returns a slice into data whenever the key is wholly
// local, including cells whose value alone spills, and an allocated copy
// only when the key itself spills.
// Matches SQLite's accessPayload() slow path in sqlite3BtreeIndexMoveto().
func leafFullKey(data []byte, offset int, lim payloadLimits, p *pager, walMaxFrame uint32, cache *pcache) ([]byte, error) {
	dataLen := len(data)
	if offset >= dataLen {
		return nil, ErrCorrupt
	}
	keyLen, n, err := getVarintSafe(data[offset:])
	if err != nil {
		return nil, ErrCorrupt
	}
	pos := offset + n
	if pos >= dataLen {
		return nil, ErrCorrupt
	}
	valLen, n, err := getVarintSafe(data[pos:])
	if err != nil {
		return nil, ErrCorrupt
	}
	pos += n

	// The key is what this reads, so the key is what is bounded: its length
	// here, as searchLeafWithOverflow tests it, and its bytes against the
	// file below. The value's length, whatever it declares, only places the
	// local part, and is not added to the key's (spilledLocalSize): its
	// bounds are tested where a value is read. SQLite's index probe sizes
	// the key it rebuilds the same way (btree.c:6159-6168), and
	// sqlite3VdbeMemFromBtree tests the range it reads (vdbemem.c:1428).
	if keyLen > uint64(payloadLimit) {
		return nil, ErrCorrupt
	}

	maxLocal := uint64(lim.maxLocal)
	if valLen <= maxLocal && keyLen <= maxLocal-valLen {
		// No overflow: key is fully on-page
		if pos+int(keyLen) > dataLen {
			return nil, ErrCorrupt
		}
		return data[pos : pos+int(keyLen)], nil
	}

	// Overflow cell
	nLocal := spilledLocalSize(keyLen, valLen, lim)
	localKeyBytes := min(nLocal, int(keyLen))

	if localKeyBytes == int(keyLen) {
		// Key fits fully in local portion (only value overflows)
		if pos+localKeyBytes > dataLen {
			return nil, ErrCorrupt
		}
		return data[pos : pos+localKeyBytes], nil
	}

	// Key overflows: allocate and reconstruct
	if pos+nLocal+4 > dataLen || !payloadInFile(p, cache, int(keyLen)) {
		return nil, ErrCorrupt
	}
	// The first overflow pointer gets the chain readers' page test before
	// the key's buffers are allocated: a pointer they would refuse (0, 1,
	// or past the page count) fails here, not after an allocation sized by
	// the declared key. accessPayload tests each page against the page
	// count (btree.c:5227), and a chain that ends early is corrupt
	// (btree.c:5309-5311).
	overflowPg := binary.BigEndian.Uint32(data[pos+nLocal : pos+nLocal+4])
	if overflowPg < 2 || overflowPg > p.readerDbSizeBound(cache) {
		return nil, ErrCorrupt
	}
	fullKey := make([]byte, int(keyLen))
	copy(fullKey, data[pos:pos+localKeyBytes])

	// Read key remainder from overflow chain.
	// The overflow chain contains (keyRemainder || valueRemainder).
	// We only need keyLen - localKeyBytes bytes.
	keyOverflow := int(keyLen) - localKeyBytes
	overflowBuf := make([]byte, keyOverflow)
	if cache != nil {
		err = p.readOverflowChainReader(overflowPg, overflowBuf, walMaxFrame, cache)
	} else {
		err = p.readOverflowChainAt(overflowPg, overflowBuf, walMaxFrame)
	}
	if err != nil {
		return nil, err
	}
	copy(fullKey[localKeyBytes:], overflowBuf)
	return fullKey, nil
}

// leafFullValue reads the full value from a leaf cell, reading overflow pages
// if the value spills. Returns a slice into the page buffer when the value is
// fully local, or an allocated copy when it extends into the overflow chain.
// Matches SQLite's accessPayload() (btree.c:5121), which reassembles local +
// overflow transparently for every payload read.
func leafFullValue(data []byte, offset int, lim payloadLimits, p *pager, walMaxFrame uint32, cache *pcache) ([]byte, error) {
	dataLen := len(data)
	if offset >= dataLen {
		return nil, ErrCorrupt
	}
	keyLen, n, err := getVarintSafe(data[offset:])
	if err != nil {
		return nil, ErrCorrupt
	}
	pos := offset + n
	if pos >= dataLen {
		return nil, ErrCorrupt
	}
	valLen, n, err := getVarintSafe(data[pos:])
	if err != nil {
		return nil, ErrCorrupt
	}
	pos += n

	if !payloadFits(keyLen, valLen) {
		return nil, ErrCorrupt
	}

	totalPayload := int(keyLen) + int(valLen)
	maxLocal := lim.maxLocal

	if totalPayload <= maxLocal {
		// No overflow: value is fully on-page, right after the key
		if pos+totalPayload > dataLen {
			return nil, ErrCorrupt
		}
		return data[pos+int(keyLen) : pos+totalPayload], nil
	}

	// Overflow cell
	nLocal := localPayloadSize(totalPayload, lim)
	localKeyBytes := min(nLocal, int(keyLen))
	localValBytes := nLocal - localKeyBytes
	keyOverflow := int(keyLen) - localKeyBytes
	valOverflow := int(valLen) - localValBytes

	if pos+nLocal+4 > dataLen {
		return nil, ErrCorrupt
	}
	if valOverflow == 0 {
		// Value fits fully in the local portion (only the key overflows)
		return data[pos+localKeyBytes : pos+localKeyBytes+int(valLen)], nil
	}

	if !payloadInFile(p, cache, totalPayload) {
		return nil, ErrCorrupt
	}
	fullVal := make([]byte, int(valLen))
	copy(fullVal, data[pos+localKeyBytes:pos+nLocal])
	overflowPg := binary.BigEndian.Uint32(data[pos+nLocal : pos+nLocal+4])

	// Read the value remainder from the overflow chain, skipping the key
	// remainder that precedes it.
	if err := p.readOverflowAt(overflowPg, keyOverflow, valOverflow,
		fullVal[localValBytes:], walMaxFrame, cache); err != nil {
		return nil, err
	}
	return fullVal, nil
}

// interiorFullKey reads the full key from an interior cell, handling overflow.
// cache controls overflow page reads: non-nil uses the reader's private cache,
// nil uses readOverflowChainAt (for writers who need to see their own dirty pages).
func interiorFullKey(data []byte, offset int, usableSize int, p *pager, walMaxFrame uint32, cache *pcache) ([]byte, error) {
	dataLen := len(data)
	if offset+4 >= dataLen {
		return nil, ErrCorrupt
	}
	keyLen, n, err := getVarintSafe(data[offset+4:])
	if err != nil {
		return nil, ErrCorrupt
	}
	keyStart := offset + 4 + n
	maxLocal := maxLocalPayload(usableSize)

	if !payloadFits(keyLen, 0) {
		return nil, ErrCorrupt
	}

	if int(keyLen) <= maxLocal {
		if keyStart+int(keyLen) > dataLen {
			return nil, ErrCorrupt
		}
		return data[keyStart : keyStart+int(keyLen)], nil
	}

	// Overflow: read local portion + overflow chain
	localSize := interiorLocalPayloadSize(int(keyLen), usableSize)
	if keyStart+localSize+4 > dataLen || !payloadInFile(p, cache, int(keyLen)) {
		return nil, ErrCorrupt
	}
	fullKey := make([]byte, int(keyLen))
	copy(fullKey, data[keyStart:keyStart+localSize])
	overflowPg := binary.BigEndian.Uint32(data[keyStart+localSize : keyStart+localSize+4])
	var readErr error
	if cache != nil {
		readErr = p.readOverflowChainReader(overflowPg, fullKey[localSize:], walMaxFrame, cache)
	} else {
		readErr = p.readOverflowChainAt(overflowPg, fullKey[localSize:], walMaxFrame)
	}
	if readErr != nil {
		return nil, readErr
	}
	return fullKey, nil
}

// searchInterior does binary search on an interior page.
// Returns the child page to descend into and the cell index.
// Handles overflow keys by reading the full key from overflow pages when needed.
// DRIFT: descent omits moveToChild's per-child nCell>=1 corruption guard See docs/btree/NOTES.md#drift-11-movetochild-child-page-ncell-greater-than-equal-one-descent-
func (bt *btree) searchInterior(pg *page, key []byte) (childPgno uint32, cellIdx int, err error) {
	n := int(pg.header.cellCount)
	// 0-cell interior: page 1 only, descend rightChild (see searchInteriorPage).
	if n == 0 {
		if pg.pgno != 1 {
			return 0, 0, ErrCorrupt
		}
		return pg.header.rightChild, 0, nil
	}
	data := pg.data
	dataLen := len(data)
	cpOff := pg.cellPointerOffset()
	usableSize := bt.usablePageSize()
	lo, hi := 0, n
	for lo < hi {
		mid := lo + (hi-lo)/2
		cpBase := cpOff + mid*2
		if cpBase+2 > dataLen {
			return 0, 0, ErrCorrupt
		}
		off := int(binary.BigEndian.Uint16(data[cpBase:]))
		cellKey, _, kerr := bt.interiorCellFullKey(data, off, usableSize)
		if kerr != nil {
			return 0, 0, kerr
		}
		cmp := bytes.Compare(cellKey, key)
		if cmp == 0 {
			lo = mid + 1
			break
		}
		if cmp < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo == 0 {
		if cpOff+2 > dataLen {
			return 0, 0, ErrCorrupt
		}
		off := int(binary.BigEndian.Uint16(data[cpOff:]))
		_, lc, kerr := bt.interiorCellFullKey(data, off, usableSize)
		if kerr != nil {
			return 0, 0, kerr
		}
		return lc, 0, nil
	}
	if lo < n {
		cpBase := cpOff + lo*2
		if cpBase+2 > dataLen {
			return 0, 0, ErrCorrupt
		}
		off := int(binary.BigEndian.Uint16(data[cpBase:]))
		_, lc, kerr := bt.interiorCellFullKey(data, off, usableSize)
		if kerr != nil {
			return 0, 0, kerr
		}
		return lc, lo, nil
	}
	return pg.header.rightChild, n, nil
}

// AppendValue looks up a key in the B-tree and appends its value to buf.
// The returned slice is safe to retain after the page is released.
// Pass nil for buf to allocate a new slice (equivalent to Get).
func (bt *btree) AppendValue(key []byte, buf []byte) ([]byte, error) {
	maxFrame, slot, err := bt.pager.beginRead()
	if err != nil {
		return buf, err
	}
	defer bt.pager.endRead(slot)

	// For writable btrees, use maxFrame that includes spill frames.
	// Spilled pages are written to WAL mid-transaction by pagerStress but
	// are invisible to readers (mxCommitFrame). The writer must see them
	// to traverse the tree correctly after spills + evictions.
	if bt.writable {
		if mf := bt.pager.wal.index.maxFrame.Load(); mf > maxFrame {
			maxFrame = mf
		}
	}

	// For writable btrees, use bt.getPage which uses wal.nFrame to find
	// spilled pages. For readers, use getPageReader with private cache.
	var pg *page
	if bt.writable {
		pg, err = bt.getPage(bt.rootPage)
	} else {
		pg, err = bt.pager.getPageReader(bt.rootPage, maxFrame, bt.cache)
	}
	if err != nil {
		return buf, err
	}

	lim := bt.leafLimits()
	// depth counts the child pointers followed, SQLite's pCur->iPage: see
	// btCursorMaxDepth.
	depth := 0
	for {
		if pg.header.isLeaf() {
			idx, found, serr := searchLeafWithOverflow(pg, key, lim, bt.pager, maxFrame, bt.cache)
			if serr != nil {
				bt.pager.releasePage(pg)
				return buf, serr
			}
			if !found {
				bt.pager.releasePage(pg)
				return buf, ErrKeyNotFound
			}
			off := pg.getCellOffset(idx)
			cell, _, cerr := parseLeafCellWithSize(pg.data, int(off), lim)
			if cerr != nil {
				bt.pager.releasePage(pg)
				return buf, cerr
			}
			if cell.overflowPg != 0 {
				// Unified payload format: read keyLen, valLen, compute nLocal
				pos := int(off)
				keyLen, kn, verr := getVarintSafe(pg.data[pos:])
				if verr != nil {
					bt.pager.releasePage(pg)
					return buf, ErrCorrupt
				}
				pos += kn
				valLen, _, verr := getVarintSafe(pg.data[pos:])
				if verr != nil {
					bt.pager.releasePage(pg)
					return buf, ErrCorrupt
				}

				totalPayload := int(keyLen) + int(valLen)
				nLocal := localPayloadSize(totalPayload, lim)
				localKeyBytes := min(nLocal, int(keyLen))
				localValBytes := nLocal - localKeyBytes
				keyOverflow := int(keyLen) - localKeyBytes
				overflowSize := totalPayload - nLocal

				if !payloadInFile(bt.pager, bt.cache, totalPayload) {
					bt.pager.releasePage(pg)
					return buf, ErrCorrupt
				}
				start := len(buf)
				buf = append(buf, make([]byte, int(valLen))...)
				fullVal := buf[start:]
				// Copy local value portion
				if localValBytes > 0 {
					copy(fullVal, cell.value)
				}
				// Read overflow and extract value remainder
				if overflowSize > 0 {
					overflowBuf := make([]byte, overflowSize)
					if bt.cache != nil {
						err = bt.pager.readOverflowChainReader(cell.overflowPg, overflowBuf, maxFrame, bt.cache)
					} else {
						err = bt.pager.readOverflowChainAt(cell.overflowPg, overflowBuf, maxFrame)
					}
					if err != nil {
						bt.pager.releasePage(pg)
						return buf[:start], err
					}
					valOverflow := int(valLen) - localValBytes
					if valOverflow > 0 {
						copy(fullVal[localValBytes:], overflowBuf[keyOverflow:])
					}
				}
				bt.pager.releasePage(pg)
				return buf, nil
			}
			// cell.value points into pg.data: copy before the release.
			buf = append(buf, cell.value...)
			bt.pager.releasePage(pg)
			return buf, nil
		}

		// Interior page - descend
		childPgno, _, serr := bt.searchInterior(pg, key)
		if serr != nil {
			bt.pager.releasePage(pg)
			return buf, serr
		}
		bt.pager.releasePage(pg)
		if depth >= btCursorMaxDepth-1 {
			return buf, ErrCorrupt
		}
		depth++
		// Reject an out-of-range child pointer as corruption before fetching
		// (~ getAndInitPage's pgno>btreePagecount guard, btree.c:2396-2399);
		// see descendChild. Inlined here because this path reads with the
		// spill-inclusive maxFrame, not bt.walMaxFrame.
		if childPgno == 0 || childPgno > bt.pager.readerDbSizeBound(bt.cache) {
			return buf, ErrCorrupt
		}
		if bt.writable {
			pg, err = bt.getPage(childPgno)
		} else {
			pg, err = bt.pager.getPageReader(childPgno, maxFrame, bt.cache)
		}
		if err != nil {
			return buf, err
		}
	}
}

// Get looks up a key in the B-tree and returns its value.
// The returned slice is a copy and is safe to retain after the page is released.
func (bt *btree) Get(key []byte) ([]byte, error) {
	return bt.AppendValue(key, nil)
}

// Has checks if a key exists in the B-tree.
func (bt *btree) Has(key []byte) (bool, error) {
	_, err := bt.Get(key)
	if err != nil {
		if err == ErrKeyNotFound {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

// maxKeySize is the maximum key size. Both leaf and interior cells support
// overflow (matching SQLite's index btrees), so a key may be as large as a
// whole record: the record size limit, with an empty value.
const maxKeySize = maxPayloadAlloc

// recordSizeErr is the write side of payloadFits: nil for a record that may
// be written, ErrKeyTooLarge when the key alone is over the record size limit
// and ErrValueTooLarge when the key and the value together are.
// DRIFT: two errors, by whether the key alone is over the limit; OP_MakeRecord returns SQLITE_TOOBIG for any record over SQLITE_LIMIT_LENGTH. See docs/btree/NOTES.md#drift-2026-11-24-1-put-refuses-a-record-over-the-record-size-limit
func recordSizeErr(keyLen, valLen int) error {
	if payloadFits(uint64(keyLen), uint64(valLen)) {
		return nil
	}
	if keyLen > payloadLimit {
		return ErrKeyTooLarge
	}
	return ErrValueTooLarge
}

// Put inserts or updates a key-value pair in the B-tree. A record over the
// record size limit is refused with ErrKeyTooLarge or ErrValueTooLarge and
// nothing is written.
// DRIFT: every record is tested here against the record size limit (key plus value, 1 GiB); SQLite tests SQLITE_LIMIT_LENGTH (10^9) in OP_MakeRecord, above sqlite3BtreeInsert. See docs/btree/NOTES.md#drift-2026-11-24-1-put-refuses-a-record-over-the-record-size-limit
func (bt *btree) Put(key, value []byte) error {
	// A record the cell parsers would reject is refused here, before a
	// page is touched: see payloadFits.
	if err := recordSizeErr(len(key), len(value)); err != nil {
		return err
	}

	// The cursors open on this tree are saved before a page of it changes
	// (sqlite3BtreeInsert → saveAllCursors, btree.c:9424): the writer cache
	// rewrites the pages they pin in place. A page a save let go can be
	// evicted by this very descent, and key and value may be slices of it
	// — the entry a cursor stands on, handed back by Key or Value — so they
	// are copied first. SQLite's writing cursor keeps its pages (pExcept)
	// and its payload is the VDBE's own; here every cursor on the tree is
	// a reader's.
	if bt.pager.cursors != nil {
		saved, err := bt.pager.saveAllCursors(bt.rootPage)
		if err != nil {
			return err
		}
		if saved {
			key, value = bytes.Clone(key), bytes.Clone(value)
		}
	}

	var pathBuf [8]pathEntry
	pg, path, err := bt.descendPath(key, pathBuf[:0])
	if err != nil {
		return err
	}
	ov, err := bt.putIntoLeaf(pg, key, value)
	if err != nil || ov == nil {
		bt.releasePath(pg, path)
		return err
	}
	return bt.balance(pg, path, ov)
}

// descendPath goes down to the leaf for key and returns it with the path to it,
// appended to path. All of them are pinned and none is made writable.
func (bt *btree) descendPath(key []byte, path []pathEntry) (*page, []pathEntry, error) {
	pg, err := bt.getPage(bt.rootPage)
	if err != nil {
		return nil, nil, err
	}
	for pg.header.isInterior() {
		child, idx, err := bt.searchInterior(pg, key)
		// The path is SQLite's cursor stack (apPage/aiIdx): moveToChild
		// refuses to push past it (btree.c:5448), see btCursorMaxDepth.
		if err == nil && len(path) >= btCursorMaxDepth-1 {
			err = ErrCorrupt
		}
		if err != nil {
			bt.releasePath(pg, path)
			return nil, nil, err
		}
		path = append(path, pathEntry{pg, idx})
		if pg, err = bt.descendChild(child); err != nil {
			bt.releasePath(nil, path)
			return nil, nil, err
		}
	}
	return pg, path, nil
}

// releasePath gives back the pins of descendPath. pg can be nil.
func (bt *btree) releasePath(pg *page, path []pathEntry) {
	bt.pager.releasePage(pg)
	for _, e := range path {
		bt.pager.releasePage(e.pg)
	}
}

// putIntoLeaf puts a record on its leaf. When the page has no room for a new
// cell, it returns the cell as the page's overflow cell, for balance, and does
// not make the page writable: the balance may leave it as it is (insertCellFast,
// btree.c:7433-7450).
// DRIFT: freed cell space is tracked as fragment bytes and reclaimed by a rebuild, not kept on a freeblock chain. See docs/btree/NOTES.md#old-drift-no-freeblock-chain-fragbytes-rebuild
func (bt *btree) putIntoLeaf(pg *page, key, value []byte) (*overflowCells, error) {
	idx, found, err := bt.searchLeaf(pg, key)
	if err != nil {
		return nil, err
	}
	if found {
		if err := bt.pager.makeWritable(pg); err != nil {
			return nil, err
		}
		return bt.updateLeafCell(pg, idx, key, value)
	}

	free, err := pg.nFree(bt.usablePageSize())
	if err != nil {
		return nil, err
	}
	size := leafCellSizeWithOverflow(key, value, bt.leafLimits())
	if size+2 > free {
		return bt.leafOverflow(idx, key, value)
	}
	if err := bt.pager.makeWritable(pg); err != nil {
		return nil, err
	}
	// SQLite's allocateSpace defragments the page when the gap is too small
	// (btree.c:1882).
	if size+2 > free-int(pg.header.fragBytes) {
		cells, cellBuf, err := bt.collectLeafCells(pg)
		if err != nil {
			return nil, err
		}
		err = bt.rebuildLeafPage(pg, cells)
		bt.pager.recycleCellSlice(cells)
		bt.pager.recycleCellBuf(cellBuf)
		if err != nil {
			return nil, err
		}
		// Now the free bytes are those that the cells leave. They have to be as many
		// as the header gave (defragmentPage, btree.c:1721).
		if gap, err := pg.nFree(bt.usablePageSize()); err != nil || gap != free {
			return nil, ErrCorrupt
		}
	}
	return nil, bt.insertLeafCellAt(pg, idx, key, value)
}

// insertLeafCellAt inserts a cell at position idx in a leaf page.
// Returns an error if overflow pages need to be allocated and allocation fails.
func (bt *btree) insertLeafCellAt(pg *page, idx int, key, value []byte) error {
	pageUsable := bt.usablePageSize()
	lim := bt.leafLimits()
	totalPayload := len(key) + len(value)
	maxLocal := lim.maxLocal

	var cellSize int
	var overflowPgno uint32

	if totalPayload > maxLocal {
		// Need overflow pages. Unified payload: (key||value) can overflow at any point.
		nLocal := localPayloadSize(totalPayload, lim)
		localKeyBytes := min(nLocal, len(key))
		localValBytes := nLocal - localKeyBytes
		// Stream key remainder + value remainder directly to overflow pages
		// without intermediate buffer (matches SQLite fillInCell pattern).
		var err error
		overflowPgno, err = bt.pager.writeOverflowChainMulti(
			key[localKeyBytes:], value[localValBytes:],
		)
		if err != nil {
			return err
		}
		hdr := varintSize(uint64(len(key))) + varintSize(uint64(len(value)))
		cellSize = hdr + nLocal + overflowPtrSize
	} else {
		cellSize = leafCellSize(key, value)
	}

	// Compute new content offset.
	// Validate cellContentOff before using as slice index.
	// Matches SQLite's allocateSpace() validation (btree.c lines 1843-1853).
	contentStart, cerr := pg.contentAreaOffset(pageUsable)
	if cerr != nil {
		return cerr
	}
	newContentStart := contentStart - cellSize
	if newContentStart < 0 || newContentStart >= len(pg.data) {
		return ErrCorrupt
	}

	// Write cell data
	if overflowPgno != 0 {
		nLocal := localPayloadSize(totalPayload, lim)
		writeLeafCellOverflow(pg.data[newContentStart:], key, value, nLocal, overflowPgno)
	} else {
		writeLeafCell(pg.data[newContentStart:], key, value)
	}

	// Shift cell pointers to make room
	n := int(pg.header.cellCount)
	for i := n; i > idx; i-- {
		pg.setCellOffset(i, pg.getCellOffset(i-1))
	}
	pg.setCellOffset(idx, uint16(newContentStart))

	// Update header
	pg.header.cellCount++
	pg.header.cellContentOff = uint16(newContentStart)

	// Write header back to page
	off := 0
	if pg.pgno == 1 {
		off = dbHeaderSize
	}
	pg.header.serialize(pg.data[off:])
	return nil
}

// updateLeafCell updates an existing leaf cell. When the new cell fits the old
// cell's place and the bytes left over fit the page's fragment limit, it is
// written there. This avoids the O(n) cost of collectLeafCells + rebuildLeafPage
// for the common case where the value size doesn't change significantly.
//
// When the page has no room for the new cell, the old one is dropped and the new
// one is returned as the page's overflow cell, for balance (sqlite3BtreeInsert,
// btree.c:9632-9676).
// DRIFT: space left by a smaller replacement is tracked as fragment bytes, not a freeblock. See docs/btree/NOTES.md#old-drift-no-freeblock-chain-fragbytes-rebuild
// DRIFT: the old overflow chain is freed before the new one is written; SQLite writes first. See docs/btree/NOTES.md#drift-2026-12-26-1-an-update-frees-the-old-chain-before-it-writes-the-new-one
func (bt *btree) updateLeafCell(pg *page, idx int, key, value []byte) (*overflowCells, error) {
	lim := bt.leafLimits()

	// Parse old cell to get its size and overflow info
	cellOff := int(pg.getCellOffset(idx))
	oldCell, oldCellSize, cerr := parseLeafCellWithSize(pg.data, cellOff, lim)
	if cerr != nil {
		return nil, cerr
	}

	// Compute new cell size
	newCellSize := leafCellSizeWithOverflow(key, value, lim)

	// Fast path: the new cell takes the old cell's place. The bytes left over
	// are fragments, of which a page holds at most 60 (pageFindSlot,
	// btree.c:1743-1745, 1768-1770), as in Delete. This is decided before the old
	// chain is freed, so that the new chain is written once.
	waste := oldCellSize - newCellSize
	newFrag := int(pg.header.fragBytes) + waste
	if waste == 0 || waste > 0 && newFrag <= 60 {
		if oldCell.overflowPg != 0 {
			if err := bt.pager.freeOverflowChain(oldCell.overflowPg); err != nil {
				return nil, err
			}
		}

		totalPayload := len(key) + len(value)
		if totalPayload > lim.maxLocal {
			// New cell needs overflow. Unified payload: (key||value).
			nLocal := localPayloadSize(totalPayload, lim)
			localKeyBytes := min(nLocal, len(key))
			localValBytes := nLocal - localKeyBytes
			overflowPgno, err := bt.pager.writeOverflowChainMulti(
				key[localKeyBytes:], value[localValBytes:],
			)
			if err != nil {
				return nil, err
			}
			writeLeafCellOverflow(pg.data[cellOff:], key, value, nLocal, overflowPgno)
		} else {
			writeLeafCell(pg.data[cellOff:], key, value)
		}
		if waste > 0 {
			pg.header.fragBytes = uint8(newFrag)
			hdrOff := 0
			if pg.pgno == 1 {
				hdrOff = dbHeaderSize
			}
			pg.header.serialize(pg.data[hdrOff:])
		}
		return nil, nil
	}

	// Slow path: new cell doesn't fit or too much fragmentation.
	// collectLeafCells preserves overflow chains (raw passthrough).
	// Free overflow only for the cell being replaced.
	cells, cellBuf, cerr := bt.collectLeafCells(pg)
	if cerr != nil {
		return nil, cerr
	}
	defer bt.pager.recycleCellSlice(cells)
	defer bt.pager.recycleCellBuf(cellBuf)
	if cells[idx].overflowPg != 0 {
		// clearCellOverflow's failure fails the update (btree.c:7020-7026).
		if err := bt.pager.freeOverflowChain(cells[idx].overflowPg); err != nil {
			return nil, err
		}
	}
	cells[idx] = cellData{key: key, value: value} // rawCell=nil → will be encoded fresh

	// Check if all cells still fit on one page after replacement.
	// This mirrors SQLite's insertCellFast (btree.c ~line 7433): if the new
	// cell doesn't fit in nFree, it sets nOverflow and defers to balance().
	pageUsable := bt.usablePageSize()
	hdrOff := 0
	if pg.pgno == 1 {
		hdrOff = dbHeaderSize
	}
	hdrSize := hdrOff + 8 + len(cells)*2 // page header + cell pointers
	totalContent := 0
	for _, c := range cells {
		if c.rawCell != nil {
			totalContent += len(c.rawCell)
		} else {
			totalContent += leafCellSizeWithOverflow(c.key, c.value, lim)
		}
	}

	if hdrSize+totalContent <= pageUsable {
		return nil, bt.rebuildLeafPage(pg, cells)
	}

	// Drop the old cell, whose chain was freed above.
	copy(cells[idx:], cells[idx+1:])
	cells = cells[:len(cells)-1]
	if err := bt.rebuildLeafPage(pg, cells); err != nil {
		return nil, err
	}
	return bt.leafOverflow(idx, key, value)
}

// collectLeafCells reads all cells from a leaf page.
// Cell data is copied into a single contiguous buffer to avoid per-cell allocations.
// Overflow chains are preserved: raw cell bytes (including the 4-byte overflow pointer)
// are copied into the buffer and stored in rawCell for passthrough during rebuildLeafPage.
// This matches SQLite's balance_nonroot which never reads or frees overflow data during
// rebalancing — overflow chains are only created/destroyed when cell content actually changes.
//
// Draws its scratch buffer and descriptor slice from the pager's bounded
// free-lists (cellBufFree/cellSliceFree, SQLite Pager.pTmpSpace / apCell). The
// buffer/slice are "taken" on each call and "returned" by the caller via
// pager.recycleCellBuf/recycleCellSlice after the cells are consumed. The
// free-list (rather than a single buffer) lets the balance path keep all NB
// gathered siblings' buffers alive at once without falling back to make() — only
// an empty free-list allocates fresh, and recycle folds that buffer back in.
func (bt *btree) collectLeafCells(pg *page) ([]cellData, []byte, error) {
	n := int(pg.header.cellCount)

	// Reuse pager's pooled cellData slice to avoid per-call allocation.
	// +1 cap so split callers can append one cell without re-allocating.
	cells := bt.pager.takeCellSlice(n + 1)
	if cells != nil {
		cells = cells[:n]
	} else {
		cells = make([]cellData, n, n+1)
	}
	usableSize := bt.usablePageSize()
	lim := bt.leafLimits()

	// Estimate actual content size from page header to avoid over-allocation.
	// Validate contentOff to avoid negative capacity from corrupted headers.
	// Matches SQLite's allocateSpace() validation (btree.c lines 1843-1853).
	contentOff, coErr := pg.contentAreaOffset(usableSize)
	if coErr != nil {
		contentOff = usableSize
	}
	contentSize := usableSize - contentOff
	if contentSize < 0 {
		contentSize = 0
	}

	// Take pager's reusable buffer if available (set to nil so overlapping
	// calls like the merge path each get their own buffer). Callers return
	// the buffer via bt.pager.recycleCellBuf after consuming the cells.
	buf := bt.pager.takeCellBuf(contentSize)
	if buf == nil {
		buf = make([]byte, 0, contentSize)
	}

	for i := range n {
		off := pg.getCellOffset(i)
		var bytesRead int
		var perr error
		// A malformed cell surfaces as corruption, mirroring SQLite's cell-pointer
		// load loop where a bad cell yields SQLITE_CORRUPT (btree.c:8443-8446,
		// 8467-8470). Recycle the taken slice/buf before returning.
		cells[i], bytesRead, perr = parseLeafCellWithSize(pg.data, int(off), lim)
		if perr != nil {
			bt.pager.recycleCellSlice(cells)
			bt.pager.recycleCellBuf(buf)
			return nil, nil, perr
		}

		// Copy raw cell bytes into contiguous buffer for passthrough.
		rcStart := len(buf)
		buf = append(buf, pg.data[int(off):int(off)+bytesRead]...)
		cells[i].rawCell = buf[rcStart : rcStart+bytesRead]

		if cells[i].overflowPg != 0 {
			// For overflow cells, parse the full key for separator extraction.
			// The local key portion is already in cells[i].key (from parseLeafCellWithSize),
			// but it points into pg.data. Copy it into buf so it survives page rebuild.
			kStart := len(buf)
			buf = append(buf, cells[i].key...)
			cells[i].key = buf[kStart:len(buf)]
			// value is only the local portion; not needed for separator extraction
			cells[i].value = nil
		} else {
			// Non-overflow: key and value are fully on-page.
			// Copy into buf so they survive page rebuild.
			kStart := len(buf)
			buf = append(buf, cells[i].key...)
			vStart := len(buf)
			buf = append(buf, cells[i].value...)
			cells[i].key = buf[kStart:vStart]
			cells[i].value = buf[vStart:len(buf)]
		}
	}
	return cells, buf, nil
}

// cellFullKey returns the full key for a cell collected by collectLeafCells.
// For non-overflow cells, c.key is already the full key.
// For overflow cells where the key fits locally (only value overflows), c.key is full.
// For the rare case where the key itself overflows, read the remainder from overflow pages.
func (bt *btree) cellFullKey(c *cellData) ([]byte, error) {
	if c.rawCell == nil || c.overflowPg == 0 {
		return c.key, nil // already full
	}
	// Parse keyLen from rawCell varints
	keyLen, kn := getVarint(c.rawCell)
	if int(keyLen) == len(c.key) {
		return c.key, nil // key fits locally
	}
	// Key overflows — read the full key from overflow pages.
	// The overflow chain contains (keyRemainder || valueRemainder).
	lim := bt.leafLimits()
	valLen, _ := getVarint(c.rawCell[kn:])
	totalPayload := int(keyLen) + int(valLen)
	nLocal := localPayloadSize(totalPayload, lim)
	localKeyBytes := min(nLocal, int(keyLen))
	keyOverflow := int(keyLen) - localKeyBytes

	// Only the key is read, so only the key's bytes are tested against the
	// file, as in leafFullKey.
	if !payloadInFile(bt.pager, bt.cache, int(keyLen)) {
		return nil, ErrCorrupt
	}
	fullKey := make([]byte, int(keyLen))
	copy(fullKey, c.key[:localKeyBytes])
	overflowBuf := make([]byte, keyOverflow)
	if err := bt.pager.readOverflowChainAt(c.overflowPg, overflowBuf, bt.walMaxFrame); err != nil {
		return nil, err
	}
	copy(fullKey[localKeyBytes:], overflowBuf)
	return fullKey, nil
}

// rebuildPageFaultHook is a test-only fault-injection point for
// rebuildLeafPage and writeCells. It is nil in production, so a rebuild pays
// one atomic load. Tests install it with setRebuildPageFaultHook to fail the
// rebuild of a chosen page.
var rebuildPageFaultHook atomic.Pointer[func(pg *page) error]

// setRebuildPageFaultHook installs (fn != nil) or clears (fn == nil) the
// rebuild fault-injection hook. Test-only.
func setRebuildPageFaultHook(fn func(pg *page) error) {
	if fn == nil {
		rebuildPageFaultHook.Store(nil)
		return
	}
	rebuildPageFaultHook.Store(&fn)
}

// rebuildLeafPage rewrites a leaf page from a list of cells.
// Cells with large values will have overflow chains written automatically.
func (bt *btree) rebuildLeafPage(pg *page, cells []cellData) error {
	if hook := rebuildPageFaultHook.Load(); hook != nil {
		if err := (*hook)(pg); err != nil {
			return err
		}
	}
	pageUsable := bt.usablePageSize()
	lim := bt.leafLimits()
	hdrOff := 0
	if pg.pgno == 1 {
		hdrOff = dbHeaderSize
	}

	// Clear the page (preserve DB header if page 1)
	if pg.pgno == 1 {
		clear(pg.data[dbHeaderSize:])
	} else {
		clear(pg.data)
	}

	pg.header.pageType = pageTypeLeafIdx
	pg.header.cellCount = uint16(len(cells))
	pg.header.firstFreeBlk = 0
	pg.header.fragBytes = 0

	maxLocal := lim.maxLocal
	contentOff := pageUsable
	for i, c := range cells {
		// pCellptr after writing this cell's pointer (C: pCellptr += 2).
		ptrOff := hdrOff + pg.header.headerSize() + i*2
		if c.rawCell != nil {
			// Raw passthrough: copy cell bytes directly, preserving overflow pointer.
			size := len(c.rawCell)
			// Mirror C btree.c:7675: reject if content area would collide
			// with the cell-pointer array (pData < pCellptr). Check before
			// writing so we never emit content we cannot fit.
			if contentOff-size < ptrOff+2 {
				return ErrCorrupt
			}
			contentOff -= size
			copy(pg.data[contentOff:], c.rawCell)
		} else {
			totalPayload := len(c.key) + len(c.value)

			if totalPayload > maxLocal {
				// Need overflow. Unified payload: (key||value).
				nLocal := localPayloadSize(totalPayload, lim)
				localKeyBytes := min(nLocal, len(c.key))
				localValBytes := nLocal - localKeyBytes
				overflowPgno, err := bt.pager.writeOverflowChainMulti(
					c.key[localKeyBytes:], c.value[localValBytes:],
				)
				if err != nil {
					return err
				}
				hdr := varintSize(uint64(len(c.key))) + varintSize(uint64(len(c.value)))
				size := hdr + nLocal + overflowPtrSize
				if contentOff-size < ptrOff+2 {
					return ErrCorrupt
				}
				contentOff -= size
				writeLeafCellOverflow(pg.data[contentOff:], c.key, c.value, nLocal, overflowPgno)
			} else {
				size := leafCellSize(c.key, c.value)
				if contentOff-size < ptrOff+2 {
					return ErrCorrupt
				}
				contentOff -= size
				writeLeafCell(pg.data[contentOff:], c.key, c.value)
			}
		}
		// Write cell pointer
		binary.BigEndian.PutUint16(pg.data[ptrOff:], uint16(contentOff))
	}

	if contentOff < pageUsable {
		pg.header.cellContentOff = uint16(contentOff)
	} else {
		pg.header.cellContentOff = uint16(pageUsable)
	}

	pg.header.serialize(pg.data[hdrOff:])
	return nil
}

// Delete removes a key from the B-tree.
func (bt *btree) Delete(key []byte) error {
	// The cursors open on this tree are saved first (sqlite3BtreeDelete →
	// saveAllCursors, btree.c:9917): the delete rewrites the leaf they pin in
	// place and the rebalance frees pages their frames name. The key is
	// copied when a page was let go: it may be a slice of it (see Put).
	if bt.pager.cursors != nil {
		saved, err := bt.pager.saveAllCursors(bt.rootPage)
		if err != nil {
			return err
		}
		if saved {
			key = bytes.Clone(key)
		}
	}

	var pathBuf [8]pathEntry
	pg, path, err := bt.descendPath(key, pathBuf[:0])
	if err != nil {
		return err
	}
	err = bt.dropFromLeaf(pg, key)
	if err == nil && len(path) > 0 {
		// Most deletes need no balance, and so none of its memory (btree.c:9987).
		var free int
		usable := bt.usablePageSize()
		if free, err = pg.nFree(usable); err == nil && free*3 > usable*2 {
			return bt.balance(pg, path, bt.newOverflow())
		}
	}
	bt.releasePath(pg, path)
	return err
}

// dropFromLeaf removes a key from its leaf. The cell is found and checked before
// the page is made writable (btree.c:9858-9868, 9930), so the delete of a
// missing key writes nothing.
//
// The cell is dropped in place, by its pointer, and its space is counted as
// fragment bytes. When they would exceed 60 bytes, SQLite's limit (pageFindSlot,
// btree.c:1743-1745), the page is rebuilt without the cell instead.
// DRIFT: a dropped cell's space becomes fragment bytes, not a freeblock. See docs/btree/NOTES.md#old-drift-no-freeblock-chain-fragbytes-rebuild
func (bt *btree) dropFromLeaf(pg *page, key []byte) error {
	idx, found, err := bt.searchLeaf(pg, key)
	if err != nil {
		return err
	}
	if !found {
		return ErrKeyNotFound
	}
	usable, lim := bt.usablePageSize(), bt.leafLimits()
	contentOff, err := pg.contentAreaOffset(usable)
	if err != nil {
		return err
	}
	cellOff := int(pg.getCellOffset(idx))
	cell, cellSize, err := parseLeafCellWithSize(pg.data, cellOff, lim)
	if err != nil {
		return err
	}
	// A cell outside the content area (dropCell, btree.c:7273; freeSpace,
	// btree.c:2001).
	if cellOff < contentOff || cellOff+cellSize > usable {
		return ErrCorrupt
	}
	if err := bt.pager.makeWritable(pg); err != nil {
		return err
	}

	n := int(pg.header.cellCount)
	newOff, newFrag := contentOff, int(pg.header.fragBytes)
	if cellOff == contentOff {
		newOff += cellSize // back to the gap
	} else {
		newFrag += cellSize
	}
	// The cells are read before the chain is freed: if one is damaged, nothing has
	// changed yet.
	rebuild := newFrag > 60
	var cells []cellData
	if rebuild {
		var cellBuf []byte
		if cells, cellBuf, err = bt.collectLeafCells(pg); err != nil {
			return err
		}
		defer bt.pager.recycleCellSlice(cells)
		defer bt.pager.recycleCellBuf(cellBuf)
	}
	if cell.overflowPg != 0 {
		if err := bt.pager.freeOverflowChain(cell.overflowPg); err != nil {
			return err
		}
	}
	if rebuild {
		return bt.rebuildLeafPage(pg, slices.Delete(cells, idx, idx+1))
	}
	if n == 1 {
		// dropCell starts over on a page without cells (btree.c:7283-7288).
		bt.zeroPage(pg, pg.header.pageType)
		return nil
	}
	for i := idx; i < n-1; i++ {
		pg.setCellOffset(i, pg.getCellOffset(i+1))
	}
	pg.header.cellCount--
	pg.header.cellContentOff = uint16(newOff)
	pg.header.fragBytes = uint8(newFrag)
	pg.header.serialize(pg.data[pg.hdrOffset():])
	return nil
}

// Count returns the total number of key-value pairs in the B-tree.
// It traverses all pages but only reads page headers (cellCount),
// avoiding any key/value parsing — similar to SQLite's COUNT(*) optimization.
func (bt *btree) Count() (int, error) {
	return bt.CountContext(context.Background())
}

// CountContext is Count polling ctx once per interior page — once per
// fan-out of leaves, where sqlite3BtreeCount polls isInterrupted on every
// page (btree.c:10502); a leaf costs only its header read, and a poll on
// each would be a tenth of the walk. A ctx that has ended fails the count
// with its error.
func (bt *btree) CountContext(ctx context.Context) (int, error) {
	return bt.countPage(ctx, bt.rootPage, 0)
}

// DRIFT: B+tree (leaf-only keys) drops interior-cell positions that SQLite B-tree visits See docs/btree/NOTES.md#drift-14-b-plus-tree-traversal-drops-interior-cell-keys-versus-sqlite
// DRIFT: Count uses Go int vs C i64 *pnEntry; entry total can truncate See docs/btree/NOTES.md#drift-17-count-return-type-truncates-i64-entry-total-to-go-int
func (bt *btree) countPage(ctx context.Context, pgno uint32, depth int) (int, error) {
	if depth > btCursorMaxDepth {
		return 0, ErrCorrupt
	}
	pg, err := bt.getPage(pgno)
	if err != nil {
		return 0, err
	}

	if pg.header.isLeaf() {
		count := int(pg.header.cellCount)
		bt.pager.releasePage(pg)
		return count, nil
	}
	if err := ctx.Err(); err != nil {
		bt.pager.releasePage(pg)
		return 0, err
	}

	// Interior page: recurse into children directly from page data
	// to avoid allocating a slice of child page numbers.
	n := int(pg.header.cellCount)
	total := 0
	cpOff := pg.cellPointerOffset()
	dataLen := len(pg.data)
	for i := range n {
		cpBase := cpOff + i*2
		if cpBase+2 > dataLen {
			bt.pager.releasePage(pg)
			return 0, ErrCorrupt
		}
		off := int(binary.BigEndian.Uint16(pg.data[cpBase:]))
		if off+4 > dataLen {
			bt.pager.releasePage(pg)
			return 0, ErrCorrupt
		}
		childPgno := binary.BigEndian.Uint32(pg.data[off : off+4])
		c, cerr := bt.countPage(ctx, childPgno, depth+1)
		if cerr != nil {
			bt.pager.releasePage(pg)
			return 0, cerr
		}
		total += c
	}
	rightChild := pg.header.rightChild
	bt.pager.releasePage(pg)

	c, err := bt.countPage(ctx, rightChild, depth+1)
	if err != nil {
		return 0, err
	}
	total += c
	return total, nil
}

// btCursorMaxDepth is the maximum depth of the cursor stack.
// Matches SQLite's BTCURSOR_MAX_DEPTH (btreeInt.h). Any B-tree deeper than
// this is considered corrupt. This limit also catches circular page references
// that would otherwise cause infinite loops during cursor traversal.
//
// The rule is moveToChild's (btree.c:5448, inlined in sqlite3BtreeIndexMoveto
// at btree.c:6227): with iPage the number of child pointers followed from the
// root, a further step is refused once iPage >= BTCURSOR_MAX_DEPTH-1. A chain
// of btCursorMaxDepth pages, root and leaf included, is the deepest one read.
// It is applied by cursor navigation, the point lookups, the namespace
// lookup and the descents of Put and Delete. SQLite's seeks, inserts and
// deletes all go down through a cursor, so that one line bounds them. The
// walks over a whole tree are not held to it: countPage, walkSize and keyRank
// stop one level later, freeTreePages at its own bound, as SQLite's
// clearDatabasePage recurses without a cursor (btree.c:10225).
const btCursorMaxDepth = 20

// Cursor provides ordered iteration over a B-tree.
// The leaf frame keeps its page pinned (pg != nil) so that Key/Value can
// read directly from the page buffer without re-acquiring it. Interior
// frames release their pages after extracting child pointers. Close()
// must be called when the cursor is no longer needed.
//
// A write transaction's cursor survives the writes of its transaction
// (BtCursor.eState, btreeInt.h): before a tree is modified, the writer saves
// every cursor open on it — the key it stands on is copied and its pages
// are released (saveAllCursors, saveCursorPosition, btree.c:806,756) — and
// the next move or read seeks the key again (restoreCursorPosition,
// btree.c:896). A cursor whose entry the write removed lands on a
// neighbour: the move onward in the direction it landed yields the
// neighbour without stepping over it (CURSOR_SKIPNEXT), a read reports
// ErrKeyNotFound (the VDBE's nullRow, vdbeaux.c:3830). A move that fails on
// a page or a schema fault ends the cursor (cursorFault); one that fails on
// the cursor's ctx leaves it where it stood. A cursor is closed inside the
// transaction that opened it.
// DRIFT: a read-only cursor with two states, saved and restored around writes. See docs/btree/NOTES.md#old-drift-readonly-two-state-cursor
type Cursor struct {
	// ctx is polled once per leaf the cursor leaves (Next, Previous); nil
	// polls nothing. See ReadTx.NewCursorContext.
	ctx      context.Context
	bt       *btree
	btData   btree // embedded btree data to avoid separate heap allocation
	stack    []cursorFrame
	stackBuf [8]cursorFrame // pre-allocated stack to avoid growth allocs for typical tree depths
	state    cursorState
	// skipNext is where a restored cursor stands relative to the key it was
	// saved on (BtCursor.skipNext): >0 after it, <0 before it. In
	// cursorSkipNext the move onward in that direction — Next after, Previous
	// before — does not step.
	skipNext int8
	// nextCursor links the writer's open cursors (BtCursor.pNext,
	// pager.cursors); linked says the cursor is on the list.
	linked bool
	// gated says a call on this cursor of a write transaction is in flight
	// and counted at the writer gate (enterGate).
	gated      bool
	nextCursor *Cursor
	// faultErr is what every use of a cursorFault reports; faultSeq is the
	// schema event that tripped it (pager.schemaSeq), 0 for a failed move
	// or a failed write transaction.
	faultErr error
	faultSeq uint64
	// savedKey is the key the cursor stood on as it was saved
	// (BtCursor.pKey); its buffer is kept across saves. A tripped cursor
	// keeps it: the rollback of the drop that tripped it restores the key.
	savedKey []byte
}

// cursorState is the cursor's position state (btreeInt.h CURSOR_*).
type cursorState uint8

const (
	cursorInvalid     cursorState = iota // no position
	cursorValid                          // on an entry, its leaf pinned
	cursorSkipNext                       // restored onto a neighbour of the saved key
	cursorRequireSeek                    // saved: savedKey, no pages
	cursorFault                          // tripped: every use reports faultErr
)

type cursorFrame struct {
	pg      *page // pinned page (non-nil only for the leaf frame)
	cellIdx int
	pgno    uint32
}

// Close releases all pinned pages and invalidates the cursor.
func (c *Cursor) Close() {
	if c.bt.writable {
		if c.bt.pager.wgate.enter() != nil {
			c.abandon()
			c.clearSaved()
			return
		}
		defer c.bt.pager.wgate.leave()
	}
	c.releasePages()
	c.clearSaved()
	c.state = cursorInvalid
	if c.linked {
		c.bt.pager.unlinkCursor(c)
	}
}

// releasePages releases all pinned pages in the cursor stack.
func (c *Cursor) releasePages() {
	for i := range c.stack {
		if c.stack[i].pg != nil {
			c.bt.pager.releasePage(c.stack[i].pg)
			c.stack[i].pg = nil
		}
	}
	// Logically empty the stack so the cursor no longer claims a tree position.
	// Mirrors SQLite's pCur->iPage = -1 in btreeReleaseAllCursorPages (btree.c:697):
	// after releasing pinned pages the cursor must report no position, otherwise
	// post-close Next/Previous (whose guard is an invalid cursor with an empty
	// stack) would re-pin released, possibly-repurposed pages. Capacity-preserving
	// truncate keeps the pre-allocated stackBuf backing array, so no allocation
	// churn is introduced.
	c.stack = c.stack[:0]
}

// enterGate counts a call on a write transaction's cursor in at the writer
// gate, and marks the cursor so (gated): the calls the cursor makes on
// itself while the call runs — SeekExact is a SeekNear, which is a Seek;
// CountUntil reads a key and steps for every entry — are part of it and do
// not come here again. Paired with leaveGate, deferred, in the gated
// functions below. A move that DB.Close refused there ends the cursor's pin
// of its leaf (abandon): the key or value the cursor handed out is valid
// until its next move, which this was.
func (c *Cursor) enterGate() error {
	err := c.bt.pager.wgate.enter()
	if err == nil {
		c.gated = true
	}
	return err
}

// enterMove is enterGate for a call that moves the cursor. DB.Close ending the
// transaction ends the cursor's pin too (abandon), and a cursor off the
// writer's list is refused.
func (c *Cursor) enterMove() error {
	if err := c.enterGate(); err != nil {
		c.abandon()
		return err
	}
	if c.offList() {
		c.leaveGate()
		return ErrTxClosed
	}
	return nil
}

// offList reports that a write transaction's cursor is off the writer's list:
// it was closed, or its transaction has ended. It takes no page any more: no
// write would save it, and no end of a transaction would take the pin of its
// leaf back. A cursor that an error ended does not count, on the list or off it:
// it reports that error.
func (c *Cursor) offList() bool {
	return !c.linked && c.state != cursorFault
}

// readsPinnedLeaf reports whether a read or an in-leaf step of this write
// transaction's cursor can run outside the writer gate: the cursor is on the
// writer's list and stands on an entry, so what the call reads is the leaf
// the cursor pins, and Close has not ended the transaction. Such a call
// makes no call into the pager; one that needs more than that leaf, an
// overflow chain or a step off it, takes the gate. Close can come while it
// runs, and finds no call in flight; that is safe because the pager keeps
// back the leaf of every cursor on the list when it disposes of the cache
// (destroyEndedWriterCache), for the slices earlier calls returned, and
// writes neither that page nor the cursor. The call then completes on the
// leaf as the transaction left it, as a call in flight does. A cursor that
// is saved, tripped, off the list or of an ended transaction takes the
// gate, which restores it or refuses it.
func (c *Cursor) readsPinnedLeaf() bool {
	return c.linked && c.state == cursorValid && !c.bt.pager.wgate.closed()
}

// leaveGate counts the call that enterGate counted in out again.
func (c *Cursor) leaveGate() {
	c.gated = false
	c.bt.pager.wgate.leave()
}

// The gated functions run a call on a write transaction's cursor inside the
// writer gate: they count it in, mark the cursor gated and make the call
// again, which then takes its ordinary path, as every call the cursor makes
// on itself meanwhile does. The gate's defer lives here, a panic in a b-tree
// operation must not leave the call counted, and so the cursor's methods
// themselves have none: a read transaction's cursor, which never comes
// here, runs them as it would without the gate. The calls of a scan have
// their own; the others share one per signature. The reads and in-leaf
// steps of a positioned cursor come here only when they need more than the
// pinned leaf (readsPinnedLeaf).

func (c *Cursor) gatedMove(move func(*Cursor) error) error {
	if err := c.enterMove(); err != nil {
		return err
	}
	defer c.leaveGate()
	return move(c)
}

func (c *Cursor) gatedNext() error {
	if testGatedPinnedLeafHook != nil {
		testGatedPinnedLeafHook(c, 1)
	}
	if err := c.enterMove(); err != nil {
		return err
	}
	defer c.leaveGate()
	return c.Next()
}

func (c *Cursor) gatedPrevious() error {
	if testGatedPinnedLeafHook != nil {
		testGatedPinnedLeafHook(c, -1)
	}
	if err := c.enterMove(); err != nil {
		return err
	}
	defer c.leaveGate()
	return c.Previous()
}

func (c *Cursor) gatedSeek(seek func(*Cursor, []byte) error, key []byte) error {
	if err := c.enterMove(); err != nil {
		return err
	}
	defer c.leaveGate()
	return seek(c, key)
}

func (c *Cursor) gatedSkip(skip func(*Cursor, int) error, n int) error {
	if err := c.enterMove(); err != nil {
		return err
	}
	defer c.leaveGate()
	return skip(c, n)
}

// testGatedPinnedLeafHook, when non-nil, runs as a write transaction's
// cursor takes the writer gate for one of the calls that can run on the
// pinned leaf alone (readsPinnedLeaf), with the cursor and the call: step
// is 1 for a Next, -1 for a Previous and 0 for a read. Test-only.
var testGatedPinnedLeafHook func(c *Cursor, step int)

func (c *Cursor) gatedKey() ([]byte, error) {
	if testGatedPinnedLeafHook != nil {
		testGatedPinnedLeafHook(c, 0)
	}
	if err := c.enterGate(); err != nil {
		return nil, err
	}
	defer c.leaveGate()
	return c.Key()
}

func (c *Cursor) gatedKeyLocal() ([]byte, int, error) {
	if testGatedPinnedLeafHook != nil {
		testGatedPinnedLeafHook(c, 0)
	}
	if err := c.enterGate(); err != nil {
		return nil, 0, err
	}
	defer c.leaveGate()
	return c.KeyLocal()
}

func (c *Cursor) gatedValue() ([]byte, error) {
	if testGatedPinnedLeafHook != nil {
		testGatedPinnedLeafHook(c, 0)
	}
	if err := c.enterGate(); err != nil {
		return nil, err
	}
	defer c.leaveGate()
	return c.Value()
}

func (c *Cursor) gatedAppendValue(buf []byte) ([]byte, error) {
	if testGatedPinnedLeafHook != nil {
		testGatedPinnedLeafHook(c, 0)
	}
	if err := c.enterGate(); err != nil {
		return buf, err
	}
	defer c.leaveGate()
	return c.AppendValue(buf)
}

func (c *Cursor) gatedAppendValueByKey(key, buf []byte) ([]byte, error) {
	if err := c.enterMove(); err != nil {
		return buf, err
	}
	defer c.leaveGate()
	return c.AppendValueByKey(key, buf)
}

func (c *Cursor) gatedCountUntil(endKey []byte, endInclusive bool) (int, error) {
	if err := c.enterMove(); err != nil {
		return 0, err
	}
	defer c.leaveGate()
	return c.CountUntil(endKey, endInclusive)
}

func (c *Cursor) gatedRangeFraction(low, high []byte) (float64, error) {
	if err := c.enterGate(); err != nil {
		return 0, err
	}
	defer c.leaveGate()
	if c.offList() {
		return 0, ErrTxClosed
	}
	return c.RangeFraction(low, high)
}

// abandon is what a move or a Close does to the cursor of a write
// transaction that DB.Close ended: the cursor lets go of its pages without
// releasing them to the cache, which is not this goroutine's any more, and
// stands nowhere. A page whose buffer the pager kept back for this cursor
// gives it back (pager.destroyEndedWriterCache). lentMu, not the gate, is
// what excludes DB.Close here: it reads the stacks of the transaction's
// cursors as it disposes of the cache.
func (c *Cursor) abandon() {
	p := c.bt.pager
	p.lentMu.Lock()
	for i := range c.stack {
		if pg := c.stack[i].pg; pg != nil {
			p.returnLent(pg)
			c.stack[i].pg = nil
		}
	}
	c.stack = c.stack[:0]
	p.lentMu.Unlock()
	c.state = cursorInvalid
}

// clearSaved drops a saved position (sqlite3BtreeClearCursor, btree.c:848):
// the positioning calls start afresh.
func (c *Cursor) clearSaved() {
	c.savedKey = c.savedKey[:0]
	c.skipNext = 0
}

// savePosition saves the cursor before the tree it is open on is modified
// (saveCursorPosition, btree.c:756): the key it stands on is copied, its
// pages released, and the next move or read restores it. A cursor without
// a position has nothing to save, and one already saved keeps its key
// (saveCursorsOnList, btree.c:823). Reports whether a pinned page was let
// go: the writer's own key and value may be slices of it.
func (c *Cursor) savePosition() (saved bool, err error) {
	switch c.state {
	case cursorValid:
		c.skipNext = 0
	case cursorSkipNext:
		// Lands again on the side of the key it stood on: skipNext is kept.
		c.state = cursorValid
	default:
		c.releasePages()
		return false, nil
	}
	k, err := c.Key()
	if err != nil {
		return false, err
	}
	c.savedKey = append(c.savedKey[:0], k...)
	c.releasePages()
	c.state = cursorRequireSeek
	return true, nil
}

// trip ends the cursor (sqlite3BtreeTripAllCursors, btree.c:4467): its
// pages are released and every use reports err. The position is saved
// first, so that the rollback of the drop that tripped it can revive it;
// a position that cannot be saved is lost.
func (c *Cursor) trip(err error, seq uint64) {
	if _, serr := c.savePosition(); serr != nil {
		c.releasePages()
		c.clearSaved()
	}
	c.faultErr = err
	c.faultSeq = seq
	c.state = cursorFault
}

// fault ends the cursor for good without saving its position: the
// CURSOR_FAULT branch of sqlite3BtreeTripAllCursors (sqlite3BtreeClearCursor,
// then eState = CURSOR_FAULT, btree.c:4484-4486), its pages released
// (btreeReleaseAllCursorPages, btree.c:4488). Every use reports err.
func (c *Cursor) fault(err error) {
	c.releasePages()
	c.clearSaved()
	c.faultErr = err
	c.faultSeq = 0
	c.state = cursorFault
}

// fail is the error exit of a move that left the cursor without a
// position it can be saved from: the cursor is ended with err, and
// reports it from then on.
func (c *Cursor) fail(err error) error {
	c.trip(err, 0)
	return c.halt(err)
}

// halt is the error exit of a call on a write transaction's cursor: when
// the call left the transaction in the error state, the transaction's
// cursors are ended (pager.halt). A faulted cursor reports its fault
// through it too. It returns err.
func (c *Cursor) halt(err error) error {
	if c.linked {
		c.bt.pager.halt()
	}
	return err
}

// revive brings back a cursor the drop of its tree tripped, as the drop
// is rolled back: it stands on its saved key again, or is exhausted as it
// was.
func (c *Cursor) revive() {
	c.faultErr = nil
	c.faultSeq = 0
	if len(c.savedKey) > 0 {
		c.state = cursorRequireSeek
	} else {
		c.state = cursorInvalid
	}
}

// restorePosition seeks a saved cursor back to its key
// (btreeRestoreCursorPosition, btree.c:896). The key found again: the
// cursor stands on it. Gone: the cursor stands on the entry after it, or
// on the last entry when none follows, and cursorSkipNext records the
// side, so that the move onward in that direction yields that entry
// without stepping. A skipNext kept from an earlier restore stays unless
// the seek sets one. A seek that fails ends the cursor. A faulted cursor
// reports its fault (halt).
func (c *Cursor) restorePosition() error {
	switch c.state {
	case cursorRequireSeek:
	case cursorFault:
		return c.halt(c.faultErr)
	default:
		return nil
	}
	skip := c.skipNext
	key := c.savedKey
	if err := c.seek(key); err != nil {
		return c.fail(err)
	}
	if c.state == cursorValid {
		k, err := c.Key()
		if err != nil {
			return c.fail(err)
		}
		if !bytes.Equal(k, key) {
			skip = 1
		}
	} else {
		if err := c.last(); err != nil {
			return c.fail(err)
		}
		if c.state == cursorValid {
			skip = -1
		}
	}
	if skip != 0 && c.state == cursorValid {
		c.skipNext = skip
		c.state = cursorSkipNext
	}
	c.savedKey = c.savedKey[:0]
	return nil
}

// restored is the check every move and read begins with
// (restoreCursorPosition, btree.c:922): nil once the cursor stands on its
// saved key or its neighbour.
func (c *Cursor) restored() error {
	if c.state < cursorRequireSeek {
		return nil
	}
	return c.restorePosition()
}

// First positions the cursor at the first (smallest) key.
func (c *Cursor) First() error {
	if c.bt.writable && !c.gated {
		return c.gatedMove((*Cursor).First)
	}
	if c.state == cursorFault {
		return c.halt(c.faultErr)
	}
	c.clearSaved()
	if err := c.first(); err != nil {
		c.releasePages()
		return c.halt(err)
	}
	return nil
}

// DRIFT: descent omits moveToChild's per-child nCell>=1 corruption guard See docs/btree/NOTES.md#drift-11-movetochild-child-page-ncell-greater-than-equal-one-descent-
func (c *Cursor) first() error {
	c.releasePages()
	c.stack = c.stack[:0]
	c.state = cursorInvalid

	pg, err := c.bt.getPage(c.bt.rootPage)
	if err != nil {
		return err
	}

	// Descend to leftmost leaf (mirrors SQLite's moveToLeftmost via moveToChild).
	for pg.header.isInterior() {
		if pg.header.cellCount == 0 {
			// 0-cell interior: page 1 only — the tree lives under rightChild
			// (see searchInteriorPage); anywhere else
			// it is corruption. Mirrors moveToRoot (btree.c:5606-5613). cellIdx
			// 0 == cellCount is the rightChild position, matching Next/Prev
			// frame semantics; descendChild rejects rightChild==0.
			if pg.pgno != 1 {
				c.bt.pager.releasePage(pg)
				return ErrCorrupt
			}
			if len(c.stack) >= btCursorMaxDepth-1 {
				c.bt.pager.releasePage(pg)
				return ErrCorrupt
			}
			c.stack = append(c.stack, cursorFrame{pgno: pg.pgno, cellIdx: 0})
			childPgno := pg.header.rightChild
			c.bt.pager.releasePage(pg)
			pg, err = c.bt.descendChild(childPgno)
			if err != nil {
				return err
			}
			continue
		}
		if len(c.stack) >= btCursorMaxDepth-1 {
			c.bt.pager.releasePage(pg)
			return ErrCorrupt
		}
		c.stack = append(c.stack, cursorFrame{pgno: pg.pgno, cellIdx: 0})
		off := int(pg.getCellOffset(0))
		if off+4 > len(pg.data) {
			c.bt.pager.releasePage(pg)
			return ErrCorrupt
		}
		childPgno := binary.BigEndian.Uint32(pg.data[off : off+4])
		c.bt.pager.releasePage(pg)

		pg, err = c.bt.descendChild(childPgno)
		if err != nil {
			return err
		}
	}

	if pg.header.cellCount > 0 {
		c.stack = append(c.stack, cursorFrame{pgno: pg.pgno, cellIdx: 0, pg: pg})
		c.state = cursorValid
	} else {
		c.bt.pager.releasePage(pg)
	}
	return nil
}

// Last positions the cursor at the last (largest) key.
func (c *Cursor) Last() error {
	if c.bt.writable && !c.gated {
		return c.gatedMove((*Cursor).Last)
	}
	if c.state == cursorFault {
		return c.halt(c.faultErr)
	}
	c.clearSaved()
	if err := c.last(); err != nil {
		c.releasePages()
		return c.halt(err)
	}
	return nil
}

// DRIFT: descent omits moveToChild's per-child nCell>=1 corruption guard See docs/btree/NOTES.md#drift-11-movetochild-child-page-ncell-greater-than-equal-one-descent-
func (c *Cursor) last() error {
	c.releasePages()
	c.stack = c.stack[:0]
	c.state = cursorInvalid

	pg, err := c.bt.getPage(c.bt.rootPage)
	if err != nil {
		return err
	}

	// Descend to rightmost leaf (mirrors SQLite's moveToRightmost via moveToChild).
	for pg.header.isInterior() {
		n := int(pg.header.cellCount)
		// 0-cell interior: page 1 only (see Cursor.First / moveToRoot,
		// btree.c:5606-5613). The rightChild descent below already routes it.
		if n == 0 && pg.pgno != 1 {
			c.bt.pager.releasePage(pg)
			return ErrCorrupt
		}
		if len(c.stack) >= btCursorMaxDepth-1 {
			c.bt.pager.releasePage(pg)
			return ErrCorrupt
		}
		c.stack = append(c.stack, cursorFrame{pgno: pg.pgno, cellIdx: n})
		childPgno := pg.header.rightChild
		c.bt.pager.releasePage(pg)

		pg, err = c.bt.descendChild(childPgno)
		if err != nil {
			return err
		}
	}

	n := int(pg.header.cellCount)
	if n > 0 {
		c.stack = append(c.stack, cursorFrame{pgno: pg.pgno, cellIdx: n - 1, pg: pg})
		c.state = cursorValid
	} else {
		c.bt.pager.releasePage(pg)
	}
	return nil
}

// Seek positions the cursor at the first key >= the given key.
func (c *Cursor) Seek(key []byte) error {
	if c.bt.writable && !c.gated {
		return c.gatedSeek((*Cursor).Seek, key)
	}
	if c.state == cursorFault {
		return c.halt(c.faultErr)
	}
	c.clearSaved()
	if err := c.seek(key); err != nil {
		c.releasePages()
		return c.halt(err)
	}
	return nil
}

// seek is Seek without the saved position cleared: restorePosition seeks
// the saved key itself.
// DRIFT: descent omits moveToChild's per-child nCell>=1 corruption guard See docs/btree/NOTES.md#drift-11-movetochild-child-page-ncell-greater-than-equal-one-descent-
// DRIFT: seek descent omits SQLite's per-page intKey/page-type consistency check See docs/btree/NOTES.md#drift-12-b-tree-kind-consistency-check-omitted-on-descent
func (c *Cursor) seek(key []byte) error {
	c.releasePages()
	c.stack = c.stack[:0]
	c.state = cursorInvalid

	pg, err := c.bt.getPage(c.bt.rootPage)
	if err != nil {
		return err
	}

	for pg.header.isInterior() {
		childPgno, cellIdx, serr := c.bt.searchInterior(pg, key)
		if serr != nil {
			c.bt.pager.releasePage(pg)
			return serr
		}
		if len(c.stack) >= btCursorMaxDepth-1 {
			c.bt.pager.releasePage(pg)
			return ErrCorrupt
		}
		c.stack = append(c.stack, cursorFrame{pgno: pg.pgno, cellIdx: cellIdx})
		c.bt.pager.releasePage(pg)

		pg, err = c.bt.descendChild(childPgno)
		if err != nil {
			return err
		}
	}

	idx, _, serr := c.bt.searchLeaf(pg, key)
	if serr != nil {
		c.bt.pager.releasePage(pg)
		return serr
	}
	if idx < int(pg.header.cellCount) {
		c.stack = append(c.stack, cursorFrame{pgno: pg.pgno, cellIdx: idx, pg: pg})
		c.state = cursorValid
	} else {
		// Need to go to next leaf via parent
		c.stack = append(c.stack, cursorFrame{pgno: pg.pgno, cellIdx: idx})
		c.bt.pager.releasePage(pg)
		return c.Next()
	}

	return nil
}

// leafKeyAt extracts the key at cell index idx from a leaf page without
// touching the pager. The returned slice points into the page buffer.
//
// A spilled cell keeps only nLocal payload bytes on the page, followed by the
// overflow page number, so a key that continues in the overflow chain cannot
// be sliced from the page: leafKeyAt returns errLeafKeySpilled and the caller
// takes the full-key path (leafFullKey). A key that lies entirely in the local
// part of a spilled cell (only the value overflows) is returned from the page.
//
// Matches indexCellCompare (btree.c:5952-5982), which compares the record in
// place only when it fits on the page and otherwise returns "do not attempt
// the optimization", so the already-positioned shortcut of
// sqlite3BtreeIndexMoveto (btree.c:6060-6081) falls back to the full descent.
// DRIFT: leafKeyAt serves a fully local key from a cell whose value spills; indexCellCompare declines any overflowing record See docs/btree/NOTES.md#drift-2026-11-05-leafkeyat-serves-a-local-key-from-a-value-spilling-cell
func leafKeyAt(pg *page, idx int, lim payloadLimits) ([]byte, error) {
	data := pg.data
	dataLen := len(data)
	off, err := pg.getCellOffsetSafe(idx)
	if err != nil {
		return nil, err
	}
	pos := int(off)
	if pos >= dataLen {
		return nil, ErrCorrupt
	}
	// Leaf cell: [varint(keyLen)] [varint(valLen)] [key||value...]
	var keyLen, valLen int
	if b := data[pos]; b < 0x80 {
		keyLen = int(b)
		pos++
	} else {
		kl, n, kerr := getVarintSafe(data[pos:])
		if kerr != nil || kl > uint64(payloadLimit) {
			return nil, ErrCorrupt
		}
		keyLen = int(kl)
		pos += n
	}
	if pos >= dataLen {
		return nil, ErrCorrupt
	}
	if b := data[pos]; b < 0x80 {
		valLen = int(b)
		pos++
	} else {
		vl, n, verr := getVarintSafe(data[pos:])
		if verr != nil || vl > uint64(payloadLimit) {
			return nil, ErrCorrupt
		}
		valLen = int(vl)
		pos += n
	}
	if !payloadFits(uint64(keyLen), uint64(valLen)) {
		return nil, ErrCorrupt
	}
	totalPayload := keyLen + valLen
	if totalPayload > lim.maxLocal {
		nLocal := localPayloadSize(totalPayload, lim)
		if pos+nLocal+overflowPtrSize > dataLen {
			return nil, ErrCorrupt
		}
		if keyLen > nLocal {
			return nil, errLeafKeySpilled
		}
	}
	end := pos + keyLen
	if end > dataLen {
		return nil, ErrCorrupt
	}
	return data[pos:end], nil
}

// SeekNear positions the cursor at the first key >= the given key.
// It optimises for the case where the target key falls within the currently
// pinned leaf page, avoiding a full root-to-leaf traversal.
func (c *Cursor) SeekNear(key []byte) error {
	if c.bt.writable && !c.gated {
		return c.gatedSeek((*Cursor).SeekNear, key)
	}
	// Fast path: check if key falls within the pinned leaf page. A saved or
	// tripped cursor pins none and takes the full seek.
	if c.state == cursorValid && len(c.stack) > 0 {
		leaf := &c.stack[len(c.stack)-1]
		if leaf.pg != nil {
			n := int(leaf.pg.header.cellCount)
			if n > 0 {
				lim := c.bt.leafLimits()
				firstKey, err := leafKeyAt(leaf.pg, 0, lim)
				if err != nil {
					// The key spills to an overflow chain (or the cell is
					// corrupt): the full seek reads it through leafFullKey.
					return c.Seek(key)
				}
				lastKey, err := leafKeyAt(leaf.pg, n-1, lim)
				if err != nil {
					return c.Seek(key)
				}
				if bytes.Compare(key, firstKey) >= 0 && bytes.Compare(key, lastKey) <= 0 {
					idx, _, serr := c.bt.searchLeaf(leaf.pg, key)
					if serr != nil {
						return c.halt(serr)
					}
					leaf.cellIdx = idx
					if idx < n {
						c.state = cursorValid
					} else {
						return c.Next()
					}
					return nil
				}
			}
		}
	}
	// Slow path: full traversal from root.
	return c.Seek(key)
}

// SeekExact positions the cursor at the entry matching key exactly.
// Returns ErrKeyNotFound if the key does not exist.
func (c *Cursor) SeekExact(key []byte) error {
	if c.bt.writable && !c.gated {
		return c.gatedSeek((*Cursor).SeekExact, key)
	}
	if err := c.SeekNear(key); err != nil {
		return err
	}
	if c.state != cursorValid {
		return ErrKeyNotFound
	}
	eq, err := c.currentKeyEqual(key)
	if err != nil {
		return err
	}
	if !eq {
		return ErrKeyNotFound
	}
	return nil
}

// AppendValueByKey seeks an exact key and appends its value bytes into buf.
// It combines seek, exact-match check, and value extraction in one path,
// allowing cursor-based callers to avoid extra key/value parsing work.
// DRIFT: an API with no SQLite counterpart. See docs/btree/NOTES.md#drift-115-cursor-skip-and-appendvaluebykey-new-apis-beyond-sqlite-surf
func (c *Cursor) AppendValueByKey(key []byte, buf []byte) ([]byte, error) {
	if c.bt.writable && !c.gated {
		return c.gatedAppendValueByKey(key, buf)
	}
	if err := c.SeekNear(key); err != nil {
		return buf, err
	}
	if c.state != cursorValid {
		return buf, ErrKeyNotFound
	}
	eq, err := c.currentKeyEqual(key)
	if err != nil {
		return buf, err
	}
	if !eq {
		return buf, ErrKeyNotFound
	}

	frame := &c.stack[len(c.stack)-1]
	if frame.pg == nil {
		return buf, ErrCorrupt
	}
	lim := c.bt.leafLimits()
	off, oerr := frame.pg.getCellOffsetSafe(frame.cellIdx)
	if oerr != nil {
		return buf, oerr
	}
	cell, _, cerr := parseLeafCellWithSize(frame.pg.data, int(off), lim)
	if cerr != nil {
		return buf, cerr
	}
	if cell.overflowPg != 0 {
		// Fall back to full value reconstruction for overflow payloads.
		v, verr := c.Value()
		if verr != nil {
			return buf, verr
		}
		return append(buf, v...), nil
	}
	return append(buf, cell.value...), nil
}

// currentKeyEqual checks whether the cursor's current key is equal to key.
// Fast path uses in-page key extraction; a key that spills to an overflow
// chain (or a corrupt cell) falls back to Key().
func (c *Cursor) currentKeyEqual(key []byte) (bool, error) {
	frame := &c.stack[len(c.stack)-1]
	if frame.pg == nil {
		return false, ErrCorrupt
	}
	if k, err := leafKeyAt(frame.pg, frame.cellIdx, c.bt.leafLimits()); err == nil {
		return bytes.Equal(k, key), nil
	}
	k, err := c.Key()
	if err != nil {
		return false, err
	}
	return bytes.Equal(k, key), nil
}

// Key returns the current key.
// For non-overflow cells, the returned slice points directly into the pinned
// page buffer and is valid until the next cursor movement, a write of the
// transaction to the tree (which saves the cursor), or Close().
// For overflow cells where the key spills, a new slice is allocated.
func (c *Cursor) Key() ([]byte, error) {
	if c.bt.writable && !c.gated && !c.readsPinnedLeaf() {
		return c.gatedKey()
	}
	if err := c.restored(); err != nil {
		return nil, err
	}
	if c.state != cursorValid {
		return nil, ErrKeyNotFound
	}
	frame := &c.stack[len(c.stack)-1]
	if frame.pg == nil {
		return nil, ErrCorrupt
	}

	off, oerr := frame.pg.getCellOffsetSafe(frame.cellIdx)
	if oerr != nil {
		return nil, oerr
	}
	lim := c.bt.leafLimits()
	if c.bt.writable && !c.gated && leafKeySpills(frame.pg.data, int(off), lim) {
		// The key's overflow chain is read through the pager: a call of the
		// write transaction (readsPinnedLeaf).
		return c.gatedKey()
	}
	// A read of the key bounds the key only (leafFullKey); Value tests the
	// value's declared length. A SQLite table cursor likewise reads the
	// rowid of a row whose payload is corrupt (sqlite3BtreeIntegerKey
	// returns the parsed nKey, btree.c:4917-4923).
	k, err := leafFullKey(frame.pg.data, int(off), lim, c.bt.pager, c.bt.walMaxFrame, c.bt.cache)
	if err != nil {
		return nil, c.halt(err)
	}
	return k, nil
}

// KeyLocal returns the part of the current key that its leaf holds, and the
// key's length: the whole key unless it spills to an overflow chain, which
// KeyLocal does not read. A cursor whose position was saved is restored
// first, by a seek that compares whole keys, a spilled one's overflow pages
// included. The slice points into the pinned page buffer and is valid as
// long as Key's is.
// Matches sqlite3BtreePayloadFetch (btree.c:5428) with
// sqlite3BtreePayloadSize (btree.c:4958).
func (c *Cursor) KeyLocal() (local []byte, size int, err error) {
	if c.bt.writable && !c.gated && !c.readsPinnedLeaf() {
		return c.gatedKeyLocal()
	}
	if err := c.restored(); err != nil {
		return nil, 0, err
	}
	if c.state != cursorValid {
		return nil, 0, ErrKeyNotFound
	}
	frame := &c.stack[len(c.stack)-1]
	if frame.pg == nil {
		return nil, 0, ErrCorrupt
	}
	off, oerr := frame.pg.getCellOffsetSafe(frame.cellIdx)
	if oerr != nil {
		return nil, 0, oerr
	}
	if local, size, err = leafLocalKey(frame.pg.data, int(off), c.bt.leafLimits()); err != nil {
		return nil, 0, c.halt(err)
	}
	return local, size, nil
}

// Value returns the current value.
// For non-overflow values, the returned slice points directly into the pinned
// page buffer and is valid until the next cursor movement, a write of the
// transaction to the tree (which saves the cursor), or Close().
// For overflow values, a new slice is allocated and returned.
func (c *Cursor) Value() ([]byte, error) {
	if c.bt.writable && !c.gated && !c.readsPinnedLeaf() {
		return c.gatedValue()
	}
	if err := c.restored(); err != nil {
		return nil, err
	}
	if c.state != cursorValid {
		return nil, ErrKeyNotFound
	}

	frame := &c.stack[len(c.stack)-1]
	if frame.pg == nil {
		return nil, ErrCorrupt
	}

	lim := c.bt.leafLimits()
	off, oerr := frame.pg.getCellOffsetSafe(frame.cellIdx)
	if oerr != nil {
		return nil, oerr
	}
	cell, _, cerr := parseLeafCellWithSize(frame.pg.data, int(off), lim)
	if cerr != nil {
		return nil, cerr
	}

	if cell.overflowPg != 0 {
		// The overflow chain is read through the pager: a call of the
		// write transaction (readsPinnedLeaf).
		if c.bt.writable && !c.gated {
			return c.gatedValue()
		}
		// Unified payload format: read keyLen, valLen from header varints,
		// compute nLocal, then reconstruct the full value.
		pos := int(off)
		keyLen, kn, verr := getVarintSafe(frame.pg.data[pos:])
		if verr != nil {
			return nil, ErrCorrupt
		}
		pos += kn
		valLen, vn, verr := getVarintSafe(frame.pg.data[pos:])
		if verr != nil {
			return nil, ErrCorrupt
		}
		pos += vn

		totalPayload := int(keyLen) + int(valLen)
		nLocal := localPayloadSize(totalPayload, lim)
		localKeyBytes := min(nLocal, int(keyLen))
		localValBytes := nLocal - localKeyBytes
		keyOverflow := int(keyLen) - localKeyBytes
		valOverflow := int(valLen) - localValBytes

		// Allocate full value buffer and copy local portion
		if !payloadInFile(c.bt.pager, c.bt.cache, totalPayload) {
			return nil, ErrCorrupt
		}
		fullVal := make([]byte, int(valLen))
		if localValBytes > 0 {
			copy(fullVal, cell.value)
		}

		// Read overflow value bytes directly into destination,
		// skipping key overflow bytes. No intermediate buffer needed.
		if valOverflow > 0 {
			err := c.bt.pager.readOverflowAt(
				cell.overflowPg, keyOverflow, valOverflow,
				fullVal[localValBytes:], c.bt.walMaxFrame, c.bt.cache,
			)
			if err != nil {
				return nil, c.halt(err)
			}
		}
		return fullVal, nil
	}

	return cell.value, nil
}

// AppendValue appends the current value to buf and returns the extended buffer.
// For non-overflow values, appends the on-page bytes (one copy into buf).
// For overflow values, reads directly into buf with no intermediate allocation,
// matching SQLite's accessPayload() offset approach.
func (c *Cursor) AppendValue(buf []byte) ([]byte, error) {
	if c.bt.writable && !c.gated && !c.readsPinnedLeaf() {
		return c.gatedAppendValue(buf)
	}
	if err := c.restored(); err != nil {
		return buf, err
	}
	if c.state != cursorValid {
		return buf, ErrKeyNotFound
	}

	frame := &c.stack[len(c.stack)-1]
	if frame.pg == nil {
		return buf, ErrCorrupt
	}

	lim := c.bt.leafLimits()
	off, oerr := frame.pg.getCellOffsetSafe(frame.cellIdx)
	if oerr != nil {
		return buf, oerr
	}
	cell, _, cerr := parseLeafCellWithSize(frame.pg.data, int(off), lim)
	if cerr != nil {
		return buf, cerr
	}

	if cell.overflowPg != 0 {
		// The overflow chain is read through the pager: a call of the
		// write transaction (readsPinnedLeaf). buf is untouched so far.
		if c.bt.writable && !c.gated {
			return c.gatedAppendValue(buf)
		}
		pos := int(off)
		keyLen, kn, verr := getVarintSafe(frame.pg.data[pos:])
		if verr != nil {
			return buf, ErrCorrupt
		}
		pos += kn
		valLen, vn, verr := getVarintSafe(frame.pg.data[pos:])
		if verr != nil {
			return buf, ErrCorrupt
		}
		_ = vn

		totalPayload := int(keyLen) + int(valLen)
		nLocal := localPayloadSize(totalPayload, lim)
		localKeyBytes := min(nLocal, int(keyLen))
		localValBytes := nLocal - localKeyBytes
		keyOverflow := int(keyLen) - localKeyBytes
		valOverflow := int(valLen) - localValBytes

		// Grow buf to hold the full value
		if !payloadInFile(c.bt.pager, c.bt.cache, totalPayload) {
			return buf, ErrCorrupt
		}
		start := len(buf)
		buf = slices.Grow(buf, int(valLen))[:start+int(valLen)]
		fullVal := buf[start:]

		// Copy local value portion from the page
		if localValBytes > 0 {
			copy(fullVal, cell.value)
		}

		// Read overflow value bytes directly into destination, skipping key overflow
		if valOverflow > 0 {
			err := c.bt.pager.readOverflowAt(
				cell.overflowPg, keyOverflow, valOverflow,
				fullVal[localValBytes:], c.bt.walMaxFrame, c.bt.cache,
			)
			if err != nil {
				return buf[:start], c.halt(err)
			}
		}
		return buf, nil
	}

	return append(buf, cell.value...), nil
}

// Next advances the cursor to the next key in order. A saved cursor is
// restored first; one that landed after its saved key stands on the next
// key already and does not step (btreeNext, btree.c:6315).
// An invalid cursor with no frames is exhausted; one with frames (a seek
// past a leaf's last entry) continues from them.
// DRIFT: B+tree (leaf-only keys) drops interior-cell positions that SQLite B-tree visits See docs/btree/NOTES.md#drift-14-b-plus-tree-traversal-drops-interior-cell-keys-versus-sqlite
func (c *Cursor) Next() error {
	if c.bt.writable && !c.gated {
		// A step within the pinned leaf moves the cursor's index on that
		// leaf and reads nothing else, so it runs outside the gate, as a
		// Key does (readsPinnedLeaf); a step off the leaf takes the gate.
		// sqlite3BtreeNext too steps within a leaf without btreeNext
		// (btree.c:6376-6383).
		if c.readsPinnedLeaf() && len(c.stack) > 0 {
			frame := &c.stack[len(c.stack)-1]
			if frame.pg != nil && frame.cellIdx+1 < int(frame.pg.header.cellCount) {
				frame.cellIdx++
				return nil
			}
		}
		return c.gatedNext()
	}
	if c.state != cursorValid {
		if err := c.restored(); err != nil {
			return err
		}
		if c.state == cursorSkipNext {
			c.state = cursorValid
			if c.skipNext > 0 {
				c.skipNext = 0
				return nil
			}
			c.skipNext = 0
		} else if len(c.stack) == 0 {
			return nil
		}
	}

	for len(c.stack) > 0 {
		frame := &c.stack[len(c.stack)-1]

		// Leaf frame: the page is pinned in frame.pg.
		if frame.pg != nil {
			if frame.cellIdx+1 < int(frame.pg.header.cellCount) {
				frame.cellIdx++
				c.state = cursorValid
				return nil
			}
			// Past end of this leaf. The ctx is polled here, once per leaf,
			// while the cursor still stands on the leaf's last entry: a ctx
			// that has ended fails the move and leaves the cursor there.
			if c.ctx != nil {
				if err := c.ctx.Err(); err != nil {
					return err
				}
			}
			// Release pinned page, pop frame, go up.
			c.bt.pager.releasePage(frame.pg)
			frame.pg = nil
			c.stack = c.stack[:len(c.stack)-1]
			continue
		}

		// Interior frame: re-acquire page to read child pointers.
		pg, err := c.bt.getPage(frame.pgno)
		if err != nil {
			return c.fail(err)
		}

		frame.cellIdx++
		var childPgno uint32
		if frame.cellIdx < int(pg.header.cellCount) {
			off := int(pg.getCellOffset(frame.cellIdx))
			if off+4 > len(pg.data) {
				c.bt.pager.releasePage(pg)
				return c.fail(ErrCorrupt)
			}
			childPgno = binary.BigEndian.Uint32(pg.data[off : off+4])
		} else if frame.cellIdx == int(pg.header.cellCount) {
			childPgno = pg.header.rightChild
		} else {
			c.bt.pager.releasePage(pg)
			c.stack = c.stack[:len(c.stack)-1]
			continue
		}

		c.bt.pager.releasePage(pg)

		// Descend to leftmost leaf of child (mirrors SQLite's moveToLeftmost).
		childPg, err := c.bt.getPage(childPgno)
		if err != nil {
			return c.fail(err)
		}
		for childPg.header.isInterior() {
			if childPg.header.cellCount == 0 {
				break
			}
			if len(c.stack) >= btCursorMaxDepth-1 {
				c.bt.pager.releasePage(childPg)
				return c.fail(ErrCorrupt)
			}
			c.stack = append(c.stack, cursorFrame{pgno: childPg.pgno, cellIdx: 0})
			off := int(childPg.getCellOffset(0))
			if off+4 > len(childPg.data) {
				c.bt.pager.releasePage(childPg)
				return c.fail(ErrCorrupt)
			}
			nextPgno := binary.BigEndian.Uint32(childPg.data[off : off+4])
			c.bt.pager.releasePage(childPg)
			childPg, err = c.bt.getPage(nextPgno)
			if err != nil {
				return c.fail(err)
			}
		}

		if childPg.header.cellCount > 0 {
			c.stack = append(c.stack, cursorFrame{pgno: childPg.pgno, cellIdx: 0, pg: childPg})
			c.state = cursorValid
			return nil
		}
		c.bt.pager.releasePage(childPg)
	}

	c.state = cursorInvalid
	return nil
}

// Previous moves the cursor to the previous key in order. A saved cursor
// is restored first; one that landed before its saved key stands on the
// previous key already and does not step (btreePrevious, btree.c:6409).
// Modeled after sqlite3BtreePrevious / btreePrevious in btree.c.
// The logic mirrors Next() but in reverse: on a leaf we decrement the cell
// index; on an interior page we descend into the previous child's rightmost
// leaf.
func (c *Cursor) Previous() error {
	if c.bt.writable && !c.gated {
		// A step within the pinned leaf runs outside the gate, as in Next
		// (sqlite3BtreePrevious, btree.c:6467-6474).
		if c.readsPinnedLeaf() && len(c.stack) > 0 {
			frame := &c.stack[len(c.stack)-1]
			if frame.pg != nil && frame.cellIdx > 0 {
				frame.cellIdx--
				return nil
			}
		}
		return c.gatedPrevious()
	}
	if c.state != cursorValid {
		if err := c.restored(); err != nil {
			return err
		}
		if c.state == cursorSkipNext {
			c.state = cursorValid
			if c.skipNext < 0 {
				c.skipNext = 0
				return nil
			}
			c.skipNext = 0
		} else if len(c.stack) == 0 {
			return nil
		}
	}

	for len(c.stack) > 0 {
		frame := &c.stack[len(c.stack)-1]

		// Leaf frame: the page is pinned in frame.pg.
		if frame.pg != nil {
			if frame.cellIdx > 0 {
				frame.cellIdx--
				c.state = cursorValid
				return nil
			}
			// Past the beginning of this leaf: the ctx poll of Next, mirrored.
			if c.ctx != nil {
				if err := c.ctx.Err(); err != nil {
					return err
				}
			}
			// Release pinned page, pop, go up.
			c.bt.pager.releasePage(frame.pg)
			frame.pg = nil
			c.stack = c.stack[:len(c.stack)-1]
			continue
		}

		// Interior frame: re-acquire page to read child pointers.
		pg, err := c.bt.getPage(frame.pgno)
		if err != nil {
			return c.fail(err)
		}

		// Descend to the previous child's rightmost leaf.
		frame.cellIdx--
		if frame.cellIdx < 0 {
			// No more children to the left at this interior level — pop up
			c.bt.pager.releasePage(pg)
			c.stack = c.stack[:len(c.stack)-1]
			continue
		}

		// Get the child page at the (decremented) cellIdx position.
		var childPgno uint32
		if frame.cellIdx < int(pg.header.cellCount) {
			off := int(pg.getCellOffset(frame.cellIdx))
			if off+4 > len(pg.data) {
				c.bt.pager.releasePage(pg)
				return c.fail(ErrCorrupt)
			}
			childPgno = binary.BigEndian.Uint32(pg.data[off : off+4])
		} else if frame.cellIdx == int(pg.header.cellCount) {
			childPgno = pg.header.rightChild
		} else {
			c.bt.pager.releasePage(pg)
			c.stack = c.stack[:len(c.stack)-1]
			continue
		}

		c.bt.pager.releasePage(pg)

		// Descend to the rightmost leaf of this child subtree (mirrors SQLite's moveToRightmost).
		childPg, err := c.bt.getPage(childPgno)
		if err != nil {
			return c.fail(err)
		}
		for childPg.header.isInterior() {
			n := int(childPg.header.cellCount)
			if n == 0 {
				break
			}
			if len(c.stack) >= btCursorMaxDepth-1 {
				c.bt.pager.releasePage(childPg)
				return c.fail(ErrCorrupt)
			}
			// Push frame pointing to the rightChild position (cellIdx = n)
			c.stack = append(c.stack, cursorFrame{pgno: childPg.pgno, cellIdx: n})
			nextPgno := childPg.header.rightChild
			c.bt.pager.releasePage(childPg)
			childPg, err = c.bt.getPage(nextPgno)
			if err != nil {
				return c.fail(err)
			}
		}

		n := int(childPg.header.cellCount)
		if n > 0 {
			// Position at the last cell of this leaf
			c.stack = append(c.stack, cursorFrame{pgno: childPg.pgno, cellIdx: n - 1, pg: childPg})
			c.state = cursorValid
			return nil
		}
		c.bt.pager.releasePage(childPg)
	}

	c.state = cursorInvalid
	return nil
}

// Skip advances the cursor forward by n positions.
// Within a leaf page, this is an O(1) cellIdx bump. Page transitions
// only happen at leaf boundaries, so skipping N entries costs
// O(N / entries_per_page) page transitions instead of O(N) Next() calls.
// A restored cursor that landed after its saved key has taken the first
// step already.
func (c *Cursor) Skip(n int) error {
	if c.bt.writable && !c.gated {
		return c.gatedSkip((*Cursor).Skip, n)
	}
	if n <= 0 {
		return nil
	}
	if c.state != cursorValid {
		if err := c.restored(); err != nil {
			return err
		}
		if c.state == cursorSkipNext {
			c.state = cursorValid
			if c.skipNext > 0 {
				n--
			}
			c.skipNext = 0
		}
	}
	for n > 0 && c.state == cursorValid {
		frame := &c.stack[len(c.stack)-1]
		if frame.pg == nil {
			return ErrCorrupt
		}

		cellCount := int(frame.pg.header.cellCount)
		remaining := cellCount - frame.cellIdx - 1 // entries after current on this page

		if remaining >= n {
			frame.cellIdx += n
			return nil
		}

		// Skip all remaining on this page, then cross to next leaf via Next().
		n -= remaining + 1 // +1 for the current entry
		frame.cellIdx = cellCount - 1
		if err := c.Next(); err != nil {
			return err
		}
	}
	return nil
}

// SkipBackward moves the cursor backward by n positions.
// Mirror of Skip for reverse traversal.
func (c *Cursor) SkipBackward(n int) error {
	if c.bt.writable && !c.gated {
		return c.gatedSkip((*Cursor).SkipBackward, n)
	}
	if n <= 0 {
		return nil
	}
	if c.state != cursorValid {
		if err := c.restored(); err != nil {
			return err
		}
		if c.state == cursorSkipNext {
			c.state = cursorValid
			if c.skipNext < 0 {
				n--
			}
			c.skipNext = 0
		}
	}
	for n > 0 && c.state == cursorValid {
		frame := &c.stack[len(c.stack)-1]
		if frame.pg == nil {
			return ErrCorrupt
		}

		canRewind := frame.cellIdx // entries before current on this page

		if canRewind >= n {
			frame.cellIdx -= n
			return nil
		}

		// Skip all remaining on this page, then cross to prev leaf via Previous().
		n -= canRewind + 1 // +1 for the current entry
		frame.cellIdx = 0
		if err := c.Previous(); err != nil {
			return err
		}
	}
	return nil
}

// Valid returns true if the cursor is positioned at a valid entry. A saved
// cursor is not, until its next move or read restores it.
func (c *Cursor) Valid() bool {
	return c.state == cursorValid
}

// CountUntil counts entries from the current position until the end key,
// using page-level batch counting to avoid per-entry key extraction.
// The cursor must be positioned at or after the start of the range.
// After this call, the cursor is positioned past the end key (or invalid).
func (c *Cursor) CountUntil(endKey []byte, endInclusive bool) (int, error) {
	if c.bt.writable && !c.gated {
		return c.gatedCountUntil(endKey, endInclusive)
	}
	count := 0
	lim := c.bt.leafLimits()

	if c.state != cursorValid {
		// A restored cursor counts from its saved key: landed after it, the
		// entry it stands on is the first; before it, the first is the next.
		if err := c.restored(); err != nil {
			return 0, err
		}
		if c.state == cursorSkipNext {
			c.state = cursorValid
			skip := c.skipNext
			c.skipNext = 0
			if skip < 0 {
				if err := c.Next(); err != nil {
					return 0, err
				}
			}
		}
	}
	for c.state == cursorValid {
		frame := &c.stack[len(c.stack)-1]
		if frame.pg == nil {
			return count, ErrCorrupt
		}

		cellCount := int(frame.pg.header.cellCount)
		if frame.cellIdx >= cellCount {
			// Shouldn't happen for valid cursor, advance
			if err := c.Next(); err != nil {
				return count, err
			}
			continue
		}

		remaining := cellCount - frame.cellIdx

		if len(endKey) > 0 && remaining > 1 {
			// Batch optimization: check last entry on page against end bound.
			// If it's within bounds, count all remaining entries at once.
			lastIdx := cellCount - 1
			lastOff, oerr := frame.pg.getCellOffsetSafe(lastIdx)
			if oerr != nil {
				return count, oerr
			}
			lastCell, _, cerr := parseLeafCellWithSize(frame.pg.data, int(lastOff), lim)

			// A last cell that does not parse whole is left to the
			// per-entry path, which reads keys only (Cursor.Key), as
			// SeekNear's and currentKeyEqual's fast paths fall back on a
			// leafKeyAt error.
			if cerr == nil && lastCell.overflowPg == 0 {
				cmp := bytes.Compare(lastCell.key, endKey)
				if cmp < 0 || (cmp == 0 && endInclusive) {
					// All remaining entries on this page are within bounds
					count += remaining
					// Advance past this page
					frame.cellIdx = cellCount - 1
					if err := c.Next(); err != nil {
						return count, err
					}
					continue
				}
			}
		}

		// End bound is on this page (or single entry left, or overflow key)
		// Fall back to per-entry counting
		k, kerr := c.Key()
		if kerr != nil {
			return count, kerr
		}
		if len(endKey) > 0 {
			cmp := bytes.Compare(k, endKey)
			if cmp > 0 || (cmp == 0 && !endInclusive) {
				c.state = cursorInvalid
				return count, nil
			}
		}
		count++
		if err := c.Next(); err != nil {
			return count, err
		}
	}
	return count, nil
}

// childCells returns the number of cells of the page a child pointer leads to.
func (c *Cursor) childCells(pgno uint32) (int, error) {
	pg, err := c.bt.descendChild(pgno)
	if err != nil {
		return 0, err
	}
	defer c.bt.pager.releasePage(pg)
	return int(pg.header.cellCount), nil
}

// lastLeavesRank returns the rank (0..1) of a key among the entries under the
// parent of the tree's last two leaves, which has n cells. The key is in the leaf
// at slot, after the share within of its entries. The last two leaves hold cnt
// entries and weigh as much as they hold, against the fuller of the two; the
// leaves before them weigh one each.
func lastLeavesRank(slot, n int, within float64, cnt [2]int) float64 {
	full := float64(max(cnt[0], cnt[1]))
	w0, w1 := float64(cnt[0])/full, float64(cnt[1])/full
	before := float64(n - 1)
	pos := float64(slot) + within
	switch slot {
	case n - 1:
		pos = before + within*w0
	case n:
		pos = before + w0 + within*w1
	}
	return pos / (before + w0 + w1)
}

// keyRank returns the approximate fraction (0..1) of the tree's entries that sort
// strictly before key, interpolated from the pages on the way to it. It is
// any-store's own: SQLite estimates a range from ANALYZE data or by constants. At
// each interior node it takes the descended child index over the child count, weighted
// by the product of the ancestors' inverse fanouts; the leaf contributes its
// in-page position. This assumes uniform fanout (each child subtree holds roughly
// the same number of entries) — exact subtree counts are not stored.
//
// The last two leaves of the tree are weighed by their cell counts instead:
// appends fill a leaf before they start the next one (balance_quick), so the
// last leaf can hold a single entry, and the newest entries are what a range
// often asks for. Every key under the parent of these two gets the same weights,
// so that the ranks keep the order of the keys.
//
// Because a self-balancing B-tree devotes pages in proportion to data density,
// the estimate tracks skew far better than a value-domain min/max interpolation
// would, and is more than accurate enough for the planner's "is this range
// selective enough to beat a full scan" decision. It reads one page per level
// (tree depth ≈ 3–5), exactly the pages a Seek touches, and up to two leaves
// more under the last parent of leaves, which in a tree of two levels is the
// root, so every key pays for them there; it holds no page across the call.
func (c *Cursor) keyRank(key []byte) (float64, error) {
	if c.state == cursorFault {
		return 0, c.faultErr
	}
	pg, err := c.bt.getPage(c.bt.rootPage)
	if err != nil {
		return 0, err
	}
	var r, weight float64 = 0, 1
	depth := 0
	// The page above the one reached: r and weight at it, the slot descended
	// through, and on the right edge of the tree its cells and last two children.
	var up, upWeight float64
	var nUp, slot int
	var tail [2]uint32
	edge := true // on the way down the right edge of the tree
	for pg.header.isInterior() {
		if depth >= btCursorMaxDepth {
			c.bt.pager.releasePage(pg)
			return 0, ErrCorrupt
		}
		depth++
		n := int(pg.header.cellCount)
		childPgno, cellIdx, serr := c.bt.searchInterior(pg, key)
		if serr != nil {
			c.bt.pager.releasePage(pg)
			return 0, serr
		}
		// fanout = n separators + the right child = n+1 children. cellIdx is the
		// number of children entirely to the left of the descended child.
		up, upWeight, nUp, slot = r, weight, 0, cellIdx
		if edge && n > 0 {
			nUp, tail[1] = n, pg.header.rightChild
			if tail[0], serr = pg.childAt(n - 1); serr != nil {
				c.bt.pager.releasePage(pg)
				return 0, serr
			}
		}
		edge = edge && cellIdx == n
		fanout := float64(n + 1)
		r += weight * float64(cellIdx) / fanout
		weight /= fanout
		c.bt.pager.releasePage(pg)
		if pg, err = c.bt.descendChild(childPgno); err != nil {
			return 0, err
		}
	}
	n := int(pg.header.cellCount)
	idx, _, serr := c.bt.searchLeaf(pg, key)
	leafPgno := pg.pgno
	c.bt.pager.releasePage(pg)
	if serr != nil {
		return 0, serr
	}
	var cnt [2]int // the cells of the last two leaves, under their parent
	if nUp > 0 {
		for i, pgno := range tail {
			if pgno == leafPgno {
				cnt[i] = n
			} else if cnt[i], err = c.childCells(pgno); err != nil {
				return 0, err
			}
		}
	}
	within := 0.0
	if n > 0 {
		within = float64(idx) / float64(n)
	}
	if cnt[0]+cnt[1] > 0 {
		r = up + upWeight*lastLeavesRank(slot, nUp, within, cnt)
	} else {
		r += weight * within
	}
	if r < 0 {
		r = 0
	} else if r > 1 {
		r = 1
	}
	return r, nil
}

// RangeFraction estimates the fraction (0..1) of the tree's entries whose key
// falls in the range [low, high), using B-tree page interpolation (see keyRank).
// A nil low means unbounded-below (-inf, fraction 0); a nil high means
// unbounded-above (+inf, fraction 1) — so one-sided ranges like {a:{$gt:v}} cost
// only a single descent. The result is the difference of the two ranks, clamped
// to [0,1]; bound inclusivity is ignored (an at-most-one-entry rounding the cost
// model does not care about). It does not move the cursor.
func (c *Cursor) RangeFraction(low, high []byte) (float64, error) {
	if c.bt.writable && !c.gated {
		return c.gatedRangeFraction(low, high)
	}
	var lo, hi float64 = 0, 1
	if len(low) > 0 {
		r, err := c.keyRank(low)
		if err != nil {
			return 0, c.halt(err)
		}
		lo = r
	}
	if len(high) > 0 {
		r, err := c.keyRank(high)
		if err != nil {
			return 0, c.halt(err)
		}
		hi = r
	}
	f := hi - lo
	if f < 0 {
		f = 0
	} else if f > 1 {
		f = 1
	}
	return f, nil
}

// NewCursor creates a new cursor for the B-tree.
// The btree data is copied into the Cursor to avoid a separate heap allocation.
// A writer's cursor joins the pager's cursor list (btreeCursor, btree.c:4741):
// the writes of its transaction save it. A reader's cursor reads a
// snapshot no write touches and runs on the reader's goroutine; it is
// never linked.
func (bt *btree) NewCursor() *Cursor {
	c := &Cursor{btData: *bt}
	c.bt = &c.btData
	c.stack = c.stackBuf[:0]
	if bt.writable {
		bt.pager.linkCursor(c)
	}
	return c
}
