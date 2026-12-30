package btree

// SQLite-compatible page format implementation.
//
// Database header (first 100 bytes of page 1):
//
//	Offset  Size  Description
//	0       16    Magic string "any-store v2 fmt" (dbMagicFmt), written with
//	              schema formats 6 and later. Schema format 5 files carry
//	              "any-store v2\000" (zero-padded to 16); the older
//	              "BTree format 1\000" (dbMagicV1) is accepted and rewritten
//	              as it by the next commit. A file never moves between the
//	              two families.
//	16      2     Page size in bytes
//	18      1     File format write version (2=WAL; above maxWriteVersion refused)
//	19      1     File format read version (2=WAL; above maxReadVersion refused)
//	20      1     Reserved space at end of each page
//	21      1     Max embedded payload fraction (must be 64)
//	22      1     Min embedded payload fraction (must be 32)
//	23      1     Leaf payload fraction (must be 32)
//	24      4     File change counter
//	28      4     Size of database in pages
//	32      4     First freelist trunk page
//	36      4     Total freelist pages
//	40      4     Schema cookie
//	44      4     Schema format number
//	48      4     Default page cache size
//	52      4     Largest root b-tree page (auto-vacuum/incremental-vacuum)
//	56      4     Database text encoding (1=UTF8, 2=UTF16le, 3=UTF16be)
//	60      4     User version
//	64      4     Incremental vacuum mode
//	68      4     Application ID
//	72      16    KDF salt (zero for unencrypted databases)
//	88      4     Reserved for expansion (must be zero)
//	92      4     Version-valid-for number
//	96      4     SQLite version number
//
// B-tree page header (immediately after DB header on page 1):
//
//	Offset  Size  Description
//	0       1     Page type flag (2=interior index, 5=interior table,
//	                              10=leaf index, 13=leaf table)
//	1       2     Offset to first free block
//	3       2     Number of cells on page
//	5       2     Offset to first byte of cell content area
//	7       1     Number of fragmented free bytes
//	8       4     Right-most child pointer (interior pages only)
//
// Cell format for table leaf pages:
//
//	varint   Total payload size
//	varint   Row ID (key)
//	payload  Actual data (may overflow to overflow pages)
//
// Cell format for table interior pages:
//
//	4 bytes  Left child page number
//	varint   Row ID (key)

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
)

const (
	// DefaultPageSize is the default database page size (4KB).
	DefaultPageSize = 4096

	// MinPageSize is the minimum allowed page size.
	MinPageSize = 512

	// MaxPageSize is the maximum allowed page size.
	MaxPageSize = 65536

	// dbHeaderSize is the size of the database file header on page 1.
	dbHeaderSize = 100
	// dbHeaderSaltOff is the offset of dbHeader.Salt in page 1.
	dbHeaderSaltOff = 72

	// Magic string identifying our database format.
	// dbMagicV2 is the header magic written by newly created databases. The magic
	// field is 16 bytes, so both constants are zero-padded to that width and the
	// whole field is compared on read — no byte of it goes unchecked.
	dbMagicV2 = "any-store v2\x00\x00\x00\x00"
	// dbMagicV1 is the magic used before the rename. It is still accepted so that
	// databases created by earlier v2 builds keep opening.
	dbMagicV1 = "BTree format 1\x00\x00"
	// dbMagicFmt marks a versioned header: the file's on-disk format is named by
	// the schema format field alone, which is 6 or later. It fills all 16 bytes,
	// so releases that know only the two magics above refuse such a file at the
	// header, before reading a page of it. It is the last magic: a later format
	// raises the schema format and keeps this one.
	dbMagicFmt = "any-store v2 fmt"
	// sqliteMagic is the header any-store v1 databases start with. Recognised
	// only so it can be reported distinctly; never accepted.
	sqliteMagic = "SQLite format 3\x00"

	// Page type flags (matching SQLite).
	pageTypeIntIdx  = 2  // Interior index b-tree page
	pageTypeIntTbl  = 5  // Interior table b-tree page
	pageTypeLeafIdx = 10 // Leaf index b-tree page
	pageTypeLeafTbl = 13 // Leaf table b-tree page

	// pageTypeFreelistTrunk marks a freelist trunk page.
	pageTypeFreelistTrunk = 0

	// maxEmbeddedPayloadFrac is the max fraction of page for embedded payload.
	maxEmbeddedPayloadFrac = 64

	// minEmbeddedPayloadFrac is the min fraction of page for embedded payload.
	minEmbeddedPayloadFrac = 32

	// leafPayloadFrac is the fraction of page for leaf payload.
	leafPayloadFrac = 32

	// minSchemaFormat and maxSchemaFormat bound the schema formats this binary
	// reads and writes. firstVersionedSchemaFormat is the first one written
	// under dbMagicFmt.
	minSchemaFormat            = 5
	maxSchemaFormat            = 6
	firstVersionedSchemaFormat = 6

	// schemaFormatTableLeaf is the schema format from which every leaf cell of
	// a file uses SQLite's table-leaf payload limit (tableLeafLimits). Files of
	// schema format 5 keep the index rule on their leaves.
	schemaFormatTableLeaf = 6

	// schemaFormatPage1OnChange is the schema format from which a commit
	// writes page 1 only when it has to (pager.commit): its header changed,
	// its content is dirty, or the commit has no other page to carry its
	// commit mark. Files of schema format 5 keep page 1 in every commit,
	// with the change counter that releases up to v2.4.x watch.
	schemaFormatPage1OnChange = 6

	// maxReadVersion and maxWriteVersion are the highest header version bytes
	// (offsets 19 and 18) this binary accepts, as in lockBtree (btree.c:3322-3327).
	maxReadVersion  = 2
	maxWriteVersion = 2

	// overflowPtrSize is the size of the overflow page pointer at the end
	// of a leaf cell that has overflowed.
	overflowPtrSize = 4
	// maxPayloadAlloc is the largest record, key and value together, in
	// bytes: 1 GiB. A cell read from disk that declares more is corruption
	// (the cap protects against a corrupted varint that decodes to an
	// absurd allocation), and Put refuses to write more; see payloadFits.
	maxPayloadAlloc = 1 << 30
)

// payloadLimit is maxPayloadAlloc. It is a variable only so that a test can
// lower it: what is written and what is read are held to the one value.
var payloadLimit = maxPayloadAlloc

// payloadFits reports whether a record with a key of keyLen bytes and a
// value of valLen bytes is within the record size limit: their sum is at
// most payloadLimit. It is the one rule of both sides. The cell parsers
// answer ErrCorrupt for a cell that fails it, so Put refuses such a record
// before it writes anything: a record that could be written and not read
// back would make its own file corrupt.
//
// The lengths are the 64-bit values a cell declares, tested before they are
// narrowed: on a 32-bit int a declared length of 1<<32+1 converts to 1. A
// pair that passes fits an int of either width, and so does its sum.
//
// SQLite draws its line above the b-tree: SQLITE_LIMIT_LENGTH
// (SQLITE_MAX_LENGTH, 1,000,000,000, sqliteLimit.h:24) is tested where a
// value or a record is built. In OP_MakeRecord the test runs only when the
// output register must grow to hold the record (vdbe.c:3690-3699); a record
// that fits the register's allocation is not tested, and sqlite3BtreeInsert
// only asserts its lengths (btree.c:9485, 9540). Put tests every record.
// DRIFT: a 1 GiB cap on key plus value, for the cell parsers and for Put; SQLite's parsers cap no payload length and its write limit is SQLITE_LIMIT_LENGTH, above the b-tree. See docs/btree/NOTES.md#old-drift-corruption-fixed-1gb-payload-cap-vs-npage-validation
func payloadFits(keyLen, valLen uint64) bool {
	limit := uint64(payloadLimit)
	// The sum is not formed: two 64-bit lengths can wrap it.
	return valLen <= limit && keyLen <= limit-valLen
}

// payloadInFile reports whether a payload of total bytes can be stored in the
// database as the reader sees it: no more than its page count times the page
// size. A reader that is about to allocate from a length a cell declares
// tests it first, so that a few damaged bytes in a small file cannot ask for
// a gigabyte before the overflow chain is found short. ~
// sqlite3VdbeMemFromBtree, which returns SQLITE_CORRUPT_BKPT when
// amt+offset > sqlite3BtreeMaxRecordSize, before it resizes the Mem
// (vdbemem.c:1428-1429), that size being pageSize*nPage (btree.c:4978-4982).
// The page count is the snapshot's for a reader (cache) and the live one for
// the writer, as readerDbSizeBound resolves it.
// DRIFT: a reader's page count is the pager's (readerDbSizeBound), not the page-1 nPage that sqlite3BtreeMaxRecordSize multiplies. See docs/btree/NOTES.md#drift-2026-11-24-2-a-readers-file-size-bound-takes-the-pagers-page-count
func payloadInFile(p *pager, cache *pcache, total int) bool {
	return total >= 0 && uint64(total) <= uint64(p.readerDbSizeBound(cache))*uint64(p.pageSize)
}

// maxLocalPayload returns the max payload stored locally before overflow.
// Matches SQLite's formula for index B-trees.
func maxLocalPayload(usableSize int) int {
	return ((usableSize - 12) * 64 / 255) - 23
}

// minLocalPayload returns the min payload stored locally for overflow cells.
func minLocalPayload(usableSize int) int {
	return ((usableSize - 12) * 32 / 255) - 23
}

// overflowPageUsable returns the usable space per overflow page (usableSize - 4 byte next ptr).
// In SQLite, overflow pages also respect reserved space: ovflPageSize = usableSize - 4.
// Callers must pass usableSize (pageSize - reservedSpace), NOT raw pageSize.
func overflowPageUsable(usableSize int) int {
	return usableSize - 4
}

// payloadLimits is the local-payload rule of a cell: how many payload bytes
// stay on the page before the rest moves to an overflow chain. It is the
// any-store form of MemPage.maxLocal / minLocal, which decodeFlags sets per
// page from BtShared (btree.c:2043-2086). The zero value means "no overflow
// detection" to the cell parsers.
type payloadLimits struct {
	usable   int // usable page size (pageSize - reserved)
	maxLocal int // largest payload stored wholly on the page
	minLocal int // local part kept by a cell whose payload overflows
}

// indexLimits returns SQLite's index-btree rule (BtShared.maxLocal / minLocal).
// Interior cells always use it. Leaf cells take their rule from the pager
// (pager.leafLimits), never from here: see TestLeafCodeTakesLimitsFromPager.
func indexLimits(usableSize int) payloadLimits {
	return payloadLimits{usable: usableSize, maxLocal: maxLocalPayload(usableSize), minLocal: minLocalPayload(usableSize)}
}

// DRIFT: the table-leaf rule applies to every leaf of a schema format 6 file, index trees included, and is chosen per file, not per page. See docs/btree/NOTES.md#old-drift-index-only-local-payload-no-maxleaf-minleaf
// tableLeafLimits returns SQLite's table-leaf rule (BtShared.maxLeaf / minLeaf,
// btree.c:3439-3440): a leaf cell keeps up to usableSize-35 payload bytes on
// the page. SQLite applies it to table leaves only, because an index entry is
// moved whole into an interior page when its leaf splits and four of them
// must fit there. any-store never moves a leaf entry up — the parent gets a
// key-only copy under the index rule — so every leaf of a file can use it.
func tableLeafLimits(usableSize int) payloadLimits {
	return payloadLimits{usable: usableSize, maxLocal: usableSize - 35, minLocal: minLocalPayload(usableSize)}
}

// leafLimitsOf returns the leaf-cell rule of a file of the given schema
// format: the table-leaf rule from schemaFormatTableLeaf on, the index rule
// before it.
func leafLimitsOf(schemaFormat uint32, usableSize int) payloadLimits {
	if schemaFormat >= schemaFormatTableLeaf {
		return tableLeafLimits(usableSize)
	}
	return indexLimits(usableSize)
}

// interiorLocalPayloadSize is localPayloadSize under the index rule, which
// every interior cell uses.
func interiorLocalPayloadSize(keyLen, usableSize int) int {
	return localPayloadSize(keyLen, indexLimits(usableSize))
}

// localPayloadSize computes how many bytes of payload are stored locally
// when total payload exceeds lim.maxLocal. Port of btreePayloadToLocal
// (btree.c:1213-1226).
func localPayloadSize(totalPayload int, lim payloadLimits) int {
	if totalPayload <= lim.maxLocal {
		return totalPayload
	}
	surplus := lim.minLocal + (totalPayload-lim.minLocal)%overflowPageUsable(lim.usable)
	if surplus <= lim.maxLocal {
		return surplus
	}
	return lim.minLocal
}

// spilledLocalSize is localPayloadSize for a leaf cell that declares a key
// of keyLen bytes and a value of valLen bytes whose sum is over lim.maxLocal,
// computed without forming that sum. A reader that reads only the key does
// not bound the value's length (see leafFullKey), and two 64-bit lengths can
// wrap a sum; btreePayloadToLocal's (nPayload-minLocal) % (usable-4) is taken
// term by term instead. When an int holds that sum, the result is
// localPayloadSize's. SQLite has one payload length per cell, which its cell
// parsers read into a u32 (btreeParseCellPtr, btree.c:1280-1287), so it has
// no sum to wrap.
func spilledLocalSize(keyLen, valLen uint64, lim payloadLimits) int {
	m := uint64(overflowPageUsable(lim.usable))
	minLocal := uint64(lim.minLocal)
	// The sum is over maxLocal, so over minLocal: the difference is positive.
	surplus := minLocal + (keyLen%m+valLen%m+m-minLocal%m)%m
	if surplus <= uint64(lim.maxLocal) {
		return int(surplus)
	}
	return lim.minLocal
}

// Leaf cell format (schema format 5+):
//
//   [varint(keyLen)] [varint(valLen)] [payload...] [4-byte overflow_ptr?]
//
// The payload is the concatenation (key || value), treated as a single blob
// for overflow purposes. When totalPayload = keyLen + valLen exceeds the
// file's leaf limit (pager.leafLimits: usableSize-35 from schema format 6,
// the index limit in schema format 5), only nLocal = localPayloadSize(
// totalPayload, limits) bytes of payload are stored on-page, and the
// remainder is written to an overflow chain. The overflow pointer (4 bytes)
// is appended after the local payload.
//
// This matches SQLite's index btree format where the entire cell payload can
// overflow. The key difference from SQLite is that we use two varints
// (keyLen, valLen) instead of one (nPayload) because our btree has separate
// key/value semantics (e.g., Put(docId, encodedDocument) in collection.go).
// Both lengths are always fully on-page, so cell size computation and overflow
// detection remain I/O-free. For key-only entries (non-unique indexes),
// varint(0) for valLen adds just 1 byte.

// dbHeader represents the 100-byte database file header.
type dbHeader struct {
	PageSize         uint32
	WriteVersion     uint8
	ReadVersion      uint8
	ReservedSpace    uint8
	FileChangeCount  uint32
	DatabaseSize     uint32 // in pages
	FirstFreelistPg  uint32
	TotalFreelistPgs uint32
	SchemaCookie     uint32
	SchemaFormat     uint32
	DefaultCacheSize uint32
	TextEncoding     uint32
	UserVersion      uint32
	AppID            uint32
	VersionValidFor  uint32
	// versioned records that the file carries dbMagicFmt. serialize writes the
	// same magic back, so a commit never moves a file between the two families.
	versioned bool
	// BEGIN ENCRYPTION
	// Salt is the PBKDF2 salt for key derivation. Stored plaintext at
	// bytes 72-87 of page 1 (within the "reserved for expansion" range
	// unused by SQLite). Zero-valued for unencrypted databases.
	Salt [16]byte
	// END ENCRYPTION
}

// serialize writes the database header to the first 100 bytes of buf.
// DRIFT: DB header: own magics ('any-store v2 fmt', or 'any-store v2' for schema format 5), library version field = 1, KDF salt at 72-87, auto/incr-vacuum fields zero. See docs/btree/NOTES.md#old-drift-db-file-header-magic-version-salt-vacuum
func (h *dbHeader) serialize(buf []byte) {
	if h.versioned {
		copy(buf[0:16], dbMagicFmt)
	} else {
		copy(buf[0:16], dbMagicV2)
	}

	var ps uint16
	if h.PageSize >= 65536 {
		ps = 1 // page size 65536 stored as 1
	} else {
		ps = uint16(h.PageSize)
	}
	binary.BigEndian.PutUint16(buf[16:18], ps)

	buf[18] = h.WriteVersion
	buf[19] = h.ReadVersion
	buf[20] = h.ReservedSpace
	buf[21] = maxEmbeddedPayloadFrac
	buf[22] = minEmbeddedPayloadFrac
	buf[23] = leafPayloadFrac

	binary.BigEndian.PutUint32(buf[24:28], h.FileChangeCount)
	binary.BigEndian.PutUint32(buf[28:32], h.DatabaseSize)
	binary.BigEndian.PutUint32(buf[32:36], h.FirstFreelistPg)
	binary.BigEndian.PutUint32(buf[36:40], h.TotalFreelistPgs)
	binary.BigEndian.PutUint32(buf[40:44], h.SchemaCookie)
	binary.BigEndian.PutUint32(buf[44:48], h.SchemaFormat)
	binary.BigEndian.PutUint32(buf[48:52], h.DefaultCacheSize)

	// Largest root b-tree page / auto-vacuum (unused, 0)
	binary.BigEndian.PutUint32(buf[52:56], 0)

	binary.BigEndian.PutUint32(buf[56:60], h.TextEncoding)
	binary.BigEndian.PutUint32(buf[60:64], h.UserVersion)

	// Incremental vacuum mode (0 = off)
	binary.BigEndian.PutUint32(buf[64:68], 0)

	binary.BigEndian.PutUint32(buf[68:72], h.AppID)

	// BEGIN ENCRYPTION
	// Bytes 72-87: KDF salt (16 bytes). Bytes 88-91 remain reserved.
	copy(buf[72:88], h.Salt[:])
	clear(buf[88:92])
	// END ENCRYPTION

	binary.BigEndian.PutUint32(buf[92:96], h.VersionValidFor)

	// Version number
	binary.BigEndian.PutUint32(buf[96:100], 1)
}

// headerFamily reports the family of any-store magics the first 16 bytes of
// a database header, magic, belong to: versioned (dbMagicFmt) or not
// (dbMagicV2, dbMagicV1). ok is false for any other magic, SQLite's
// included.
func headerFamily(magic []byte) (versioned, ok bool) {
	switch string(magic[:16]) {
	case dbMagicV2, dbMagicV1:
		return false, true
	case dbMagicFmt:
		return true, true
	}
	return false, false
}

// deserialize reads the database header from the first 100 bytes of buf.
func (h *dbHeader) deserialize(buf []byte) error {
	if len(buf) < dbHeaderSize {
		return ErrHeaderCorrupt
	}

	var versioned bool
	switch string(buf[0:16]) {
	case dbMagicV2, dbMagicV1:
	case dbMagicFmt:
		versioned = true
	case sqliteMagic:
		return ErrSQLiteFormat
	default:
		return ErrHeaderCorrupt
	}
	if err := checkHeaderFormat(versioned, buf[19], buf[18], binary.BigEndian.Uint32(buf[44:48])); err != nil {
		return err
	}
	h.versioned = versioned

	ps := binary.BigEndian.Uint16(buf[16:18])
	if ps == 1 {
		h.PageSize = 65536
	} else if ps < MinPageSize || (ps&(ps-1)) != 0 {
		return ErrHeaderCorrupt // invalid: 0, non-power-of-two, or < 512
	} else {
		h.PageSize = uint32(ps)
	}

	// Mirror C lockBtree (btree.c:3371-3373): the embedded-payload-fraction
	// bytes 21-23 must equal exactly 64/32/32. SQLite fixed these constants in
	// 3.6.0 and rejects any other values as SQLITE_NOTADB. serialize() always
	// hardcodes them (these bytes live inside the always-plaintext 100-byte
	// dbHeader prefix), so every DB this package writes round-trips cleanly,
	// while a non-DB / corrupt file is rejected here before codec setup.
	if buf[21] != maxEmbeddedPayloadFrac || buf[22] != minEmbeddedPayloadFrac || buf[23] != leafPayloadFrac {
		return ErrHeaderCorrupt
	}

	h.WriteVersion = buf[18]
	h.ReadVersion = buf[19]
	h.ReservedSpace = buf[20]

	h.FileChangeCount = binary.BigEndian.Uint32(buf[24:28])
	h.DatabaseSize = binary.BigEndian.Uint32(buf[28:32])
	h.FirstFreelistPg = binary.BigEndian.Uint32(buf[32:36])
	h.TotalFreelistPgs = binary.BigEndian.Uint32(buf[36:40])
	h.SchemaCookie = binary.BigEndian.Uint32(buf[40:44])
	h.SchemaFormat = binary.BigEndian.Uint32(buf[44:48])
	h.DefaultCacheSize = binary.BigEndian.Uint32(buf[48:52])
	h.TextEncoding = binary.BigEndian.Uint32(buf[56:60])
	h.UserVersion = binary.BigEndian.Uint32(buf[60:64])
	h.AppID = binary.BigEndian.Uint32(buf[68:72])
	// BEGIN ENCRYPTION
	copy(h.Salt[:], buf[72:88])
	// END ENCRYPTION
	h.VersionValidFor = binary.BigEndian.Uint32(buf[92:96])

	return nil
}

// checkHeaderFormat decides whether this binary can use a file with the given
// magic family, version bytes and schema format. It runs before any other
// header field is trusted, so a file from a later release is reported as
// ErrNewerFormat whatever else its header holds.
//
// The version bytes follow lockBtree (btree.c:3322-3327) and the schema format
// bound follows sqlite3InitOne ("unsupported file format", prepare.c:344).
// DRIFT: a write version above the maximum refuses the open; SQLite opens the file read-only (btree.c:3322-3324). See docs/btree/NOTES.md#drift-2026-11-10-1-header-format-gate
func checkHeaderFormat(versioned bool, readVersion, writeVersion uint8, schemaFormat uint32) error {
	if readVersion > maxReadVersion {
		return fmt.Errorf("%w: read version %d, this binary supports %d", ErrNewerFormat, readVersion, maxReadVersion)
	}
	if writeVersion > maxWriteVersion {
		return fmt.Errorf("%w: write version %d, this binary supports %d", ErrNewerFormat, writeVersion, maxWriteVersion)
	}
	if schemaFormat > maxSchemaFormat {
		return fmt.Errorf("%w: schema format %d, this binary supports %d", ErrNewerFormat, schemaFormat, maxSchemaFormat)
	}
	if versioned {
		// dbMagicFmt is only ever written with a schema format of 6 or later.
		if schemaFormat < firstVersionedSchemaFormat {
			return fmt.Errorf("%w: schema format %d under the versioned magic", ErrHeaderCorrupt, schemaFormat)
		}
		return nil
	}
	if schemaFormat >= firstVersionedSchemaFormat {
		// The zero-padded magics are only ever written with schema format 5.
		return fmt.Errorf("%w: schema format %d without the versioned magic", ErrHeaderCorrupt, schemaFormat)
	}
	// Schema format 5 introduced unified leaf cell overflow (key+value as a
	// single payload blob). Older formats stored the key fully on-page and
	// only let the value overflow; this parser misreads them. Zero is a header
	// that never recorded a format.
	if schemaFormat != 0 && schemaFormat < minSchemaFormat {
		return ErrOldFormat
	}
	return nil
}

// pageHeader represents the B-tree page header.
type pageHeader struct {
	rightChild     uint32 // right-most child pointer (interior pages only)
	firstFreeBlk   uint16 // offset to first free block, 0 if none
	cellCount      uint16 // number of cells on this page
	cellContentOff uint16 // offset to first byte of cell content area
	pageType       uint8  // one of pageType* constants
	fragBytes      uint8  // number of fragmented free bytes
}

// headerSize returns the size of this page header in bytes.
func (ph *pageHeader) headerSize() int {
	if ph.pageType == pageTypeIntIdx || ph.pageType == pageTypeIntTbl {
		return 12
	}
	return 8
}

// isLeaf returns true if this is a leaf page.
func (ph *pageHeader) isLeaf() bool {
	return ph.pageType == pageTypeLeafIdx || ph.pageType == pageTypeLeafTbl
}

// isInterior returns true if this is an interior page.
func (ph *pageHeader) isInterior() bool {
	return ph.pageType == pageTypeIntIdx || ph.pageType == pageTypeIntTbl
}

// serialize writes the page header to buf.
func (ph *pageHeader) serialize(buf []byte) {
	buf[0] = ph.pageType
	binary.BigEndian.PutUint16(buf[1:3], ph.firstFreeBlk)
	binary.BigEndian.PutUint16(buf[3:5], ph.cellCount)
	binary.BigEndian.PutUint16(buf[5:7], ph.cellContentOff)
	buf[7] = ph.fragBytes
	if ph.isInterior() {
		binary.BigEndian.PutUint32(buf[8:12], ph.rightChild)
	}
}

// deserialize reads the page header from buf.
func (ph *pageHeader) deserialize(buf []byte) {
	ph.pageType = buf[0]
	ph.firstFreeBlk = binary.BigEndian.Uint16(buf[1:3])
	ph.cellCount = binary.BigEndian.Uint16(buf[3:5])
	ph.cellContentOff = binary.BigEndian.Uint16(buf[5:7])
	ph.fragBytes = buf[7]
	if ph.isInterior() {
		ph.rightChild = binary.BigEndian.Uint32(buf[8:12])
	}
}

// page represents an in-memory database page.
type page struct {
	data []byte // raw page data
	next *page  // page cache linked list (LRU OR dirty list — mutually exclusive)
	prev *page  // page cache linked list (LRU OR dirty list — mutually exclusive)
	// hashNext links pages within one pcache hash bucket chain (apHash). It is
	// independent of next/prev: a cached page is always in its hash chain AND
	// simultaneously in either the LRU or the dirty list. Matches SQLite
	// PgHdr1.pNext (pcache1.c:122).
	hashNext    *page
	cache       *pcache    // owning page cache (nil for uncached/temp pages)
	pinCount    int        // reference count
	header      pageHeader // parsed page header
	pgno        uint32     // page number (1-based)
	dirty       bool       // true if page has been modified
	uncached    bool       // true if page is not in the shared cache (MVCC snapshot copy)
	isBulkLocal bool       // true for pages from initBulk (heap-allocated); matches SQLite pcache1.c:184
	// inCache is true iff the page is currently linked in pc.apHash. Set by
	// hashInsert, cleared by hashRemove. It lets release() gate the LRU insert
	// with a field read instead of a second hash probe, and makes "ghost" pages
	// (removed while pinned by discard/truncate) explicit. SQLite needs no such
	// flag because its invariants forbid removing a pinned page from the hash.
	inCache bool
}

// usableSize returns the usable size of the page (total minus reserved).
func (p *page) usableSize(reservedSpace uint8) int {
	return len(p.data) - int(reservedSpace)
}

// hdrOffset is where the page header starts: on page 1 after the file header.
func (p *page) hdrOffset() int {
	if p.pgno == 1 {
		return dbHeaderSize
	}
	return 0
}

// cellPointerOffset returns the offset of the cell pointer array.
func (p *page) cellPointerOffset() int {
	off := p.header.headerSize()
	if p.pgno == 1 {
		off += dbHeaderSize
	}
	return off
}

// validTreePage reports whether the page can be one of a tree: its type byte
// is one of the two this format has and its cells can fit the usable page.
// ~ btreeInitPage (btree.c:2214-2261), which every page of a tree goes through
// there. The smallest cells, each with its two bytes in the pointer array, after
// a header of 8 or 12 bytes (headerSize; the check is on the read path, and the
// type is looked at once):
//   - leaf, 5 bytes: two lengths of a byte and a key of one. The empty key
//     takes 4, and a page has it once: the -1.
//   - interior, 8 bytes: the child, a length of a byte and a key of one. A
//     divider had a smaller key to its left when it was made, so it is not empty.
//
// DRIFT: the bound is MX_CELL's (btreeInt.h:229) with the smallest cells of this format, because SQLite pads a cell to four bytes and a leaf cell here can take three. See docs/btree/NOTES.md#drift-2026-06-25-34-pageheader-deserialize-omits-btreeinitpage-corruption-validation-inval
func (p *page) validTreePage(usable int) bool {
	size := int(p.header.cellCount) // then of the least that many cells take
	switch p.header.pageType {
	case pageTypeLeafIdx:
		size = 8 + 5*size - 1
	case pageTypeIntIdx:
		size = 12 + 8*size
	default:
		return false
	}
	if p.pgno == 1 {
		size += dbHeaderSize
	}
	return size <= usable
}

// getCellOffset returns the offset of the i-th cell in the page data.
func (p *page) getCellOffset(i int) uint16 {
	base := p.cellPointerOffset() + i*2
	return binary.BigEndian.Uint16(p.data[base : base+2])
}

// getCellOffsetSafe returns the offset of the i-th cell, with bounds checking.
func (p *page) getCellOffsetSafe(i int) (uint16, error) {
	base := p.cellPointerOffset() + i*2
	if base+2 > len(p.data) {
		return 0, ErrCorrupt
	}
	return binary.BigEndian.Uint16(p.data[base : base+2]), nil
}

// childAt returns the child pointer of slot i of an interior page; the slot
// after the last cell is the right child.
func (p *page) childAt(i, usable int) (uint32, error) {
	if i == int(p.header.cellCount) {
		return p.header.rightChild, nil
	}
	off, err := p.getCellOffsetSafe(i)
	if err != nil {
		return 0, err
	}
	if int(off)+4 > usable {
		return 0, ErrCorrupt
	}
	return binary.BigEndian.Uint32(p.data[off:]), nil
}

// setChild points slot i of an interior page at child. The slot has a cell that
// childAt or cellAt has checked, or is the right child's.
func (p *page) setChild(i int, child uint32) {
	if i == int(p.header.cellCount) {
		p.header.rightChild = child
		p.header.serialize(p.data[p.hdrOffset():])
		return
	}
	binary.BigEndian.PutUint32(p.data[p.getCellOffset(i):], child)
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

// contentAreaOffset returns the resolved cell content area offset, validating
// it against the usable page size. Matches SQLite's allocateSpace() validation
// (btree.c lines 1843-1853): if cellContentOff is 0 and usableSize is 65536,
// treat as 65536; if cellContentOff > usableSize, return ErrCorrupt; if
// cellContentOff < gap (cell pointer array end), return ErrCorrupt.
func (p *page) contentAreaOffset(usableSize int) (int, error) {
	top := int(p.header.cellContentOff)
	gap := p.cellPointerOffset() + int(p.header.cellCount)*2
	if top == 0 {
		if usableSize == 65536 {
			top = 65536
		} else {
			return 0, ErrCorrupt
		}
	}
	if top > usableSize || top < gap {
		return 0, ErrCorrupt
	}
	return top, nil
}

// nFree is MemPage.nFree: the gap between the cell pointers and the content area,
// and the fragment bytes (btreeComputeFreeSpace, btree.c:2117-2165).
func (p *page) nFree(usableSize int) (int, error) {
	top, err := p.contentAreaOffset(usableSize)
	if err != nil {
		return 0, err
	}
	top += int(p.header.fragBytes)
	if top > usableSize {
		return 0, ErrCorrupt
	}
	return top - p.cellPointerOffset() - 2*int(p.header.cellCount), nil
}

// setCellOffset sets the offset of the i-th cell in the cell pointer array.
func (p *page) setCellOffset(i int, off uint16) {
	base := p.cellPointerOffset() + i*2
	binary.BigEndian.PutUint16(p.data[base:base+2], off)
}

// Varint encoding/decoding (SQLite format).
// SQLite varints are big-endian, 1-9 bytes.

// putVarint writes a varint to buf and returns the number of bytes written.
func putVarint(buf []byte, v uint64) int {
	if v <= 0x7f {
		buf[0] = byte(v)
		return 1
	}
	if v <= 0x3fff {
		buf[0] = byte((v >> 7) | 0x80)
		buf[1] = byte(v & 0x7f)
		return 2
	}
	if v <= 0x1fffff {
		buf[0] = byte((v >> 14) | 0x80)
		buf[1] = byte((v >> 7) | 0x80)
		buf[2] = byte(v & 0x7f)
		return 3
	}
	if v <= 0x0fffffff {
		buf[0] = byte((v >> 21) | 0x80)
		buf[1] = byte((v >> 14) | 0x80)
		buf[2] = byte((v >> 7) | 0x80)
		buf[3] = byte(v & 0x7f)
		return 4
	}
	if v <= 0x07ffffffff {
		buf[0] = byte((v >> 28) | 0x80)
		buf[1] = byte((v >> 21) | 0x80)
		buf[2] = byte((v >> 14) | 0x80)
		buf[3] = byte((v >> 7) | 0x80)
		buf[4] = byte(v & 0x7f)
		return 5
	}
	if v <= 0x03ffffffffff {
		buf[0] = byte((v >> 35) | 0x80)
		buf[1] = byte((v >> 28) | 0x80)
		buf[2] = byte((v >> 21) | 0x80)
		buf[3] = byte((v >> 14) | 0x80)
		buf[4] = byte((v >> 7) | 0x80)
		buf[5] = byte(v & 0x7f)
		return 6
	}
	if v <= 0x01ffffffffffff {
		buf[0] = byte((v >> 42) | 0x80)
		buf[1] = byte((v >> 35) | 0x80)
		buf[2] = byte((v >> 28) | 0x80)
		buf[3] = byte((v >> 21) | 0x80)
		buf[4] = byte((v >> 14) | 0x80)
		buf[5] = byte((v >> 7) | 0x80)
		buf[6] = byte(v & 0x7f)
		return 7
	}
	if v <= 0x00ffffffffffffff {
		buf[0] = byte((v >> 49) | 0x80)
		buf[1] = byte((v >> 42) | 0x80)
		buf[2] = byte((v >> 35) | 0x80)
		buf[3] = byte((v >> 28) | 0x80)
		buf[4] = byte((v >> 21) | 0x80)
		buf[5] = byte((v >> 14) | 0x80)
		buf[6] = byte((v >> 7) | 0x80)
		buf[7] = byte(v & 0x7f)
		return 8
	}
	// 9-byte case: bytes 0-7 encode (v >> 8) as 8×7 bits, byte 8 encodes low 8 bits
	buf[0] = byte((v>>57)&0x7f | 0x80)
	buf[1] = byte((v>>50)&0x7f | 0x80)
	buf[2] = byte((v>>43)&0x7f | 0x80)
	buf[3] = byte((v>>36)&0x7f | 0x80)
	buf[4] = byte((v>>29)&0x7f | 0x80)
	buf[5] = byte((v>>22)&0x7f | 0x80)
	buf[6] = byte((v>>15)&0x7f | 0x80)
	buf[7] = byte((v>>8)&0x7f | 0x80)
	buf[8] = byte(v)
	return 9
}

// getVarintSafe reads a varint from buf and returns the value and the number of
// bytes consumed, or an error if the buffer is too short.
func getVarintSafe(buf []byte) (uint64, int, error) {
	if len(buf) == 0 {
		return 0, 0, ErrCorrupt
	}
	if buf[0] < 0x80 {
		return uint64(buf[0]), 1, nil
	}

	var v uint64
	for i := range 8 {
		if i >= len(buf) {
			return 0, 0, ErrCorrupt
		}
		b := buf[i]
		if b < 0x80 {
			v = (v << 7) | uint64(b)
			return v, i + 1, nil
		}
		v = (v << 7) | uint64(b&0x7f)
	}
	if len(buf) < 9 {
		return 0, 0, ErrCorrupt
	}
	// 9th byte uses all 8 bits
	v = (v << 8) | uint64(buf[8])
	return v, 9, nil
}

// varintSize returns the number of bytes needed to encode v as a varint.
func varintSize(v uint64) int {
	switch {
	case v <= 0x7f:
		return 1
	case v <= 0x3fff:
		return 2
	case v <= 0x1fffff:
		return 3
	case v <= 0x0fffffff:
		return 4
	case v <= 0x07ffffffff:
		return 5
	case v <= 0x03ffffffffff:
		return 6
	case v <= 0x01ffffffffffff:
		return 7
	case v <= 0x00ffffffffffffff:
		return 8
	default:
		return 9
	}
}

// checksum computes a CRC32 checksum for data (used in WAL frames).
// DRIFT: dead/non-protocol CRC32 helpers (checksum, walPageChecksum) mislabeled re WAL frames See docs/btree/NOTES.md#drift-125-dead-or-non-protocol-crc32-checksum-helpers
func checksum(data []byte) uint32 {
	return crc32.ChecksumIEEE(data)
}
