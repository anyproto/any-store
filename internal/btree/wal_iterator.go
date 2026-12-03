package btree

import (
	"encoding/binary"
	"math"
)

// walIterator visits the newest committed frame for each database page in
// ascending page order. Its segments borrow the WAL index's aPgno arrays.
// The caller holds lockCheckpoint for the lifetime of the iterator.
type walIterator struct {
	segments []walSegment
	prior    uint32
}

type walSegment struct {
	pages []byte   // aPgno, little-endian uint32s
	order []uint16 // indexes into pages, sorted and deduplicated
	first uint32   // one-based frame number for pages[0:4]
}

func (s walSegment) pgno(slot uint16) uint32 {
	return binary.LittleEndian.Uint32(s.pages[int(slot)*4:])
}

// newWalIterator mirrors walIteratorInit (SQLite 3.53 src/wal.c:1948-2010).
// Start with the segment containing nBackfill+1 and include entries through
// the checkpoint snapshot's mxFrame, even those newer than a pinned reader.
func (wi *walIndex) newWalIterator(nBackfill, mxFrame uint32) (walIterator, error) {
	var iter walIterator
	if nBackfill >= mxFrame {
		return iter, nil
	}
	first, _ := htFrameSegIdx(nBackfill + 1)
	last, _ := htFrameSegIdx(mxFrame)
	scratch := make([]uint16, min(uint32(htNPage), mxFrame))
	for seg := first; seg <= last; seg++ {
		region, err := wi.lookupSegment(seg)
		if err != nil {
			return walIterator{}, err
		}
		base, count, zero := htSegmentInfo(seg)
		count = int(min(uint32(count), mxFrame-zero))
		s := walSegment{
			pages: region[base : base+4*count],
			first: zero + 1,
			order: make([]uint16, count),
		}
		for i := range s.order {
			s.order[i] = uint16(i)
		}
		s.order = s.sortSlots(s.order, scratch)
		iter.segments = append(iter.segments, s)
	}
	return iter, nil
}

// walMergesort / walMerge (src/wal.c:1810-1926). Equal page numbers take
// the slot from the right half: it contains the later frame.
func (s walSegment) sortSlots(slots, scratch []uint16) []uint16 {
	if len(slots) == 1 {
		return slots
	}
	mid := len(slots) / 2
	left := s.sortSlots(slots[:mid], scratch)
	right := s.sortSlots(slots[mid:], scratch)
	n := 0
	for len(left) != 0 && len(right) != 0 {
		lp, rp := s.pgno(left[0]), s.pgno(right[0])
		if lp < rp {
			scratch[n] = left[0]
			left = left[1:]
		} else {
			scratch[n] = right[0]
			right = right[1:]
			if lp == rp {
				left = left[1:]
			}
		}
		n++
	}
	n += copy(scratch[n:], left)
	n += copy(scratch[n:], right)
	copy(slots[:n], scratch[:n])
	return slots[:n]
}

// walIteratorNext (src/wal.c:1758-1786). Visit newer segments first so
// equal page numbers across segments select the newest frame. Frame 0 is EOF.
func (it *walIterator) next() (pgno, frame uint32) {
	pgno = math.MaxUint32
	for i := len(it.segments) - 1; i >= 0; i-- {
		s := &it.segments[i]
		for len(s.order) > 0 {
			slot := s.order[0]
			page := s.pgno(slot)
			if page > it.prior {
				if page < pgno {
					pgno, frame = page, s.first+uint32(slot)
				}
				break
			}
			s.order = s.order[1:]
		}
	}
	it.prior = pgno
	return pgno, frame
}
