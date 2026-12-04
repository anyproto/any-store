package qplanner

import (
	"bytes"

	"github.com/anyproto/any-store/v2/anyenc"
)

// GroupStop ends an index scan at the end of a group: the entries that
// share their leading Fields index fields, contiguous in the index in
// either direction. It sits right above the scan in the seek and scan
// chains of a group-wise sort with a limit, and passes every entry on until
// the sort arms it: the rows the sort holds then fill its LIMIT, the group
// it is reading is the last it needs, and every row of a later entry sorts
// after that group. Armed, the stop ends the stream at the first entry of
// another group, without yielding it: nothing behind the group is fetched.
//
// No other chain holds one: every other scan runs without it.
type GroupStop struct {
	Source Iterator
	Fields int  // leading index fields that make a group
	Whole  bool // they are all the index's fields: a key is theirs and its docId

	last   []byte   // the key of the entry yielded last, until armed: of a long key, its group's fields
	prefix []byte   // armed: the leading fields of that key
	buf    [48]byte // backs last
	armed  bool
	done   bool
	multi  bool // the entry yielded last is flagged multikey
}

// stopKeyWhole is the longest key a stop keeps whole while it is not armed:
// copying a key that fits a leaf costs less than finding where its group's
// fields end. A longer one holds a value that spills from its leaf.
const stopKeyWhole = 4096

// keepGroup keeps, of a long key, its group's fields: Arm reads no more of
// it, and a blob behind them is not copied for every entry. An entry of the
// group kept last is compared, not read: the fields are parsed once per
// group, and not at all where the docId alone follows them.
//
//go:noinline
func (s *GroupStop) keepGroup(key, docId []byte) {
	if n := len(s.last); n > 0 && continues(s.last, key) {
		return
	}
	switch {
	case s.Whole && len(docId) < len(key):
		key = key[:len(key)-len(docId)]
	default:
		if off, err := anyenc.Tuple(key).OffsetAfter(s.Fields); err == nil && off > 0 {
			key = key[:off]
		}
	}
	if s.last == nil {
		s.last = s.buf[:0]
	}
	s.last = append(s.last[:0], key...)
}

// continues reports whether key begins with the fields prefix holds and
// goes on with a type tag or a docId byte: the NUL continuation of a longer
// string goes on with 0xFF, or 0x00 inverted.
func continues(prefix, key []byte) bool {
	n := len(prefix)
	return len(key) > n && key[n] != 0x00 && key[n] != 0xff && bytes.Equal(key[:n], prefix)
}

// Arm ends the stream with the group of the entry yielded last. The sort
// calls it right after it took that entry's row: no stage between them
// reads ahead of the row it returns, so the entry is that row's.
func (s *GroupStop) Arm() {
	if s == nil || s.armed {
		return
	}
	s.armed = true
	// A key whose fields do not parse belongs to no group: the stream
	// goes on, as it does without a stop.
	if off, err := anyenc.Tuple(s.last).OffsetAfter(s.Fields); err == nil && off > 0 {
		s.prefix = s.last[:off]
		if cap(s.last) > len(s.buf) {
			// A key past the stop's own buffer: its leading fields alone
			// are kept.
			s.prefix = bytes.Clone(s.prefix)
		}
	}
	s.last = nil
}

// Multi reports whether the entry yielded last is flagged multikey: one of
// a document that holds several. The stop sees the entry's own flag; a dedup
// stage above it yields unique rows and drops it.
func (s *GroupStop) Multi() bool { return s != nil && s.multi }

// holds reports whether key belongs to the armed group.
func (s *GroupStop) holds(key []byte) bool { return continues(s.prefix, key) }

func (s *GroupStop) Next() (key []byte, docId []byte, multiKey bool, err error) {
	if s.done {
		return nil, nil, false, nil
	}
	key, docId, multiKey, err = s.Source.Next()
	if err != nil || docId == nil {
		return nil, nil, false, err
	}
	s.multi = multiKey
	switch {
	case !s.armed && len(key) > stopKeyWhole:
		s.keepGroup(key, docId)
	case !s.armed:
		if s.last == nil {
			s.last = s.buf[:0]
		}
		s.last = append(s.last[:0], key...)
	case len(s.prefix) > 0 && !s.holds(key):
		s.done = true
		return nil, nil, false, nil
	}
	return key, docId, multiKey, nil
}

func (s *GroupStop) Close() {
	s.last, s.prefix = nil, nil
	s.Source.Close()
}

// String is the scan's: the stop is no stage of the plan Explain shows.
func (s *GroupStop) String() string { return s.Source.String() }
