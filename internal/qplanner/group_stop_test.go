package qplanner

import (
	"bytes"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-store/v2/internal/btree"
)

// An armed stop ends the index scan with the group of the entry yielded
// last: at the first entry whose leading fields differ, which is not
// yielded.
func TestGroupStop(t *testing.T) {
	for _, desc := range []bool{false, true} {
		// "ab" and its NUL continuations are groups of their own, on either
		// side of it by the field's direction.
		values := []any{"", "a", "ab", "ab\x00", "ab\x00\x00", "ac", 7, nil}
		counts := []int{2, 3, 4, 5, 1, 3, 6, 2}
		rtx, ns, _ := groupTree(t, desc, values, counts)
		info := &IndexInfo{Name: "v", FieldNames: []string{"v"}, Reverse: []bool{desc}}
		scan := func(reverse, stopped bool, armAt int) (groups []int, n int) {
			var it Iterator = &IndexIter{Source: &CursorSource{Tx: rtx, Ns: ns}, IdxInfo: info, Reverse: reverse}
			var stop *GroupStop
			if stopped {
				stop = &GroupStop{Source: it, Fields: 1}
				it = stop
			}
			defer it.Close()
			var prev []byte
			for {
				key, docId, _, err := it.Next()
				require.NoError(t, err)
				if docId == nil {
					break
				}
				off, err := anyenc.Tuple(key).OffsetAfter(1)
				require.NoError(t, err)
				if !bytes.Equal(prev, key[:off]) {
					prev, groups = bytes.Clone(key[:off]), append(groups, 0)
				}
				groups[len(groups)-1]++
				if n++; n == armAt {
					stop.Arm()
				}
			}
			// The stream stays ended.
			_, docId, _, err := it.Next()
			require.NoError(t, err)
			require.Nil(t, docId)
			return groups, n
		}
		for _, reverse := range []bool{false, true} {
			all, total := scan(reverse, false, 0)
			require.Len(t, all, len(values))
			require.Equal(t, 26, total)
			// A stop that is never armed passes every entry on.
			_, n := scan(reverse, true, 0)
			require.Equal(t, total, n)
			// Armed at any entry, the stream ends with that entry's group.
			for armAt := 1; armAt <= total; armAt++ {
				end := 0
				for _, g := range all {
					if end += g; end >= armAt {
						break
					}
				}
				_, n := scan(reverse, true, armAt)
				assert.Equal(t, end, n, "desc=%v reverse=%v armAt=%d", desc, reverse, armAt)
			}
		}
	}

	// Keys longer than the stop's own buffer, and groups of two fields: the
	// second is the docId here, so every entry is a group.
	long := []any{strings.Repeat("p", 120), strings.Repeat("q", 120)}
	rtx, ns, _ := groupTree(t, false, long, []int{3, 4})
	info := &IndexInfo{Name: "v", FieldNames: []string{"v"}}
	drain := func(fields, armAt int) (n int) {
		stop := &GroupStop{Source: &IndexIter{Source: &CursorSource{Tx: rtx, Ns: ns}, IdxInfo: info}, Fields: fields}
		defer stop.Close()
		if armAt == 0 {
			stop.Arm() // before any entry: no group to end with
		}
		for {
			_, docId, _, err := stop.Next()
			require.NoError(t, err)
			if docId == nil {
				return n
			}
			if n++; n == armAt {
				stop.Arm()
			}
		}
	}
	assert.Equal(t, 7, drain(1, 0))
	assert.Equal(t, 3, drain(1, 2))
	// Armed, it keeps the group's fields of the key and no more; closed,
	// nothing.
	held := &GroupStop{Source: &IndexIter{Source: &CursorSource{Tx: rtx, Ns: ns}, IdxInfo: info}, Fields: 1}
	_, docId, _, err := held.Next()
	require.NoError(t, err)
	require.NotNil(t, docId)
	require.Greater(t, cap(held.last), len(held.buf))
	held.Arm()
	assert.Nil(t, held.last)
	assert.Equal(t, anyenc.AppendAnyValue(nil, long[0]), held.prefix)
	assert.Less(t, cap(held.prefix), len(held.prefix)+len(held.buf))
	held.Close()
	assert.Nil(t, held.prefix)
	// Closed before the sort arms it, it drops the key it held.
	unarmed := &GroupStop{Source: &IndexIter{Source: &CursorSource{Tx: rtx, Ns: ns}, IdxInfo: info}, Fields: 1}
	_, docId, _, err = unarmed.Next()
	require.NoError(t, err)
	require.NotNil(t, docId)
	require.Greater(t, cap(unarmed.last), len(unarmed.buf))
	unarmed.Close()
	assert.Nil(t, unarmed.last)
	assert.Equal(t, 7, drain(1, 4))
	assert.Equal(t, 2, drain(2, 2))

	// Of a long key the stop keeps the group's fields alone, before it is
	// armed too: a blob behind them is not copied for every entry.
	blob := strings.Repeat("b", 2*stopKeyWhole)
	wide := func(g int, doc string) []byte {
		return anyenc.AppendAnyValue(anyenc.AppendAnyValue(anyenc.AppendAnyValue(nil, g), blob), doc)
	}
	keys := &keySource{keys: [][]byte{wide(1, "a"), wide(1, "b"), wide(2, "c")}}
	long1 := &GroupStop{Source: keys, Fields: 1}
	_, docId, _, err = long1.Next()
	require.NoError(t, err)
	require.NotNil(t, docId)
	assert.Equal(t, anyenc.AppendAnyValue(nil, 1), long1.last)
	assert.LessOrEqual(t, cap(long1.last), len(long1.buf))
	long1.Arm()
	_, docId, _, err = long1.Next()
	require.NoError(t, err)
	require.NotNil(t, docId, "the group's second entry")
	_, docId, _, err = long1.Next()
	require.NoError(t, err)
	require.Nil(t, docId, "the next group's first entry ends the stream")
	// An entry of the group kept last is compared with what is kept, and
	// kept no second time; another group's replaces it.
	keys = &keySource{keys: [][]byte{wide(1, "a"), wide(1, "b"), wide(2, "c")}}
	same := &GroupStop{Source: keys, Fields: 1}
	keys = &keySource{keys: [][]byte{wide(1, "a"), wide(1, "b"), wide(2, "c")}}
	for range 2 {
		_, _, _, err = same.Next()
		require.NoError(t, err)
		assert.Equal(t, anyenc.AppendAnyValue(nil, 1), same.last)
	}
	_, _, _, err = same.Next()
	require.NoError(t, err)
	assert.Equal(t, anyenc.AppendAnyValue(nil, 2), same.last)
	// Armed on an entry that was compared, the stop holds that group.
	keys = &keySource{keys: [][]byte{wide(1, "a"), wide(1, "b"), wide(1, "c"), wide(2, "d")}}
	same = &GroupStop{Source: keys, Fields: 1}
	for range 2 {
		_, _, _, err = same.Next()
		require.NoError(t, err)
	}
	same.Arm()
	assert.Equal(t, anyenc.AppendAnyValue(nil, 1), same.prefix)
	_, docId, _, err = same.Next()
	require.NoError(t, err)
	require.NotNil(t, docId)
	_, docId, _, err = same.Next()
	require.NoError(t, err)
	require.Nil(t, docId)
	// Where the group's fields are all the index's, a key is those fields
	// and its docId: nothing is parsed, a string dense with NULs included.
	dense := strings.Repeat("a\x00", stopKeyWhole)
	entry := func(v, doc string) ([]byte, []byte) {
		k := anyenc.AppendAnyValue(nil, v)
		return anyenc.AppendAnyValue(append([]byte(nil), k...), doc), k
	}
	k1, g1 := entry(dense, "a")
	k2, _ := entry(dense, "b")
	k3, g3 := entry(dense+"z", "c")
	whole := &GroupStop{Source: &keySource{keys: [][]byte{k1, k2, k3}, ids: true}, Fields: 1, Whole: true}
	for range 2 {
		_, _, _, err = whole.Next()
		require.NoError(t, err)
		assert.Equal(t, g1, whole.last)
	}
	_, _, _, err = whole.Next()
	require.NoError(t, err)
	assert.Equal(t, g3, whole.last)
	// An entry of the group kept last is compared with it and kept no
	// second time: a docId that is not the second key's own would cut
	// another prefix of it.
	odd := &keySource{keys: [][]byte{k1, k2}, docIds: [][]byte{extractDocId(k1, 1), k2[len(k2)-1:]}}
	whole = &GroupStop{Source: odd, Fields: 1, Whole: true}
	for range 2 {
		_, _, _, err = whole.Next()
		require.NoError(t, err)
		assert.Equal(t, g1, whole.last)
	}
	whole = &GroupStop{Source: &keySource{keys: [][]byte{k1, k2, k3}, ids: true}, Fields: 1, Whole: true}
	_, _, _, err = whole.Next()
	require.NoError(t, err)
	whole.Arm()
	assert.Equal(t, g1, whole.prefix)
	_, docId, _, err = whole.Next()
	require.NoError(t, err)
	require.NotNil(t, docId)
	_, docId, _, err = whole.Next()
	require.NoError(t, err)
	require.Nil(t, docId, "the next group's first entry ends the stream")

	// The stop is the scan's in Explain, and a key it cannot read ends
	// nothing.
	src := &groupSource{plan: &Plan{}, rows: groupRows([]int{2, 2}, false, 1)}
	stop := &GroupStop{Source: src, Fields: 1}
	assert.Equal(t, src.String(), stop.String())
	stop.last = []byte{0xff, 0xff}
	stop.Arm()
	assert.Empty(t, stop.prefix)
	for range 4 {
		_, docId, _, err := stop.Next()
		require.NoError(t, err)
		require.NotNil(t, docId)
	}
	// A nil stop is armed to no effect.
	(*GroupStop)(nil).Arm()
}

// keySource yields the given index keys, each with a docId: the key's own
// last field with ids set, as an index scan cuts it.
type keySource struct {
	keys   [][]byte
	i      int
	ids    bool
	docIds [][]byte // when set, the docId yielded with each key
}

func (s *keySource) Next() ([]byte, []byte, bool, error) {
	if s.i >= len(s.keys) {
		return nil, nil, false, nil
	}
	s.i++
	key := s.keys[s.i-1]
	switch {
	case s.docIds != nil:
		return key, s.docIds[s.i-1], false, nil
	case s.ids:
		return key, extractDocId(key, 1), false, nil
	}
	return key, []byte{1}, false, nil
}

func (s *keySource) Close() {}

func (s *keySource) String() string { return "keys" }

// groupTree is an index tree and its sketch over one field: counts[i]
// entries of values[i], the field stored inverted when desc, each key the
// field followed by a docId, as an index stores it.
func groupTree(t *testing.T, desc bool, values []any, counts []int) (*btree.ReadTx, *btree.Namespace, *IndexSketch) {
	t.Helper()
	return groupTreeIDs(t, desc, values, counts, func(doc int) string { return fmt.Sprintf("d%05d", doc) })
}

// groupTreeIDs is groupTree with the docId of each entry given.
func groupTreeIDs(t *testing.T, desc bool, values []any, counts []int, id func(doc int) string) (*btree.ReadTx, *btree.Namespace, *IndexSketch) {
	t.Helper()
	db, err := btree.Open(filepath.Join(t.TempDir(), "group.db"), btree.Options{PageSize: 4096, CacheSize: 128, InMemory: true})
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	wtx, err := db.BeginWrite()
	require.NoError(t, err)
	ns, err := wtx.CreateNamespace("idx")
	require.NoError(t, err)
	sk := NewIndexSketch(DefaultSketchSize, 1)
	doc := 0
	for i, v := range values {
		field := anyenc.AppendAnyValue(nil, v)
		if desc {
			field = anyenc.Tuple(nil).AppendInverted(anyenc.MustParse(field))
		}
		for range counts[i] {
			key := anyenc.AppendAnyValue(append([]byte(nil), field...), id(doc))
			doc++
			require.NoError(t, wtx.Put(ns, key, IndexValueScalar))
			sk.Increment(0, field)
		}
	}
	require.NoError(t, wtx.Commit())
	rtx, err := db.BeginRead()
	require.NoError(t, err)
	t.Cleanup(func() { _ = rtx.Rollback() })
	return rtx, ns, sk
}
