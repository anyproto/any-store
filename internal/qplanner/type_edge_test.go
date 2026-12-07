package qplanner

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-store/v2/query"
)

// A bracket edge stays marked through inversion and tuple concatenation, so
// a compound chain whose descending LAST field carries $gt/$gte keeps the
// exact successor Start with no +0x01 pad (which would drop every key whose
// first inverted payload byte is 0x00: doubles >= ~1e308, +Inf, NaN, ...).
func TestFinalizeIndexBounds_CompoundDescTail_EdgeUnpadded(t *testing.T) {
	info := &IndexInfo{FieldNames: []string{"k", "a"}, Reverse: []bool{false, true}}
	cond := query.MustParseCondition(`{"k":1,"a":{"$gt":5}}`)
	bounds, chainLen := ComputeIndexBounds(info, buildBoundsResult(info, cond))
	require.Equal(t, 2, chainLen)
	require.Len(t, bounds, 1)
	assert.True(t, bounds[0].StartIsTypeEdge())
	assert.False(t, bounds[0].EndIsTypeEdge())

	idx := &CBOIndex{Info: info, Reverse: info.Reverse, BoundFields: 2, Bounds: bounds}
	idx.Bounds = AdjustBoundsForNonUnique(idx.Bounds)
	finalizeIndexBounds(idx)
	want := append(append([]byte{}, encNum(1)...), ^byte(anyenc.TypeNumber+1)+1)
	assert.Equal(t, want, []byte(idx.Bounds[0].Start), "successor Start must not be padded")
	assert.True(t, idx.Bounds[0].StartInclude)
	// The value End keeps its exclusive pad.
	assert.Equal(t, append(append(append([]byte{}, encNum(1)...), invAll(encNum(5))...), 0x01), []byte(idx.Bounds[0].End))
}

// Two bounds in one bracket on a descending index: the edge Start [0xFD] is
// a byte-prefix of every inverted number key, so the escape-continuation
// ordering rule must not apply to it — it sorts first.
func TestTransformReverseBounds_EdgeStartOrdersFirst(t *testing.T) {
	idx := &IndexInfo{FieldNames: []string{"a"}, Reverse: []bool{true}}
	cond := query.MustParseCondition(`{"$or":[{"a":{"$gt":5}},{"a":{"$lt":1}}]}`)
	bounds, _ := ComputeIndexBounds(idx, buildBoundsResult(idx, cond))
	require.Len(t, bounds, 2)
	// (5, <string>) inverts to [0xFD, ^5): the numbers above 5 come first in
	// stored order; [<number>, 1) inverts to (^1, 0xFE).
	assert.Equal(t, []byte{^byte(anyenc.TypeNumber+1) + 1}, []byte(bounds[0].Start))
	assert.True(t, bounds[0].StartIsTypeEdge())
	assert.Equal(t, invAll(encNum(5)), []byte(bounds[0].End))
	assert.Equal(t, invAll(encNum(1)), []byte(bounds[1].Start))
	assert.True(t, bounds[1].EndIsTypeEdge())
}

// $gt null on a descending index inverts to Start == End with an exclusive
// side: an empty range, never a point lookup.
func TestComputeIndexBounds_EmptyRangeIsNotFixed(t *testing.T) {
	idx := &IndexInfo{FieldNames: []string{"a"}, Reverse: []bool{true}}
	for _, cond := range []string{`{"a":{"$gt":null}}`, `{"a":{"$gt":true}}`} {
		bounds, _ := ComputeIndexBounds(idx, buildBoundsResult(idx, query.MustParseCondition(cond)))
		require.Len(t, bounds, 1, cond)
		assert.False(t, AllBoundsFixed(bounds), cond)
	}
}

// An open stored-space End on a chained compound field (e.g. the upper half of
// $ne) must terminate at prev.End‖0xFF exclusive without a second 0xFF from
// AdjustBoundsForNonUnique or a +0x01 from padReverseBounds, and must keep any
// Start type-edge mark carried by that bound.
func TestFinalizeIndexBounds_CompoundOpenEnd_NoDoubleFFOrReversePad(t *testing.T) {
	var ar anyenc.Arena
	encX := ar.NewString("x").MarshalTo(nil)
	invX := invAll(encX)

	for _, revA := range []bool{false, true} {
		for _, revB := range []bool{false, true} {
			info := &IndexInfo{FieldNames: []string{"a", "b"}, Reverse: []bool{revA, revB}}
			prevBytes := encX
			if revA {
				prevBytes = invX
			}
			wantCeiling := append(append([]byte{}, prevBytes...), 0xff)

			cond := query.MustParseCondition(`{"a":"x","b":{"$ne":5}}`)
			bounds, chainLen := ComputeIndexBounds(info, buildBoundsResult(info, cond))
			require.Equal(t, 2, chainLen)
			require.Len(t, bounds, 2)

			idx := &CBOIndex{Info: info, Reverse: info.Reverse, BoundFields: 2, Bounds: bounds}
			idx.Bounds = AdjustBoundsForNonUnique(idx.Bounds)
			finalizeIndexBounds(idx)
			require.Len(t, idx.Bounds, 2)

			upper := idx.Bounds[1]
			assert.Equal(t, wantCeiling, []byte(upper.End), "revA=%v revB=%v", revA, revB)
			assert.False(t, upper.EndInclude, "revA=%v revB=%v", revA, revB)
			assert.True(t, upper.EndIsTypeEdge(), "revA=%v revB=%v", revA, revB)
		}
	}

	// On (a, -b) with $ne: false, the second stored-space bound has
	// Start = enc("x")‖[0xFC] (startEdge=true) and End = nil -> enc("x")‖0xFF.
	// Neither endpoint may be widened with +0x01 by padReverseBounds.
	info := &IndexInfo{FieldNames: []string{"a", "b"}, Reverse: []bool{false, true}}
	cond := query.MustParseCondition(`{"a":"x","b":{"$ne":false}}`)
	bounds, chainLen := ComputeIndexBounds(info, buildBoundsResult(info, cond))
	require.Equal(t, 2, chainLen)
	require.Len(t, bounds, 2)
	assert.True(t, bounds[1].StartIsTypeEdge())
	assert.True(t, bounds[1].EndIsTypeEdge())

	idx := &CBOIndex{Info: info, Reverse: info.Reverse, BoundFields: 2, Bounds: bounds}
	idx.Bounds = AdjustBoundsForNonUnique(idx.Bounds)
	finalizeIndexBounds(idx)
	require.Len(t, idx.Bounds, 2)
	assert.Equal(t, append(append([]byte{}, encX...), ^byte(anyenc.TypeFalse)+1), []byte(idx.Bounds[1].Start))
	assert.True(t, idx.Bounds[1].StartInclude)
	assert.Equal(t, append(append([]byte{}, encX...), 0xff), []byte(idx.Bounds[1].End))
	assert.False(t, idx.Bounds[1].EndInclude)

	// Direct finalizeIndexBounds check for $in:["x","x\x00"] + b != 5 across
	// all 4 (±a, ±b) directions: MergeOverlappingBounds must keep ("x\x00", 5)
	// excluded while admitting ("x\x00", 9).
	inObj := ar.NewObject()
	inArr := ar.NewArray()
	inArr.SetArrayItem(0, ar.NewString("x"))
	inArr.SetArrayItem(1, ar.NewString("x\x00"))
	inObj.Set("$in", inArr)
	inRoot := ar.NewObject()
	inRoot.Set("a", inObj)
	neObj := ar.NewObject()
	neObj.Set("$ne", ar.NewNumberInt(5))
	inRoot.Set("b", neObj)
	inCond, err := query.ParseCondition(inRoot)
	require.NoError(t, err)

	encField := func(v *anyenc.Value, rev bool) []byte {
		if rev {
			return anyenc.Tuple(nil).AppendInverted(v)
		}
		return v.MarshalTo(nil)
	}
	docID := encNum(1)
	for _, revA := range []bool{false, true} {
		for _, revB := range []bool{false, true} {
			dirInfo := &IndexInfo{FieldNames: []string{"a", "b"}, Reverse: []bool{revA, revB}}
			bs, n := ComputeIndexBounds(dirInfo, buildBoundsResult(dirInfo, inCond))
			require.Equal(t, 2, n)
			cbo := &CBOIndex{Info: dirInfo, Reverse: dirInfo.Reverse, BoundFields: 2, Bounds: bs}
			cbo.Bounds = AdjustBoundsForNonUnique(cbo.Bounds)
			finalizeIndexBounds(cbo)

			excludedKey := append(append(encField(ar.NewString("x\x00"), revA), encField(ar.NewNumberInt(5), revB)...), docID...)
			admittedKey := append(append(encField(ar.NewString("x\x00"), revA), encField(ar.NewNumberInt(9), revB)...), docID...)
			assert.False(t, cbo.Bounds.Contains(excludedKey), "revA=%v revB=%v must exclude (x\\x00, 5)", revA, revB)
			assert.True(t, cbo.Bounds.Contains(admittedKey), "revA=%v revB=%v must admit (x\\x00, 9)", revA, revB)
		}
	}
}
