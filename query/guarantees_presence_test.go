package query

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestGuaranteesPresence(t *testing.T) {
	tests := []struct {
		name  string
		cond  any
		field string
		want  bool
	}{
		// Presence guaranteed: every matching doc carries the field.
		{"equality", `{"a":1}`, "a", true},
		{"equality string", `{"a":"x"}`, "a", true},
		{"gt", `{"a":{"$gt":5}}`, "a", true},
		{"gte", `{"a":{"$gte":5}}`, "a", true},
		{"range both sides", `{"a":{"$gt":1,"$lt":5}}`, "a", true},
		// Ordering ops are type-bracketed: a missing field (null) is outside any
		// non-null operand's bracket, so $lt/$lte guarantee presence too.
		{"lt", `{"a":{"$lt":5}}`, "a", true},
		{"lte", `{"a":{"$lte":5}}`, "a", true},
		{"lt string", `{"a":{"$lt":"x"}}`, "a", true},
		// {"$gt":null} matches nothing at all — vacuously present.
		{"gt null", `{"a":{"$gt":null}}`, "a", true},
		{"in non-null", `{"a":{"$in":[1,2,3]}}`, "a", true},
		{"guaranteed among many fields", `{"a":1,"b":2}`, "b", true},
		// An explicit null is present: predicates that admit it while rejecting
		// a missing field still guarantee presence.
		{"exists true", `{"a":{"$exists":true}}`, "a", true},
		{"exists true with range", `{"a":{"$exists":true,"$gt":1}}`, "a", true},
		{"type null", `{"a":{"$type":"null"}}`, "a", true},
		{"type string", `{"a":{"$type":"string"}}`, "a", true},
		{"ne null", `{"a":{"$ne":null}}`, "a", true},
		{"nin with null", `{"a":{"$nin":[null,1]}}`, "a", true},
		{"not eq null", `{"a":{"$not":{"$eq":null}}}`, "a", true},

		// NOT guaranteed: a doc missing the field can match, so a sparse index on
		// the field would drop rows.
		{"unconstrained", `{"a":1}`, "b", false},
		{"exists false", `{"a":{"$exists":false}}`, "a", false},
		{"equality to null", `{"a":null}`, "a", false},
		{"ne", `{"a":{"$ne":5}}`, "a", false},
		{"in with null", `{"a":{"$in":[1,null]}}`, "a", false},
		{"nin", `{"a":{"$nin":[5]}}`, "a", false},
		{"not", `{"a":{"$not":{"$gt":5}}}`, "a", false},
		// {"$gte":null} / {"$lte":null} match null and missing.
		{"gte null admits missing", `{"a":{"$gte":null}}`, "a", false},
		{"lte null admits missing", `{"a":{"$lte":null}}`, "a", false},

		// A sibling predicate that admits a missing leaf AND bounds the field:
		// over an array the conjuncts match leaf by leaf, so its null bound can
		// be met through a leaf the sparse index never wrote.
		{"exists true with eq null", `{"a":{"$exists":true,"$eq":null}}`, "a", false},
		{"exists true and eq null", `{"$and":[{"a":{"$exists":true}},{"a":null}]}`, "a", false},
		{"exists true with gte null", `{"a":{"$exists":true,"$gte":null}}`, "a", false},
		{"exists true with in null", `{"a":{"$exists":true,"$in":[null,1]}}`, "a", false},
		// ...or whose bounds hold every existing leaf: $ne is met by ALL leaves.
		{"exists true with ne", `{"a":{"$exists":true,"$ne":5}}`, "a", true},
		{"exists true and ne", `{"$and":[{"a":{"$exists":true}},{"a":{"$ne":5}}]}`, "a", true},
		{"exists true with nin", `{"a":{"$exists":true,"$nin":[5]}}`, "a", true},
		{"ne alone", `{"a":{"$ne":5}}`, "a", false},
		{"exists true beside or", `{"a":{"$exists":true},"$or":[{"a":null},{"a":1}]}`, "a", false},
		{"exists true beside parent elemMatch", `{"x.y":{"$exists":true},"x":{"$elemMatch":{"y":null}}}`, "x.y", false},
		// ...while one that contributes no bounds is harmless.
		{"exists true with not", `{"a":{"$exists":true,"$not":{"$gt":5}}}`, "a", true},
		{"exists true beside other field", `{"a":{"$exists":true},"b":null}`, "a", true},
		{"range beside parent elemMatch", `{"x.y":{"$gt":0},"x":{"$elemMatch":{"y":{"$gt":1}}}}`, "x.y", true},
		{"parent elemMatch alone", `{"x":{"$elemMatch":{"y":{"$gt":1}}}}`, "x.y", true},
		{"parent elemMatch on null", `{"x":{"$elemMatch":{"y":null}}}`, "x.y", false},
		// Object-form $elemMatch is existential over elements: $ne inside one
		// branch is sound for a sparse index only when that same element's
		// condition guarantees the sub-field is present, and each $all branch
		// is judged on its own.
		{"exists true beside parent elemMatch ne", `{"x.y":{"$exists":true},"x":{"$elemMatch":{"y":{"$ne":1}}}}`, "x.y", false},
		{"parent elemMatch ne alone", `{"x":{"$elemMatch":{"y":{"$ne":1}}}}`, "x.y", false},
		{"parent elemMatch exists true and ne same element", `{"x":{"$elemMatch":{"y":{"$exists":true,"$ne":1}}}}`, "x.y", true},
		{"parent elemMatch and-wrapped exists true and ne", `{"x":{"$elemMatch":{"$and":[{"y":{"$exists":true}},{"y":{"$ne":1}}]}}}`, "x.y", true},
		{"parent elemMatch type and ne same element", `{"x":{"$elemMatch":{"y":{"$type":"number","$ne":1}}}}`, "x.y", true},
		{"parent elemMatch ne null", `{"x":{"$elemMatch":{"y":{"$ne":null}}}}`, "x.y", true},
		{"parent all elemMatch split exists and ne", `{"x":{"$all":[{"$elemMatch":{"y":{"$exists":true}}},{"$elemMatch":{"y":{"$ne":1}}}]}}`, "x.y", false},
		{"parent all elemMatch unbound branch plus present ne branch", `{"x":{"$all":[{"$elemMatch":{"z":2}},{"$elemMatch":{"y":{"$exists":true,"$ne":1}}}]}}`, "x.y", true},
		{"two top-level elemMatch split exists and ne", `{"$and":[{"x":{"$elemMatch":{"y":{"$exists":true}}}},{"x":{"$elemMatch":{"y":{"$ne":1}}}}]}`, "x.y", false},
		{"exists true beside parent elemMatch nin", `{"x.y":{"$exists":true},"x":{"$elemMatch":{"y":{"$nin":[1,2]}}}}`, "x.y", true},
		{"exists true beside parent elemMatch ne mixed with size", `{"x.y":{"$exists":true},"x":{"$elemMatch":{"y":{"$ne":1}},"$size":2}}`, "x.y", true},
		{"parent elemMatch eq mixed with size", `{"x":{"$elemMatch":{"y":1},"$size":2}}`, "x.y", false},
		{"parent all elemMatch eq mixed with size", `{"x":{"$all":[{"$elemMatch":{"y":1}},{"$elemMatch":{"z":2}}],"$size":2}}`, "x.y", false},
		{"exists true beside or with elemMatch ne and bounded arm", `{"x.y":{"$exists":true},"$or":[{"x":{"$elemMatch":{"y":{"$ne":1}}}},{"x.y":2}]}`, "x.y", false},
		{"exists true beside or with elemMatch ne and unbounded arm", `{"x.y":{"$exists":true},"$or":[{"x":{"$elemMatch":{"y":{"$ne":1}}}},{"z":2}]}`, "x.y", true},
		{"exists true beside elemMatch or and ne on sub-field", `{"x.y":{"$exists":true},"x":{"$elemMatch":{"y":{"$ne":1},"$or":[{"y":2},{"y":{"$exists":true},"z":3}]}}}`, "x.y", false},
		{"exists true beside elemMatch descendant eq and ne on ancestor", `{"x.y":{"$exists":true},"x":{"$elemMatch":{"y.c":2,"y":{"$ne":1}}}}`, "x.y", false},
		{"value-form elemMatch ne on array field", `{"a":{"$elemMatch":{"$ne":1}}}`, "a", true},
		{"value-form elemMatch ne on dotted array field", `{"x.y":{"$elemMatch":{"$ne":1}}}`, "x.y", true},
		{"object-form elemMatch ne on parent array field itself", `{"a":{"$elemMatch":{"b":{"$ne":1}}}}`, "a", true},
		{"nested elemMatch split exists and ne", `{"a":{"$elemMatch":{"b.c":{"$exists":true},"b":{"$elemMatch":{"c":{"$ne":1}}}}}}`, "a.b.c", false},
		{"nested elemMatch inner exists and ne", `{"a":{"$elemMatch":{"b":{"$elemMatch":{"c":{"$exists":true,"$ne":1}}}}}}`, "a.b.c", true},

		// OR is not a conjunction — presence cannot be guaranteed.
		{"or", `{"$or":[{"a":1},{"b":2}]}`, "a", false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := MustParseCondition(tc.cond)
			assert.Equal(t, tc.want, GuaranteesPresence(f, tc.field))
		})
	}

	t.Run("size-mixed parent elemMatch contributes no sub-field bounds", func(t *testing.T) {
		for _, raw := range []string{
			`{"x.y":{"$exists":true},"x":{"$elemMatch":{"y":{"$ne":1}},"$size":2}}`,
			`{"x":{"$elemMatch":{"y":1},"$size":2}}`,
			`{"x":{"$all":[{"$elemMatch":{"y":1}},{"$elemMatch":{"z":2}}],"$size":2}}`,
		} {
			k := MustParseCondition(raw)
			if and, ok := k.(And); ok {
				k = and[1]
			}
			assert.Empty(t, k.IndexBounds("x.y", nil), raw)
		}
	})

	t.Run("programmatic pointers and nil guards", func(t *testing.T) {
		em1 := &ElemMatch{Cond: MustParseCondition(`{"y":{"$exists":true}}`)}
		em2 := &ElemMatch{Cond: MustParseCondition(`{"y":{"$ne":1}}`)}
		emSafe := &ElemMatch{Cond: MustParseCondition(`{"y":{"$exists":true,"$ne":1}}`)}

		assert.False(t, GuaranteesPresence(Key{Path: []string{"x"}, Filter: em2}, "x.y"))
		assert.True(t, GuaranteesPresence(Key{Path: []string{"x"}, Filter: emSafe}, "x.y"))

		splitAll := And{em1, em2}
		assert.False(t, GuaranteesPresence(Key{Path: []string{"x"}, Filter: &splitAll}, "x.y"))

		safeAll := And{&ElemMatch{Cond: MustParseCondition(`{"z":2}`)}, emSafe}
		assert.True(t, GuaranteesPresence(Key{Path: []string{"x"}, Filter: &safeAll}, "x.y"))

		assert.False(t, GuaranteesPresence(Key{Path: []string{"x"}, Filter: ElemMatch{}}, "x.y"))
		assert.False(t, GuaranteesPresence(Key{Path: []string{"x"}, Filter: &ElemMatch{}}, "x.y"))
		innerZero := Key{Path: []string{"b"}, Filter: ElemMatch{}}
		assert.False(t, GuaranteesPresence(Key{Path: []string{"a"}, Filter: ElemMatch{Cond: innerZero}}, "a.b.c"))
		innerNilKey := Key{Path: []string{"b"}, Filter: nil}
		assert.False(t, GuaranteesPresence(Key{Path: []string{"a"}, Filter: ElemMatch{Cond: innerNilKey}}, "a.b"))
		assert.False(t, GuaranteesPresence(Key{Path: []string{"a"}, Filter: ElemMatch{Cond: And{nil}}}, "a.b"))
		assert.False(t, GuaranteesPresence(Key{Path: []string{"x"}, Filter: (*ElemMatch)(nil)}, "x.y"))
		assert.False(t, GuaranteesPresence(Key{Path: []string{"x"}, Filter: (*And)(nil)}, "x.y"))
		assert.False(t, GuaranteesPresence(Key{Path: []string{"x"}, Filter: nil}, "x"))
		assert.False(t, GuaranteesPresence((*And)(nil), "x"))
		assert.False(t, GuaranteesPresence(Key{Path: []string{"v"}, Filter: And{NewKnn([]float32{1}, 3)}}, "v"))
		assert.False(t, GuaranteesPresence(Key{Path: []string{"a"}, Filter: And{Size{Size: 1}, ElemMatch{Cond: Or{MustParseCondition(`{"b":1}`), nil}}}}, "a.b"))
		assert.False(t, GuaranteesPresence(Key{Path: []string{"a"}, Filter: And{Size{Size: 1}, ElemMatch{Cond: (*ElemMatch)(nil)}}}, "a.b"))
	})
}

func TestPathIsParent(t *testing.T) {
	for _, tc := range []struct {
		path []string
		name string
		want bool
	}{
		{[]string{"x"}, "x.y", true},
		{[]string{"x", "y"}, "x.y.z", true},
		{[]string{"x"}, "x", false},
		{[]string{"x"}, "x.", false},
		{[]string{"x"}, "xy.z", false},
		{[]string{"x", "y"}, "x.y", false},
		{nil, "x", false},
	} {
		assert.Equal(t, tc.want, pathIsParent(tc.path, tc.name), "%v vs %q", tc.path, tc.name)
	}
}

func TestPathIs(t *testing.T) {
	for _, tc := range []struct {
		path []string
		name string
		want bool
	}{
		{[]string{"a"}, "a", true},
		{[]string{"a", "b"}, "a.b", true},
		{[]string{"a", "b"}, "a.bc", false},
		{[]string{"a", "b"}, "a", false},
		{[]string{"a"}, "a.b", false},
		{[]string{"ab"}, "a.b", false},
		{[]string{"a", "b"}, "ab", false},
		{nil, "", false},
	} {
		assert.Equal(t, tc.want, pathIs(tc.path, tc.name), "%v vs %q", tc.path, tc.name)
	}
}
