package anyencutil

import (
	"fmt"
	"math"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/anyproto/any-store/v2/anyenc"
)

func TestEqual(t *testing.T) {
	t.Run("equal", func(t *testing.T) {
		var equalList = [][2]string{
			{`0`, `0`},
			{`"1"`, `"1"`},
			{`true`, `true`},
			{`false`, `false`},
			{`null`, `null`},
			{`[0,"1",2.2,null]`, `[0,"1",2.2,null]`},
			{`{"a":1, "b":2}`, `{"a":1, "b":2}`},
			{`{"b":2, "a":1}`, `{"a":1, "b":2}`},
		}
		for _, v := range equalList {
			assert.True(t, Equal(anyenc.MustParseJson(v[0]), anyenc.MustParseJson(v[1])), v[0], v[1])
		}
	})
	t.Run("not equal", func(t *testing.T) {
		var equalList = [][2]string{
			{`0`, `"0"`},
			{`1`, `2`},
			{`true`, `false`},
			{`[0]`, `[0,1]`},
			{`[0,2]`, `[0,1]`},
			{`{"a":1, "b":2}`, `{"a":1, "b":2, "c": 3}`},
			{`{"a":2, "b":2}`, `{"a":1, "b":2}`},
			{`{"a1":2, "b":2}`, `{"a":1, "b":2}`},
			{`{}`, `{"a":1}`},
		}
		for _, v := range equalList {
			assert.False(t, Equal(anyenc.MustParseJson(v[0]), anyenc.MustParseJson(v[1])), v[0], v[1])
		}
	})
	t.Run("nan", func(t *testing.T) {
		arena := &anyenc.Arena{}
		nan := func() *anyenc.Value { return arena.NewNumberFloat64(math.NaN()) }

		assert.True(t, Equal(nan(), nan()))
		assert.False(t, Equal(nan(), arena.NewNumberFloat64(0)))
		assert.False(t, Equal(arena.NewNumberFloat64(1), nan()))

		arr1 := arena.NewArray()
		arr1.SetArrayItem(0, nan())
		arr2 := arena.NewArray()
		arr2.SetArrayItem(0, nan())
		assert.True(t, Equal(arr1, arr2))

		obj1 := arena.NewObject()
		obj1.Set("n", nan())
		obj2 := arena.NewObject()
		obj2.Set("n", nan())
		assert.True(t, Equal(obj1, obj2))
	})
	t.Run("bytes type", func(t *testing.T) {
		arena := &anyenc.Arena{}

		bytes1 := []byte{1, 2, 3, 4, 5}
		bytes2 := []byte{1, 2, 3, 4, 5}
		bytes3 := []byte{1, 2, 3, 4, 6}

		val1 := arena.NewBinary(bytes1)
		val2 := arena.NewBinary(bytes2)
		val3 := arena.NewBinary(bytes3)

		assert.True(t, Equal(val1, val2))
		assert.False(t, Equal(val1, val3))

		emptyBytes1 := arena.NewBinary([]byte{})
		emptyBytes2 := arena.NewBinary([]byte{})
		assert.True(t, Equal(emptyBytes1, emptyBytes2))
		assert.False(t, Equal(emptyBytes1, val1))
	})
	t.Run("bytes vs other types", func(t *testing.T) {
		arena := &anyenc.Arena{}

		bytesVal := arena.NewBinary([]byte{1, 2, 3})
		strVal := anyenc.MustParseJson(`"123"`)
		numVal := anyenc.MustParseJson(`123`)

		assert.False(t, Equal(bytesVal, strVal))
		assert.False(t, Equal(bytesVal, numVal))
	})
	t.Run("wide and reordered objects", func(t *testing.T) {
		a := &anyenc.Arena{}
		o1 := a.NewObject()
		o2 := a.NewObject()
		oDiffLast := a.NewObject()
		oRev := a.NewObject()
		for i := 0; i < 200; i++ {
			k := fmt.Sprintf("field_%04d", i)
			o1.Set(k, a.NewNumberInt(i))
			o2.Set(k, a.NewNumberInt(i))
			v := i
			if i == 199 {
				v = -1
			}
			oDiffLast.Set(k, a.NewNumberInt(v))
		}
		for i := 199; i >= 0; i-- {
			oRev.Set(fmt.Sprintf("field_%04d", i), a.NewNumberInt(i))
		}
		assert.True(t, Equal(o1, o2))
		assert.True(t, Equal(o1, oRev))
		assert.False(t, Equal(o1, oDiffLast))
		assert.False(t, Equal(oRev, oDiffLast))

		// Reordered nil *Value fields stay symmetric.
		nilA := a.NewObject()
		nilA.Set("x", nil)
		nilA.Set("y", a.NewNumberInt(1))
		nilB := a.NewObject()
		nilB.Set("y", a.NewNumberInt(1))
		nilB.Set("x", nil)
		assert.True(t, Equal(nilA, nilB))
		assert.True(t, Equal(nilB, nilA))

		// Duplicate keys in malformed wire bytes match 1-to-1 symmetrically.
		dup1, err := anyenc.Parse([]byte{
			byte(anyenc.TypeObject),
			'a', 0, byte(anyenc.TypeTrue),
			'a', 0, byte(anyenc.TypeTrue),
			'b', 0, byte(anyenc.TypeFalse),
			0,
		})
		assert.NoError(t, err)
		dup2, err := anyenc.Parse([]byte{
			byte(anyenc.TypeObject),
			'a', 0, byte(anyenc.TypeTrue),
			'b', 0, byte(anyenc.TypeFalse),
			'a', 0, byte(anyenc.TypeFalse),
			0,
		})
		assert.NoError(t, err)
		assert.False(t, Equal(dup1, dup2))
		assert.False(t, Equal(dup2, dup1))
	})
}

func BenchmarkEqual_WideObject(b *testing.B) {
	a := &anyenc.Arena{}
	o1 := a.NewObject()
	o2 := a.NewObject()
	for i := 0; i < 1000; i++ {
		k := fmt.Sprintf("field_%04d", i)
		o1.Set(k, a.NewNumberInt(i))
		v := i
		if i == 999 {
			v = -1
		}
		o2.Set(k, a.NewNumberInt(v))
	}
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = Equal(o1, o2)
	}
}

func BenchmarkEqual(b *testing.B) {
	var ja = anyenc.MustParseJson(`{"a":"b", "c":["d", "e"], "f":1, "g": {"a":true, "b":null}}`)
	var jb = anyenc.MustParseJson(`{"a":"b", "c":["d", "e"], "f":1, "g": {"a":true, "b":null}}`)
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = Equal(ja, jb)
	}
}
