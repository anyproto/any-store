package anyencutil

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/anyproto/any-store/v2/anyenc"
)

func TestFillNulls(t *testing.T) {
	// requireNoNil fails when a field or element of v, at any level, is nil.
	var requireNoNil func(t *testing.T, v *anyenc.Value)
	requireNoNil = func(t *testing.T, v *anyenc.Value) {
		switch v.Type() {
		case anyenc.TypeObject:
			v.GetObject().Visit(func(k []byte, f *anyenc.Value) {
				require.NotNil(t, f, "field %q", k)
				requireNoNil(t, f)
			})
		case anyenc.TypeArray:
			for i, e := range v.GetArray() {
				require.NotNil(t, e, "element %d", i)
				requireNoNil(t, e)
			}
		}
	}

	t.Run("nil field", func(t *testing.T) {
		a := &anyenc.Arena{}
		v := a.NewObject()
		v.Set("a", nil)
		v.Set("b", a.NewNumberInt(1))
		v.Set("c", nil)
		FillNulls(a, v)
		requireNoNil(t, v)
		assert.Equal(t, anyenc.TypeNull, v.Get("a").Type())
		assert.Equal(t, `{"a":null,"b":1,"c":null}`, v.String())
	})

	t.Run("nil element", func(t *testing.T) {
		a := &anyenc.Arena{}
		v := a.NewArray()
		v.SetArrayItem(0, nil)
		v.SetArrayItem(1, a.NewNumberInt(1))
		v.SetArrayItem(2, nil)
		FillNulls(a, v)
		requireNoNil(t, v)
		assert.Equal(t, `[null,1,null]`, v.String())
	})

	t.Run("nested", func(t *testing.T) {
		a := &anyenc.Arena{}
		o := a.NewObject()
		o.Set("x", nil)
		el := a.NewObject()
		el.Set("y", nil)
		inner := a.NewArray()
		inner.SetArrayItem(0, nil)
		arr := a.NewArray()
		arr.SetArrayItem(0, el)
		arr.SetArrayItem(1, inner)
		v := a.NewObject()
		v.Set("o", o)
		v.Set("a", arr)
		want := v.String()
		FillNulls(a, v)
		requireNoNil(t, v)
		assert.Equal(t, `{"o":{"x":null},"a":[{"y":null},[null]]}`, v.String())
		assert.Equal(t, want, v.String(), "the marshalled form is the same")
	})

	t.Run("no nil is left as it is", func(t *testing.T) {
		v := anyenc.MustParseJson(`{"a":null,"b":[1,null,{"c":"d"}],"e":{"f":[]}}`)
		b, e := v.Get("b"), v.Get("e")
		a := &anyenc.Arena{}
		allocs := testing.AllocsPerRun(100, func() { FillNulls(a, v) })
		assert.Zero(t, allocs)
		assert.Same(t, b, v.Get("b"))
		assert.Same(t, e, v.Get("e"))
		assert.Equal(t, `{"a":null,"b":[1,null,{"c":"d"}],"e":{"f":[]}}`, v.String())
	})

	t.Run("scalar and nil", func(t *testing.T) {
		a := &anyenc.Arena{}
		FillNulls(a, nil)
		n := a.NewNumberInt(1)
		FillNulls(a, n)
		assert.Equal(t, `1`, n.String())
	})
}
