package anyencutil

import (
	"bytes"

	"github.com/anyproto/any-store/v2/anyenc"
)

type Value struct {
	Value *anyenc.Value
	p     *anyenc.Parser
	buf   []byte
}

func (v *Value) FillCopy(fv *anyenc.Value) {
	v.buf = fv.MarshalTo(v.buf[:0])
	if v.p == nil {
		v.p = &anyenc.Parser{}
	}
	v.Value, _ = v.p.Parse(v.buf)
	return
}

func (v *Value) Equal(b *anyenc.Value) bool {
	return Equal(v.Value, b)
}

// Equal checks if two JSON values are equal
func Equal(a, b *anyenc.Value) bool {
	if a == b {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	if a.Type() != b.Type() {
		return false
	}
	switch a.Type() {
	case anyenc.TypeArray:
		return equalArray(a, b)
	case anyenc.TypeObject:
		return equalObject(a, b)
	case anyenc.TypeString:
		return bytes.Equal(a.GetStringBytes(), b.GetStringBytes())
	case anyenc.TypeNumber:
		af, bf := a.GetFloat64(), b.GetFloat64()
		// NaN never equals itself under ==; MongoDB compares NaN as equal to NaN.
		return af == bf || (af != af && bf != bf)
	case anyenc.TypeBinary:
		return bytes.Equal(a.GetBytes(), b.GetBytes())
	case anyenc.TypeVectorF32:
		// Single memcmp over the packed bytes: alloc-free, bit-exact.
		return bytes.Equal(a.VectorBytes(), b.VectorBytes())
	case anyenc.TypeObjectID:
		// [12]byte is comparable; == is alloc-free and bit-exact.
		ai, _ := a.ObjectID()
		bi, _ := b.ObjectID()
		return ai == bi
	case anyenc.TypeDateTime:
		am, _ := a.DateTimeMillis()
		bm, _ := b.DateTimeMillis()
		return am == bm
	}
	return true
}

func equalArray(a *anyenc.Value, b *anyenc.Value) bool {
	aa := a.GetArray()
	ba := b.GetArray()
	if len(aa) != len(ba) {
		return false
	}
	for i := range aa {
		if !Equal(aa[i], ba[i]) {
			return false
		}
	}
	return true
}

func equalObject(a *anyenc.Value, b *anyenc.Value) bool {
	aa := a.GetObject()
	ba := b.GetObject()
	n := aa.Len()
	if n != ba.Len() {
		return false
	}
	for i := 0; i < n; i++ {
		ka, va := aa.Field(i)
		kb, vb := ba.Field(i)
		if ka == kb {
			if !Equal(va, vb) {
				return false
			}
			continue
		}
		rem := n - i
		var stackMatched [64]bool
		var matched []bool
		if rem <= len(stackMatched) {
			matched = stackMatched[:rem]
		} else {
			matched = make([]bool, rem)
		}
		for j := i; j < n; j++ {
			kaj, vaj := aa.Field(j)
			found := false
			for k := i; k < n; k++ {
				if matched[k-i] {
					continue
				}
				kbk, vbk := ba.Field(k)
				if kaj == kbk && Equal(vaj, vbk) {
					matched[k-i] = true
					found = true
					break
				}
			}
			if !found {
				return false
			}
		}
		return true
	}
	return true
}
