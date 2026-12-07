package anyencutil

import (
	"github.com/anyproto/any-store/v2/anyenc"
)

// FillNulls gives each field and array element of v that holds a nil
// *anyenc.Value an explicit null from a, in place, at every level. Built in
// Go, Set("x", nil) or SetArrayItem(i, nil) leaves a nil value: it marshals
// as null, but code reading the value in memory takes it for a missing one
// (Get returns nil for both). Filled, the value reads as its marshalled form
// does. A value without a nil is left as it is.
//
// v is changed: fill a copy the caller owns, not a value that belongs to
// someone else. The walk follows v without a depth bound, so a value that
// contains itself would recurse until the stack ran out; bound v first.
func FillNulls(a *anyenc.Arena, v *anyenc.Value) {
	switch v.Type() {
	case anyenc.TypeObject:
		obj := v.GetObject()
		var nils []string
		obj.Visit(func(k []byte, f *anyenc.Value) {
			if f == nil {
				nils = append(nils, string(k))
			} else {
				FillNulls(a, f)
			}
		})
		for _, k := range nils {
			obj.Set(k, a.NewNull())
		}
	case anyenc.TypeArray:
		for i, e := range v.GetArray() {
			if e == nil {
				v.SetArrayItem(i, a.NewNull())
			} else {
				FillNulls(a, e)
			}
		}
	}
}
