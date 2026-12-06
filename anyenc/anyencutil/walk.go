package anyencutil

import (
	"fmt"
	"strconv"

	"github.com/anyproto/any-store/v2/anyenc"
)

// MaxArrayPadding is the largest number of null elements a numeric path
// segment may add to an array to reach its index: {"$set": {"arr.N": v}} on
// an array of length L appends N-L nulls before v. The limit and the reason
// text, "can't backfill more than 1500000 elements", are MongoDB's
// (kMaxPaddingAllowed, maybePadTo in update/path_support.cpp); the error
// prefixes the reason with the field, and has no code and no errors.Is
// target. The limit stops one path segment from asking for an allocation
// proportional to a number the caller wrote. A segment naming an index at most MaxArrayPadding
// is never refused by it.
const MaxArrayPadding = 1_500_000

// paddingExceeds reports whether setting index idx of an array of length n
// needs more than MaxArrayPadding nulls. idx and n are non-negative, so the
// difference cannot overflow.
func paddingExceeds(idx, n int) bool {
	return idx-n > MaxArrayPadding
}

// isUnsignedDigits reports whether s is a non-empty string of ASCII decimal
// digits with no sign, matching MongoDB's array-index segment rule.
func isUnsignedDigits(s string) bool {
	if len(s) == 0 {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

// setArrayItem stores value at the index the path segment names, padding arr
// with nulls up to it. It refuses, before anything is allocated, a segment
// that is not an unsigned decimal int or that needs more than MaxArrayPadding
// nulls.
func setArrayItem(arr *anyenc.Value, path string, value *anyenc.Value) error {
	if !isUnsignedDigits(path) {
		return fmt.Errorf("cannot create field '%s' in element %s", path, arr.String())
	}
	idx, err := strconv.Atoi(path) // an index that overflows int is an error here
	if err != nil || idx < 0 {
		return fmt.Errorf("cannot create field '%s' in element %s", path, arr.String())
	}
	if elems, _ := arr.Array(); paddingExceeds(idx, len(elems)) {
		return fmt.Errorf("cannot create field '%s': can't backfill more than %d elements", path, MaxArrayPadding)
	}
	arr.SetArrayItem(idx, value)
	return nil
}

// Walk walks to the given path and calls the "finalize" function that can replace the value.
// If create == true path will be created.
//
// An unsigned decimal segment into an array sets that element, padding the
// array with nulls when the index is past its end; padding by more than
// MaxArrayPadding elements is an error and leaves the array as it was.
func Walk(a *anyenc.Arena, v *anyenc.Value, fieldPath []string, create bool, finalize func(prevValue *anyenc.Value, value *anyenc.Value) (res *anyenc.Value, err error)) (err error) {
	prevField := v
	for i, path := range fieldPath {
		if prevField == nil || (prevField.Type() != anyenc.TypeObject && prevField.Type() != anyenc.TypeArray) {
			if !create {
				return nil
			}
			return fmt.Errorf("cannot create field '%s' in element %s", path, prevField.String())
		}
		var field *anyenc.Value
		if prevField.Type() != anyenc.TypeArray || isUnsignedDigits(path) {
			field = prevField.Get(path)
		}
		if i == len(fieldPath)-1 {
			var newVal *anyenc.Value
			if newVal, err = finalize(prevField, field); err != nil {
				return
			}
			if newVal == nil {
				if field != nil {
					prevField.Del(path)
				}
				return
			}
			if prevField.Type() == anyenc.TypeArray {
				return setArrayItem(prevField, path, newVal)
			} else {
				prevField.Set(path, newVal)
			}
			return
		} else {
			if field == nil {
				if create {
					field = a.NewObject()
				} else {
					return nil
				}
			} else {
				switch field.Type() {
				case anyenc.TypeObject:
				case anyenc.TypeArray:
				default:
					return fmt.Errorf("cannot create field '%s' in element %s", fieldPath[i+1], field.String())
				}
			}
			if prevField.Type() == anyenc.TypeArray {
				if err = setArrayItem(prevField, path, field); err != nil {
					return err
				}
			} else {
				prevField.Set(path, field)
			}
			prevField = field
		}
	}
	return
}
