package anyenc

import (
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"slices"
	"strconv"
	"unsafe"

	"github.com/klauspost/compress/s2"
	"github.com/valyala/fastjson"
)

var valueSize = unsafe.Sizeof(Value{})

// Value represents one decoded value.
type Value struct {
	o Object
	a []*Value
	v []byte
	n float64
	t Type
}

type keyValue struct {
	key   string
	value *Value
}

// Set sets a (key, value) entry in the array or object v.
func (v *Value) Set(key string, value *Value) {
	if v == nil {
		return
	}
	if v.t == TypeObject {
		v.o.Set(key, value)
		return
	}
	if v.t == TypeArray {
		idx, err := strconv.Atoi(key)
		if err != nil || idx < 0 {
			return
		}
		v.SetArrayItem(idx, value)
	}
}

// Del deletes a value by key.
func (v *Value) Del(key string) {
	if v == nil {
		return
	}
	if v.t == TypeObject {
		v.o.Del(key)
		return
	}
	if v.t == TypeArray {
		n, err := strconv.Atoi(key)
		if err != nil || n < 0 || n >= len(v.a) {
			return
		}
		v.a = append(v.a[:n], v.a[n+1:]...)
	}
}

// SetArrayItem sets the value in the array v at the specified index.
func (v *Value) SetArrayItem(idx int, value *Value) {
	if v == nil || v.t != TypeArray {
		return
	}
	for idx >= len(v.a) {
		v.a = append(v.a, valueNull)
	}
	v.a[idx] = value
}

// Get returns a value by the given key path.
//
// Array indexes may be represented as decimal numbers in keys.
//
// Returns nil for non-existing key paths.
//
// The returned value is valid until Parse is called on the parser that returned v.
func (v *Value) Get(keys ...string) *Value {
	if v == nil {
		return nil
	}
	for _, key := range keys {
		if v.t == TypeObject {
			v = v.o.Get(key)
			if v == nil {
				return nil
			}
		} else if v.t == TypeArray {
			n, ok := ParseIndexSegment(key)
			if !ok || n < 0 || n >= len(v.a) {
				return nil
			}
			v = v.a[n]
		} else {
			return nil
		}
	}
	return v
}

// Float64 returns the value as a float64 or an error if it's not a number.
func (v *Value) Float64() (float64, error) {
	if v.Type() != TypeNumber {
		return 0, fmt.Errorf("value doesn't contain number; it contains %s", v.Type())
	}
	return v.n, nil
}

// Int returns the value as an int or an error if it's not a number.
func (v *Value) Int() (int, error) {
	n, err := v.Float64()
	if err != nil {
		return 0, err
	}
	return int(n), nil
}

// StringBytes returns the value as a byte slice or an error if it's not a string.
// Warning: the returned value is not a copy.
func (v *Value) StringBytes() ([]byte, error) {
	if v.Type() != TypeString {
		return nil, fmt.Errorf("value doesn't contain string; it contains %s", v.Type())
	}
	return v.v, nil
}

// Bytes returns the binary data for a binary type or an error if it's not binary.
// Warning: the returned value is not a copy.
func (v *Value) Bytes() ([]byte, error) {
	if v.Type() != TypeBinary {
		return nil, fmt.Errorf("value doesn't contain binary; it contains %s", v.Type())
	}
	return v.v, nil
}

// AppendBytes appends binary data to the given byte slice from a binary type value.
func (v *Value) AppendBytes(b []byte) ([]byte, error) {
	if r, err := v.Bytes(); err != nil {
		return nil, err
	} else {
		return append(b, r...), nil
	}
}

// Array returns the value as an array of values or an error if it's not an array.
func (v *Value) Array() ([]*Value, error) {
	if v.Type() != TypeArray {
		return nil, fmt.Errorf("value doesn't contain array; it contains %s", v.Type())
	}
	return v.a, nil
}

// Object returns the value as an object or an error if it's not an object.
func (v *Value) Object() (*Object, error) {
	if v.Type() != TypeObject {
		return nil, fmt.Errorf("value doesn't contain object; it contains %s", v.Type())
	}
	return &v.o, nil
}

// Bool returns the value as a boolean or an error if it's not a boolean.
func (v *Value) Bool() (bool, error) {
	switch v.Type() {
	case TypeTrue:
		return true, nil
	case TypeFalse:
		return false, nil
	default:
		return false, fmt.Errorf("value doesn't contain bool; it contains %s", v.Type())
	}
}

// GetFloat64 returns a float64 from the given path or 0 if the value is not a number.
func (v *Value) GetFloat64(keys ...string) float64 {
	vv := v.Get(keys...)
	if vv.Type() != TypeNumber {
		return 0
	}
	return vv.n
}

// GetInt returns an int from the given path or 0 if the value is not a number.
func (v *Value) GetInt(keys ...string) int {
	vv := v.Get(keys...)
	if vv.Type() != TypeNumber {
		return 0
	}
	return int(vv.n)
}

// GetString returns a string from the given path or an empty string if the value is not a string.
func (v *Value) GetString(keys ...string) string {
	vv := v.Get(keys...)
	if vv.Type() != TypeString {
		return ""
	}
	return string(vv.v)
}

// GetStringBytes returns a byte slice from the given path or nil if the value is not a string.
func (v *Value) GetStringBytes(keys ...string) []byte {
	vv := v.Get(keys...)
	if vv.Type() != TypeString {
		return nil
	}
	return vv.v
}

// GetBytes returns a byte slice from the given path or nil if the value is not binary.
func (v *Value) GetBytes(keys ...string) []byte {
	vv := v.Get(keys...)
	if vv.Type() != TypeBinary {
		return nil
	}
	return vv.v
}

// GetArray returns an array from the given path or nil if the value is not an array.
func (v *Value) GetArray(keys ...string) []*Value {
	vv := v.Get(keys...)
	if vv.Type() != TypeArray {
		return nil
	}
	return vv.a
}

// GetObject returns an object from the given path or nil if the value is not an object.
func (v *Value) GetObject(keys ...string) *Object {
	vv := v.Get(keys...)
	if vv.Type() != TypeObject {
		return nil
	}
	return &vv.o
}

// GetBool returns true if the value at the path is a boolean true, or false otherwise.
func (v *Value) GetBool(keys ...string) bool {
	vv := v.Get(keys...)
	if vv.Type() == TypeTrue {
		return true
	}
	return false
}

// Type returns the type of the value.
func (v *Value) Type() Type {
	if v == nil {
		return TypeNull
	}
	return v.t
}

// MarshalTo appends the value to the given byte slice. You can pass nil as dst.
func (v *Value) MarshalTo(dst []byte) []byte {
	if v == nil {
		return append(dst, byte(TypeNull))
	}
	switch v.t {
	case TypeObject:
		return v.marshalObject(dst)
	case TypeArray:
		dst = append(dst, byte(TypeArray))
		for _, av := range v.a {
			dst = av.MarshalTo(dst)
		}
		dst = append(dst, EOS)
	case TypeString:
		dst = append(dst, byte(TypeString))
		// Open-coded fused scan+copy (see escape.go): short NUL-free strings
		// — the overwhelmingly common case — stream per byte exactly like the
		// historical appendIgnoreEOS (bulk append would be a memmove call,
		// slower for the typical 2-16 byte string). On an EOS hit, roll back
		// and take the escaping cold path.
		if len(v.v) > 32 {
			dst = appendEscapedSlow(dst, v.v)
		} else {
			mark := len(dst)
			dst = slices.Grow(dst, len(v.v)+1)
			clean := true
			for i := 0; i < len(v.v); i++ {
				if v.v[i] == EOS {
					clean = false
					break
				}
				dst = append(dst, v.v[i])
			}
			if !clean {
				dst = appendEscapedSlow(dst[:mark], v.v)
			}
		}
		dst = append(dst, EOS)
	case TypeNumber:
		dst = append(dst, byte(TypeNumber))
		dst = AppendFloat64(dst, v.n)
	case TypeNull:
		dst = append(dst, byte(TypeNull))
	case TypeTrue:
		dst = append(dst, byte(TypeTrue))
	case TypeFalse:
		dst = append(dst, byte(TypeFalse))
	case TypeBinary:
		dst = append(dst, byte(TypeBinary))
		dst = binary.BigEndian.AppendUint32(dst, uint32(len(v.v)))
		return append(dst, v.v...)
	case TypeVectorF32:
		dst = append(dst, byte(TypeVectorF32))
		dst = binary.BigEndian.AppendUint32(dst, uint32(len(v.v)))
		return append(dst, v.v...)
	case TypeObjectID:
		// Fixed 13 bytes: tag + 12 raw big-endian bytes. No length prefix
		// (unlike Binary/Vector); the width is a constant.
		dst = append(dst, byte(TypeObjectID))
		return append(dst, v.v...)
	case TypeDateTime:
		// Fixed 9 bytes: tag + 8 offset-binary millis bytes (see datetime.go).
		dst = append(dst, byte(TypeDateTime))
		return append(dst, v.v...)
	}
	return dst
}

// CompressMinSize is the minimum marshaled object size (in bytes) for S2 compression.
// Below this threshold, compression overhead exceeds savings.
const CompressMinSize = 256

// IsSizeBigger reports whether the marshaled size of v exceeds n bytes.
// It walks the value tree counting bytes without allocating or marshaling.
func (v *Value) IsSizeBigger(n int) bool {
	return v.estimateSize(n) > n
}

// estimateSize returns the marshaled size of v, but stops early once it exceeds
// limit. Escape bytes (strings/keys containing EOS, keys with a reserved first
// byte — see escape.go) are not counted, so the result is a lower bound; for the
// compression-threshold heuristic an occasional underestimate is harmless.
func (v *Value) estimateSize(limit int) int {
	if v == nil {
		return 1 // TypeNull
	}
	switch v.t {
	case TypeNull, TypeTrue, TypeFalse:
		return 1
	case TypeNumber:
		return 9 // type byte + 8 bytes float64
	case TypeString:
		return 1 + len(v.v) + 1 // type + data + EOS
	case TypeBinary:
		return 1 + 4 + len(v.v) // type + length + data
	case TypeVectorF32:
		return 1 + 4 + len(v.v) // type + length + packed f32 data
	case TypeObjectID:
		return 1 + objectIDLen // type + 12 fixed bytes (no length header)
	case TypeDateTime:
		return 1 + dateTimeLen // type + 8 fixed bytes (no length header)
	case TypeArray:
		size := 2 // type + EOS
		for _, av := range v.a {
			size += av.estimateSize(limit - size)
			if size > limit {
				return size
			}
		}
		return size
	case TypeObject:
		size := 2 // type + EOS
		for _, kv := range v.o.kvs {
			if len(kv.key) == 0 {
				size += 1 + 1 // emptyKey + EOS
			} else {
				size += len(kv.key) + 1 // key + EOS
			}
			size += kv.value.estimateSize(limit - size)
			if size > limit {
				return size
			}
		}
		return size
	default:
		return 1
	}
}

// s2MaxEncodedLen is s2.MaxEncodedLen, a variable so that a test can stand in
// for an input past the encoder's block limit.
var s2MaxEncodedLen = s2.MaxEncodedLen

// MarshalCompressed marshals the value with S2 compression (objects only).
// For non-object values or objects smaller than CompressMinSize, falls back to MarshalTo.
// So it does for an object whose plain encoding is over 1 GiB, the largest
// the decoders expand, and for one that compression does not shrink.
// scratch is a reusable buffer for intermediate marshal; returns updated scratch for reuse.
func (v *Value) MarshalCompressed(dst, scratch []byte) ([]byte, []byte) {
	if v == nil || v.t != TypeObject || !v.IsSizeBigger(CompressMinSize) {
		return v.MarshalTo(dst), scratch
	}
	// Marshal object into scratch
	scratch = v.MarshalTo(scratch[:0])
	// Keep plain what could not be read back compressed, or not compressed
	// at all: the decoders refuse a compressed object whose plain size is
	// over decompressedLimit, and the encoder panics on an input past its
	// block limit, for which MaxEncodedLen answers a negative size. The
	// plain form of such an object is too large for a record; the store's
	// write reports that, with the size it has here.
	maxComp := s2MaxEncodedLen(len(scratch))
	if len(scratch) > decompressedLimit || maxComp < 0 {
		return append(dst, scratch...), scratch
	}
	headerStart := len(dst)
	dst = append(dst, byte(TypeCompressedObjectS2))
	dst = append(dst, 0, 0, 0, 0) // placeholder for compressed length
	hdrLen := len(dst) - headerStart
	// Ensure dst has enough capacity for s2 output
	if needed := len(dst) + maxComp; cap(dst) < needed {
		newDst := make([]byte, len(dst), needed)
		copy(newDst, dst)
		dst = newDst
	}
	// Encode directly into dst tail (s2 writes from position 0 of its dst arg)
	compressed := s2.Encode(dst[len(dst):], scratch)
	// Keep-plain fallback: a high-entropy object (encrypted or pre-compressed
	// payloads) S2-encodes to at least its plain size, and the compressed form
	// additionally costs a full decode+copy on every future parse. The plain
	// TypeObject encoding is already in scratch and every reader dispatches on
	// the leading type byte, so storing it instead is byte-compatible with
	// existing data and readers.
	if len(compressed)+hdrLen >= len(scratch) {
		dst = append(dst[:headerStart], scratch...)
		return dst, scratch
	}
	dst = dst[:len(dst)+len(compressed)]
	compLen := uint32(len(compressed))
	binary.BigEndian.PutUint32(dst[headerStart+1:], compLen)
	return dst, scratch
}

func (v *Value) marshalObject(dst []byte) []byte {
	dst = append(dst, byte(TypeObject))
	for _, kv := range v.o.kvs {
		// Open-coded fused scan+copy for the common key shape (see the
		// TypeString case and escape.go); empty, reserved-leading-byte, long
		// or NUL-containing keys take the cold path.
		key := kv.key
		if len(key) == 0 || len(key) > 32 || key[0] <= emptyKey || key[0] == ^EOS {
			dst = appendEscapedKey(dst, key)
		} else {
			mark := len(dst)
			dst = slices.Grow(dst, len(key)+1)
			clean := true
			for i := 0; i < len(key); i++ {
				if key[i] == EOS {
					clean = false
					break
				}
				dst = append(dst, key[i])
			}
			if clean {
				dst = append(dst, EOS)
			} else {
				dst = appendEscapedKey(dst[:mark], key)
			}
		}
		dst = kv.value.MarshalTo(dst)
	}
	return append(dst, EOS)
}

// FastJson converts Value to fastjson.Value using the provided arena.
func (v *Value) FastJson(a *fastjson.Arena) *fastjson.Value {
	switch v.Type() {
	case TypeNumber:
		return a.NewNumberFloat64(v.n)
	case TypeString:
		return a.NewStringBytes(v.v)
	case TypeBinary:
		// Extended-JSON wrapper (see extjson.go) so the type round-trips through
		// JSON; NewFromFastJson decodes {"$binary": "<base64>"} back to binary.
		return extWrapFastJson(a, extTagBinary, a.NewString(base64.StdEncoding.EncodeToString(v.v)))
	case TypeVectorF32:
		fs := bytesAsF32(v.v)
		arr := a.NewArray()
		for i, f := range fs {
			arr.SetArrayItem(i, a.NewNumberFloat64(float64(f)))
		}
		return extWrapFastJson(a, extTagVector, arr)
	case TypeObjectID:
		id, _ := v.ObjectID()
		return extWrapFastJson(a, extTagObjectID, a.NewString(id.Hex()))
	case TypeDateTime:
		t, _ := v.DateTime()
		// RFC3339 parses only years 0..9999; outside that range the string form
		// would not round-trip, so emit the raw Unix millis (the decoder in
		// extjson.go accepts {"$date": <number>}).
		if y := t.Year(); y < 0 || y > 9999 {
			ms, _ := v.DateTimeMillis()
			return extWrapFastJson(a, extTagDate, a.NewNumberInt(int(ms)))
		}
		return extWrapFastJson(a, extTagDate, a.NewString(t.Format(dateTimeJsonLayout)))
	case TypeArray:
		arr := a.NewArray()
		for i, av := range v.a {
			arr.SetArrayItem(i, av.FastJson(a))
		}
		return arr
	case TypeObject:
		obj := a.NewObject()
		for _, kv := range v.o.kvs {
			obj.Set(kv.key, kv.value.FastJson(a))
		}
		return obj
	case TypeTrue:
		return a.NewTrue()
	case TypeFalse:
		return a.NewFalse()
	case TypeNull:
		return a.NewNull()
	default:
		panic(fmt.Errorf("unexpected type: %s", v.Type()))
	}
}

// String returns a string (JSON) representation of the value. Use it for debugging purposes only.
func (v *Value) String() string {
	return v.FastJson(&fastjson.Arena{}).String()
}

// GoType converts the value to a Go primitive type.
//
// Numbers are always float64.
// Arrays are []any.
// Objects are map[string]any.
func (v *Value) GoType() any {
	switch v.Type() {
	case TypeNumber:
		return v.n
	case TypeString:
		return string(v.v)
	case TypeBinary:
		return append([]byte{}, v.v...)
	case TypeVectorF32:
		fs := bytesAsF32(v.v)
		res := make([]any, len(fs))
		for i, f := range fs {
			res[i] = float64(f)
		}
		return res
	case TypeObjectID:
		id, _ := v.ObjectID()
		return id.Hex()
	case TypeDateTime:
		t, _ := v.DateTime()
		return t
	case TypeArray:
		res := make([]any, len(v.a))
		for i, av := range v.a {
			res[i] = av.GoType()
		}
		return res
	case TypeObject:
		obj := make(map[string]any)
		for _, kv := range v.o.kvs {
			obj[kv.key] = kv.value.GoType()
		}
		return obj
	case TypeTrue:
		return true
	case TypeFalse:
		return false
	case TypeNull:
		return nil
	default:
		panic(fmt.Errorf("unexpected type: %s", v.Type()))
	}
}
