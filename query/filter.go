package query

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"regexp"
	"regexp/syntax"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/valyala/fastjson"

	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-store/v2/syncpool"
	"unsafe"
)

// Filter is built once (ParseCondition or a constructor) and is immutable
// afterwards: it may be shared by any number of queries running concurrently.
// Ok and IndexBounds never mutate filter state and need no synchronization;
// bound bytes returned by IndexBounds that alias filter memory are clipped to
// cap == len so downstream appends reallocate instead of writing into the
// shared filter. Pinned by TestFilterConcurrentReuse and
// TestIndexBounds_FilterOwnedBytesAreCapped; see docs/query-filter-contract.md.
type Filter interface {
	// Ok evaluates whether the given value satisfies the filter condition.
	// docBuf is optional and can be nil, it's used to reuse memory between
	// calls: with a warm per-query DocBuffer, Ok is alloc-free
	// (TestFilterOkAllocFree).
	Ok(v *anyenc.Value, docBuf *syncpool.DocBuffer) bool

	// IndexBounds appends bounds to the bs for the given field if it is applicable
	IndexBounds(fieldName string, bs Bounds) (bounds Bounds)

	fmt.Stringer
}

type CompOp uint8

var orExpressionLimit = 10000

const (
	CompOpEq CompOp = iota
	CompOpGt
	CompOpGte
	CompOpLt
	CompOpLte
	CompOpNe
)

func NewComp(op CompOp, value any) *Comp {
	return &Comp{
		EqValue: anyenc.AppendAnyValue(nil, value),
		CompOp:  op,
	}
}

func NewCompValue(op CompOp, value *anyenc.Value) *Comp {
	return &Comp{
		EqValue: value.MarshalTo(nil),
		CompOp:  op,
	}
}

type Comp struct {
	EqValue  []byte
	CompOp   CompOp
	notArray bool
}

var valueNull = anyenc.MustParseJson("null")

var encodedNull = []byte{byte(anyenc.TypeNull)}

// isOrderingOp reports whether the op places its operands on the scalar order.
// $eq/$ne do not: they are byte equality, which is well-defined for a vector.
func (e *Comp) isOrderingOp() bool {
	switch e.CompOp {
	case CompOpGt, CompOpGte, CompOpLt, CompOpLte:
		return true
	}
	return false
}

// eqIsVector reports whether the filter operand is a packed TypeVectorF32 value.
func (e *Comp) eqIsVector() bool {
	return len(e.EqValue) > 0 && e.EqValue[0] == byte(anyenc.TypeVectorF32)
}

// bracket maps a type tag to its comparison bracket. Ordering ops compare only
// inside a bracket (MongoDB type bracketing: a probe of another type is never
// less or greater, it is simply not matched). The bracket is the anyenc type
// tag, except that false and true share one — Mongo has a single bool type, so
// {"$gt":false} matches true. Numbers already share TypeNumber. A missing field
// probes as null, so it is in no non-null bracket: {"$lt":5} never matches an
// absent field, {"$gte":null} matches null and missing, {"$gt":null} nothing.
// Sort keeps the full tag order, exactly as Mongo's sort keeps full BSON order.
func bracket(tag byte) byte {
	if tag == byte(anyenc.TypeTrue) {
		return byte(anyenc.TypeFalse)
	}
	return tag
}

// bracketHi returns the first tag ABOVE the bracket holding tag: the exclusive
// upper edge of the bracket's key range.
func bracketHi(tag byte) byte {
	if tag == byte(anyenc.TypeFalse) {
		return byte(anyenc.TypeTrue) + 1
	}
	return tag + 1
}

// tagBound holds the single-byte bracket edges IndexBounds clamps ordering ops
// with. Read-only and cap == len, so planner bound extension reallocates
// (docs/query-filter-contract.md item 3).
var tagBound = func() (t [256][]byte) {
	all := make([]byte, 256)
	for i := range t {
		all[i] = byte(i)
		t[i] = all[i : i+1 : i+1]
	}
	return t
}()

// sameBracket reports whether the operand and an encoded probe share a
// bracket. False for a degenerate (empty) operand or probe.
func (e *Comp) sameBracket(b []byte) bool {
	return len(e.EqValue) > 0 && len(b) > 0 && bracket(e.EqValue[0]) == bracket(b[0])
}

// tagMismatch resolves a scalar probe whose type tag differs from the
// operand's. Equality is decided by the tag alone; an ordering op is false
// across brackets and falls back to tag order inside one (only false/true —
// their tags ARE the value order).
func (e *Comp) tagMismatch(tag byte) bool {
	switch e.CompOp {
	case CompOpEq:
		return false
	case CompOpNe:
		return true
	}
	if bracket(e.EqValue[0]) != bracket(tag) {
		return false
	}
	return e.compResult(compareBytes(e.EqValue[0], tag))
}

// Rule V: a vector is not a point on the scalar order.
//
// Bracketing already makes an ordering op against a vector false (a vector is
// its own bracket). These guards predate it and stay as defense in depth: before
// them, TypeVectorF32 (10) sorting above every scalar tag made {"v":{"$gt":1}}
// on a vector field — and {"anyField":{"$lt":{"$vector":[..]}}} on any field,
// even an absent one — true for EVERY document, which on Query.Delete emptied
// the collection with err=nil. $eq/$ne are unaffected: byte equality is
// well-defined for a vector.
//
// The parser rejects the operand-side spelling outright (ErrVectorNotOrderable);
// these guards are what protect hand-built filters, which never see the parser.
func (e *Comp) Ok(v *anyenc.Value, docBuf *syncpool.DocBuffer) bool {
	// Operand side. Must precede both the nil check and the array branch below:
	// e.comp(encodedNull) would make $lt true for an ABSENT field (null's tag 1 <
	// vector's tag 10), and the whole-array shortcut (notArray is false on a
	// hand-built Comp) would make it true for an array-valued one.
	if e.isOrderingOp() && e.eqIsVector() {
		return false
	}
	if v == nil {
		return e.comp(encodedNull)
	}

	if v.Type() == anyenc.TypeArray {
		vals, _ := v.Array()
		if e.CompOp == CompOpNe {
			if !e.notArray {
				if docBuf == nil {
					docBuf = &syncpool.DocBuffer{}
				}
				docBuf.SmallBuf = v.MarshalTo(docBuf.SmallBuf[:0])
				if !e.comp(docBuf.SmallBuf) {
					return false
				}
			}
			for _, val := range vals {
				if !e.okScalar(val, docBuf) {
					return false
				}
			}

			return true
		} else {
			if !e.notArray {
				if docBuf == nil {
					docBuf = &syncpool.DocBuffer{}
				}
				docBuf.SmallBuf = v.MarshalTo(docBuf.SmallBuf[:0])
				if e.comp(docBuf.SmallBuf) {
					return true
				}
			}
			for _, val := range vals {
				if e.okScalar(val, docBuf) {
					return true
				}
			}
			return false
		}
	}
	return e.okScalar(v, docBuf)
}

// okScalar compares one non-array value against EqValue, equivalent to
// e.comp(v.MarshalTo(...)) but skipping the marshal whenever the comparison is
// decidable from the value alone: the encoding starts with the type tag, so
// mismatched tags resolve on the first byte (tagMismatch); same-type numbers compare as the
// monotonic uint64 the encoding is built from (see encodeFloatBits);
// null/true/false encode as the bare tag. Strings, binary, and nested
// containers fall back to marshal + bytes.Compare.
func (e *Comp) okScalar(v *anyenc.Value, docBuf *syncpool.DocBuffer) bool {
	// Rule V, probe side: the stored value is the vector, as in
	// {"v":{"$gt":1}}. See Comp.Ok for the rationale. Reached for a top-level
	// value and for each element of an array — a vector nested deeper (inside an
	// object, or inside an array compared whole) still resolves on the tag, the
	// same as any other higher-tag value in a container.
	//
	// The eqIsVector disjunct is defense-in-depth: every production caller enters
	// through Comp.Ok, which already rejected the operand side. Keep it — okScalar
	// is unexported and must not become true for a vector if a new caller appears.
	if e.isOrderingOp() && (v.Type() == anyenc.TypeVectorF32 || e.eqIsVector()) {
		return false
	}
	if len(e.EqValue) > 0 {
		switch t := v.Type(); t {
		case anyenc.TypeArray, anyenc.TypeObject:
			// containers need their full encoding — no tag short-circuit:
			// e.g. an array EqValue and an array probe share the tag byte
		case anyenc.TypeNumber:
			if tag := byte(t); e.EqValue[0] != tag {
				return e.tagMismatch(tag)
			}
			if len(e.EqValue) == 1+8 {
				f, _ := v.Float64()
				return e.compResult(compareUint64(
					binary.BigEndian.Uint64(e.EqValue[1:]),
					encodeFloatBits(f),
				))
			}
		case anyenc.TypeNull, anyenc.TypeTrue, anyenc.TypeFalse:
			if tag := byte(t); e.EqValue[0] != tag {
				return e.tagMismatch(tag)
			}
			// single-byte encoding: equal unless EqValue carries extra bytes
			if len(e.EqValue) == 1 {
				return e.compResult(0)
			}
			return e.compResult(1)
		case anyenc.TypeString:
			if tag := byte(t); e.EqValue[0] != tag {
				return e.tagMismatch(tag)
			}
			// Plain (NUL-free) probe strings encode as tag + raw bytes + EOS
			// (0x00 inside a string is escaped as the pair (0x00, 0xFF)), so
			// the comparison can run on raw bytes without marshaling.
			sb, _ := v.StringBytes()
			if bytes.IndexByte(sb, 0) < 0 {
				n := len(e.EqValue)
				if e.CompOp == CompOpEq || e.CompOp == CompOpNe {
					// only equality matters: EqValue must be byte-identical to
					// tag + sb + EOS (any malformed EqValue is simply unequal)
					if n == len(sb)+2 && e.EqValue[n-1] == 0 && bytes.Equal(e.EqValue[1:n-1], sb) {
						return e.compResult(0)
					}
					return e.compResult(1)
				}
				// ordering ops additionally need the EqValue payload to be a
				// plain string (an interior 0x00 means an escape pair or
				// trailing junk): then both payloads are raw strings and the
				// shared EOS terminator preserves order.
				if n >= 2 && e.EqValue[n-1] == 0 {
					payload := e.EqValue[1 : n-1]
					if bytes.IndexByte(payload, 0) < 0 {
						return e.compResult(bytes.Compare(payload, sb))
					}
				}
			}
		default:
			// binary/vector/objectId/dateTime: a differing tag decides
			if tag := byte(t); e.EqValue[0] != tag {
				return e.tagMismatch(tag)
			}
		}
	}
	if docBuf == nil {
		docBuf = &syncpool.DocBuffer{}
	}
	docBuf.SmallBuf = v.MarshalTo(docBuf.SmallBuf[:0])
	return e.comp(docBuf.SmallBuf)
}

// encodeFloatBits returns the uint64 whose big-endian bytes are exactly
// anyenc.AppendFloat64's encoding of f (sign-flip scheme, -0 normalized to +0),
// so uint64 order == encoded byte order.
func encodeFloatBits(f float64) uint64 {
	bits := math.Float64bits(f)
	if bits&(1<<63) != 0 {
		if bits == 1<<63 { // -0 normalizes to +0's encoding
			return bits
		}
		return ^bits
	}
	return bits | 1<<63
}

func compareBytes(a, b byte) int {
	if a < b {
		return -1
	} else if a > b {
		return 1
	}
	return 0
}

func compareUint64(a, b uint64) int {
	if a < b {
		return -1
	} else if a > b {
		return 1
	}
	return 0
}

// IndexBounds emits the EXACT key image of the predicate: an ordering op's
// range is clamped to the operand's bracket ($gt X is (X, hi), $lt X is [lo,
// X)), so the bounds admit exactly the keys Ok accepts. Exactness is load-
// bearing — the planner elides the residual filter where a single predicate's
// bounds cover it (indexScanCoversFilter) — and it is what keeps a wrong-typed
// literal from walking a whole index: a number-tagged $gte on a dateTime index
// is an empty range, not a full scan, and interpolation prices it as such.
// Degenerate shapes contribute no bounds rather than an unsatisfiable one: an
// empty operand, and a half-open range that is empty because the operand IS
// its bracket's lower edge ({"$lt":null}, {"$lt":false}) — Start == End would
// read as a fixed point.
func (e *Comp) IndexBounds(fieldName string, bs Bounds) (bounds Bounds) {
	// Clip spare capacity: a built Comp is shared by concurrent queries, and
	// the planner extends bound bytes with appends (AdjustBoundsForNonUnique,
	// padReverseBounds). cap == len forces those appends to reallocate instead
	// of writing into EqValue's backing array shared across queries (In gives
	// the same guarantee via inBoundBytes).
	ev := e.EqValue[:len(e.EqValue):len(e.EqValue)]
	if e.isOrderingOp() && (len(ev) == 0 || e.eqIsVector() || bracketHi(ev[0]) == 0) {
		// Nothing to seek: a degenerate operand, an ordering op against a
		// vector (Rule V — Ok is false, and a vector-tag range would let a
		// residual-elided scan return rows), or a corrupt tag with no bracket.
		return bs
	}
	switch e.CompOp {
	case CompOpEq:
		return bs.Append(Bound{
			Start:        ev,
			End:          ev,
			StartInclude: true,
			EndInclude:   true,
		})
	case CompOpGt:
		return bs.Append(Bound{
			Start:   ev,
			End:     tagBound[bracketHi(ev[0])],
			endEdge: true,
		})
	case CompOpGte:
		return bs.Append(Bound{
			Start:        ev,
			StartInclude: true,
			End:          tagBound[bracketHi(ev[0])],
			endEdge:      true,
		})
	case CompOpLt:
		lo := tagBound[bracket(ev[0])]
		if bytes.Equal(lo, ev) {
			return bs // [lo, lo): nothing below the bracket's first value
		}
		return bs.Append(Bound{
			Start:        lo,
			StartInclude: true,
			End:          ev,
			startEdge:    true,
		})
	case CompOpLte:
		return bs.Append(Bound{
			Start:        tagBound[bracket(ev[0])],
			StartInclude: true,
			End:          ev,
			EndInclude:   true,
			startEdge:    true,
		})
	case CompOpNe:
		return bs.Append(Bound{
			End: ev,
		}).Append(Bound{
			Start: ev,
		})
	default:
		panic(fmt.Errorf("unexpected comp op: %v", e.CompOp))
	}
}

// comp compares an encoded probe against EqValue. Ordering ops are bracketed
// here too (the marshal fallbacks, whole-array probes and the nil probe all
// arrive through comp), so a same-bracket probe is the only one that reaches
// bytes.Compare.
func (e *Comp) comp(b []byte) bool {
	if e.isOrderingOp() && !e.sameBracket(b) {
		return false
	}
	return e.compResult(bytes.Compare(e.EqValue, b))
}

// compResult maps a bytes.Compare(EqValue, probe) result to the operator's verdict.
func (e *Comp) compResult(comp int) bool {
	switch e.CompOp {
	case CompOpEq:
		return comp == 0
	case CompOpGt:
		return comp < 0
	case CompOpGte:
		return comp <= 0
	case CompOpLt:
		return comp > 0
	case CompOpLte:
		return comp >= 0
	case CompOpNe:
		return comp != 0
	default:
		panic(fmt.Errorf("unexpected comp op: %v", e.CompOp))
	}
}

func (e *Comp) String() string {
	var op string
	switch e.CompOp {
	case CompOpEq:
		op = opName(opEq)
	case CompOpGt:
		op = opName(opGt)
	case CompOpGte:
		op = opName(opGte)
	case CompOpLt:
		op = opName(opLt)
	case CompOpLte:
		op = opName(opLte)
	case CompOpNe:
		op = opName(opNe)
	}
	a := &fastjson.Arena{}
	p := parserPool.Get()
	defer parserPool.Put(p)
	av, _ := p.Parse(e.EqValue)
	val := av.FastJson(a)
	return fmt.Sprintf(`{"%s": %s}`, op, val.String())
}

type Key struct {
	Path []string
	Filter
}

// Ok resolves the path to its leaf set. A path that crosses no array of
// objects has one leaf (anyenc.Value.GetLeaf) and is evaluated by Ok exactly
// as a Get result is; otherwise the leaves go through LeafFilter semantics.
//
// buf.Leaves is a stack: this frame's leaves live above base and are cut
// back on return, so a Key nested in the inner filter ($elemMatch) appends
// its own leaves above ours without disturbing the slice we iterate. The
// frame is cleared before the cut so a pooled buffer does not pin the
// document's values.
func (e Key) Ok(v *anyenc.Value, buf *syncpool.DocBuffer) bool {
	if leaf, single := v.GetLeaf(e.Path...); single {
		return e.Filter.Ok(leaf, buf)
	}
	if buf == nil {
		// No per-query scratch (hand-built callers, $pull conditions): a pooled
		// leaf slice keeps this path alloc-free too.
		lb := leafBufPool.Get().(*leafBuf)
		lb.leaves = v.AppendLeaves(lb.leaves[:0], e.Path...)
		ok := okLeafSet(e.Filter, lb.leaves, nil)
		clear(lb.leaves)
		leafBufPool.Put(lb)
		return ok
	}
	base := len(buf.Leaves)
	buf.Leaves = v.AppendLeaves(buf.Leaves, e.Path...)
	ok := okLeafSet(e.Filter, buf.Leaves[base:], buf)
	clear(buf.Leaves[base:])
	buf.Leaves = buf.Leaves[:base]
	return ok
}

func okLeafSet(f Filter, leaves []anyenc.Leaf, buf *syncpool.DocBuffer) bool {
	if len(leaves) == 1 {
		return okLeaf(f, leaves[0], buf)
	}
	return okLeaves(f, leaves, buf)
}

// PathIs reports whether the key's path names fieldName (segments joined by
// dots), without building the joined string.
func (e Key) PathIs(fieldName string) bool {
	off := 0
	for i, seg := range e.Path {
		if i > 0 {
			if off >= len(fieldName) || fieldName[off] != '.' {
				return false
			}
			off++
		}
		if len(fieldName)-off < len(seg) || fieldName[off:off+len(seg)] != seg {
			return false
		}
		off += len(seg)
	}
	return off == len(fieldName)
}

// IndexBounds delegates to the inner filter on this path's own field. An
// object-form $elemMatch additionally constrains the fields BELOW the path:
// {"a":{"$elemMatch":{"b":{"$gt":1}}}} bounds "a.b" exactly as
// {"a.b":{"$gt":1}} would (elemMatchSubField).
func (e Key) IndexBounds(fieldName string, bs Bounds) (bounds Bounds) {
	if strings.Join(e.Path, ".") == fieldName {
		return e.Filter.IndexBounds(fieldName, bs)
	}
	if cond, sub, ok := e.elemMatchSubField(fieldName); ok {
		return cond.IndexBounds(sub, bs)
	}
	return bs
}

// String renders the path condition, with the joined path quoted by
// jsonQuoteBytes. A path condition whose inner filter matches every value
// renders as {"<path>": {"$nin": []}}, which parses back to a path condition
// whose inner filter matches every value too, on the same path. The field
// form {"a": {}} would parse back as an equality to the empty object, and the
// document-level {} would drop the path, which the query layer validates:
// {"_distance": ...} without a $knn is an error, where {} matches every
// document.
func (e Key) String() string {
	path := jsonQuoteBytes(strings.Join(e.Path, "."))
	if matchesEverything(e.Filter) {
		return fmt.Sprintf(`{%s: {"$nin": []}}`, path)
	}
	return fmt.Sprintf(`{%s: %s}`, path, e.Filter.String())
}

// matchesEverything reports whether f is one of the filters that match every
// value: All, or an And or a Nor with no entries. An And of nil entries is
// not one: And.Ok calls each entry.
func matchesEverything(f Filter) bool {
	switch ft := f.(type) {
	case All, *All:
		return true
	case And:
		return len(ft) == 0
	case *And:
		return ft != nil && len(*ft) == 0
	case Nor:
		return len(ft) == 0
	case *Nor:
		return ft != nil && len(*ft) == 0
	}
	return false
}

type And []Filter

func (e And) Ok(v *anyenc.Value, buf *syncpool.DocBuffer) bool {
	for _, f := range e {
		if !f.Ok(v, buf) {
			return false
		}
	}
	return true
}

// IndexBounds returns a SOUND OVER-APPROXIMATION of the index bounds for this
// conjunction: the bounds of the first conjunct that constrains fieldName. The
// result must be a SUPERSET of the matching set so the index seek (and Iter)
// never miss a doc. Which conjunct seeds a seek is the planner's choice:
// ConjunctBounds enumerates every conjunct's own bounds for it to rate
// against the index statistics; this pick is the default it starts from.
//
// Intersecting conjunct bounds is UNSOUND for
// ARRAY/multi-key fields: array filter semantics match each conjunct against
// the whole array independently, so a doc matches {$gte:2,$lte:3} when one
// element is >=2 and a DIFFERENT element is <=3 — it need not have any element
// in [2,3]. Narrowing the seek to the intersection drops such docs from both
// Count and Iter (and a FilterIter cannot re-add what the seek skipped). The
// over-approximation here is correct for scalar AND array fields because every
// matching doc has an element satisfying the first conjunct, hence in its
// bounds; a FilterIter re-checks the full conjunction.
//
// The CountOnly fast path skips that FilterIter, so it would over-count when
// these over-approx bounds are a strict superset of the matches. It is gated
// separately: indexCoversFilter rejects a covered field carrying more than one
// predicate, so the fast path is only taken when bounds exactly equal the
// matches (a single In/Eq/range per field).
//
// Consumers that can prove fan-out entries are absent (pk namespace, indexes
// with a scalar-proven multikey flag) — or that only ESTIMATE — get the
// intersected variant from TightIndexBounds (query/tight_bounds.go); this
// method's contract stays over-approximating regardless.
func (e And) IndexBounds(fieldName string, bs Bounds) (bounds Bounds) {
	for _, f := range e {
		if bounds = f.IndexBounds(fieldName, bs); len(bounds) != len(bs) {
			return
		}
	}
	return bs
}

// String renders the conjunction. An And with no conditions matches every
// document and renders as {}, the filter that parses back to that: the parser
// rejects {"$and":[]}.
func (e And) String() string {
	var subS []string
	for _, f := range e {
		if f != nil {
			subS = append(subS, f.String())
		}
	}
	if len(subS) == 0 {
		return "{}"
	}
	return fmt.Sprintf(`{"$and":[%s]}`, strings.Join(subS, ", "))
}

type In struct {
	// Values is the membership set, keyed by anyenc-marshaled value. A
	// built filter is immutable: once handed to a query it may be used by
	// many queries concurrently, so Values must not be mutated (IndexBounds
	// and Ok read it and the pre-sorted view without synchronization).
	// Build In via NewInValue.
	Values map[string]struct{}

	// sorted holds the marshaled values in ascending byte order (== anyenc
	// value order == btree key order), built once by NewInValue. IndexBounds
	// emits bounds in this order so the executor walks the btree
	// monotonically (hot interior pages, leaves touched in sequence) and the
	// per-call sort+merge is skipped — unique point bounds are already
	// disjoint. nil for a hand-constructed In, which falls back to sorting.
	sorted []string

	// numBits holds the numeric members as their encoded uint64 forms (see
	// encodeFloatBits), ascending. Number probes binary-search here instead
	// of marshaling + hashing into Values. Authoritative only when sorted is
	// non-nil (built by NewInValue); a hand-constructed In takes the map path.
	numBits []uint64
}

func NewInValue(values ...*anyenc.Value) In {
	inValues := make(map[string]struct{}, len(values))
	// All values are marshaled into one grow-only arena and the map keys are
	// unsafe.Strings over their arena spans — no per-element key allocation.
	// This is safe because the arena bytes are written once and never
	// mutated: when append grows the arena, keys created earlier keep the
	// previous backing array alive with their bytes intact.
	var arena []byte
	var numBits []uint64
	sorted := make([]string, 0, len(values))
	for _, v := range values {
		start := len(arena)
		arena = v.MarshalTo(arena)
		span := arena[start:]
		key := unsafe.String(unsafe.SliceData(span), len(span))
		if _, dup := inValues[key]; dup {
			arena = arena[:start] // duplicate input value — reuse the span
			continue
		}
		inValues[key] = struct{}{}
		sorted = append(sorted, key)
		if len(span) == 1+8 && span[0] == byte(anyenc.TypeNumber) {
			if numBits == nil {
				numBits = make([]uint64, 0, len(values))
			}
			numBits = append(numBits, binary.BigEndian.Uint64(span[1:]))
		}
	}
	slices.Sort(sorted)
	slices.Sort(numBits)
	return In{
		Values:  inValues,
		sorted:  sorted,
		numBits: numBits,
	}
}

func (e In) Ok(v *anyenc.Value, docBuf *syncpool.DocBuffer) bool {
	if v == nil {
		// $in is an OR of equalities and {"$eq":null} matches a MISSING field
		// (Comp.Ok probes encodedNull for a nil value), so a null member must
		// match here too — otherwise {"$in":[null]} disagrees with {"$eq":null},
		// and Iter drops missing-field docs that IndexBounds' null point bound
		// (a missing field is indexed under TypeNull) lets Count include.
		_, ok := e.Values[string(encodedNull)]
		return ok
	}
	if docBuf == nil {
		docBuf = &syncpool.DocBuffer{}
	}
	if v.Type() == anyenc.TypeArray {
		// Whole-array membership first: $in is an OR of equalities, and the
		// $eq path (Comp.Ok) matches a whole array before falling back to its
		// elements. An empty array can ONLY match this way (it has no
		// elements), and whole arrays are indexed alongside their elements,
		// so IndexBounds/Count already include these matches — without this
		// probe Iter disagreed with Count for $in sets containing an array.
		if e.containsValue(v, docBuf) {
			return true
		}
		arr, _ := v.Array()
		for _, item := range arr {
			if e.containsValue(item, docBuf) {
				return true
			}
		}
		return false
	}
	return e.containsValue(v, docBuf)
}

// containsValue reports membership of one non-array value. Number probes skip
// the marshal + map hash via a binary search over numBits when the In was
// built by NewInValue (sorted non-nil ⇒ numBits is authoritative).
func (e In) containsValue(v *anyenc.Value, docBuf *syncpool.DocBuffer) bool {
	if e.sorted != nil && v.Type() == anyenc.TypeNumber {
		f, _ := v.Float64()
		_, found := slices.BinarySearch(e.numBits, encodeFloatBits(f))
		return found
	}
	// Store the grown buffer back so the marshal is alloc-free from the
	// second document on (Comp.Ok does the same).
	docBuf.SmallBuf = v.MarshalTo(docBuf.SmallBuf[:0])
	_, ok := e.Values[string(docBuf.SmallBuf)]
	return ok
}

func (e In) IndexBounds(fieldName string, bs Bounds) (bounds Bounds) {
	if len(e.Values) >= orExpressionLimit {
		return bs
	}
	// Fast path: no incoming bounds and the pre-sorted key list is intact.
	// The unique point bounds are emitted ascending and are pairwise
	// disjoint, so the result is already in SortAndMerge's canonical form —
	// and the executor gets a monotonic btree access pattern for free.
	if len(bs) == 0 && len(e.sorted) == len(e.Values) {
		result := make(Bounds, 0, len(e.sorted))
		for _, val := range e.sorted {
			b := inBoundBytes(val)
			result = append(result, Bound{
				Start:        b,
				End:          b,
				StartInclude: true,
				EndInclude:   true,
			})
		}
		return result
	}
	result := make(Bounds, len(bs), len(bs)+len(e.Values))
	copy(result, bs)
	for val := range e.Values {
		b := inBoundBytes(val)
		result = append(result, Bound{
			Start:        b,
			End:          b,
			StartInclude: true,
			EndInclude:   true,
		})
	}
	return result.SortAndMerge()
}

// inBoundBytes aliases a map key string's bytes for use as a read-only bound.
// Bound bytes are never written in place downstream, and unsafe.Slice yields
// cap == len, so even the planner's bound-extension appends are forced to
// reallocate rather than scribble over the string.
func inBoundBytes(val string) []byte {
	return unsafe.Slice(unsafe.StringData(val), len(val))
}

func (e In) String() string {
	subS := make([]string, len(e.Values))
	i := 0
	a := &fastjson.Arena{}
	p := parserPool.Get()
	defer parserPool.Put(p)
	for k := range e.Values {
		v, _ := p.Parse([]byte(k))
		subS[i] = v.FastJson(a).String()
		i++
	}
	return fmt.Sprintf(`{"$in":[%s]}`, strings.Join(subS, ", "))
}

type Or []Filter

func (e Or) Ok(v *anyenc.Value, buf *syncpool.DocBuffer) bool {
	for _, f := range e {
		if f.Ok(v, buf) {
			return true
		}
	}
	return false
}

// IndexBounds is the union of the branches' bounds. Every branch must
// constrain fieldName, or the disjunction cannot narrow at all and bs is
// returned unchanged. Each branch is asked on its own (against nil): judging a
// branch by whether it grew the accumulated list misreads a range that merges
// into a sibling's — {"$or":[{"a":{"$lt":5}},{"a":{"$lt":7}}]} — as "no
// bounds", which dropped the index for the whole $or.
func (e Or) IndexBounds(fieldName string, bs Bounds) (bounds Bounds) {
	if len(e) > orExpressionLimit {
		return bs
	}
	result := make(Bounds, len(bs), len(bs)+len(e))
	copy(result, bs)
	for _, f := range e {
		sub := f.IndexBounds(fieldName, nil)
		if len(sub) == 0 {
			return bs // branch has no bounds on this field → can't narrow
		}
		result = append(result, sub...)
	}
	return result.SortAndMerge()
}

// String renders the disjunction. An Or with no conditions matches no
// document; the parser rejects {"$or":[]}, so it renders as {"$nor":[{}]},
// which parses back to a filter that matches nothing.
func (e Or) String() string {
	if len(e) == 0 {
		return `{"$nor":[{}]}`
	}
	var subS []string
	for _, f := range e {
		subS = append(subS, f.String())
	}
	return fmt.Sprintf(`{"$or":[%s]}`, strings.Join(subS, ", "))
}

type Nor []Filter

func (e Nor) Ok(v *anyenc.Value, buf *syncpool.DocBuffer) bool {
	for _, f := range e {
		if f.Ok(v, buf) {
			return false
		}
	}
	return true
}

func (e Nor) IndexBounds(fieldName string, bs Bounds) (bounds Bounds) {
	return bs
}

// String renders the negated disjunction. A Nor with no conditions matches
// every document and renders as {}, which parses back to that: the parser
// rejects {"$nor":[]}.
func (e Nor) String() string {
	if len(e) == 0 {
		return "{}"
	}
	var subS []string
	for _, f := range e {
		subS = append(subS, f.String())
	}
	return fmt.Sprintf(`{"$nor":[%s]}`, strings.Join(subS, ", "))
}

type Not struct {
	Filter
}

func (e Not) Ok(v *anyenc.Value, buf *syncpool.DocBuffer) bool {
	return !e.Filter.Ok(v, buf)
}

func (e Not) IndexBounds(fieldName string, bs Bounds) (bounds Bounds) {
	return bs
}

func (e Not) String() string {
	return fmt.Sprintf(`{"$not": %s}`, e.Filter.String())
}

type All struct{}

func (a All) Ok(_ *anyenc.Value, buf *syncpool.DocBuffer) bool {
	return true
}

func (a All) IndexBounds(fieldName string, bs Bounds) (bounds Bounds) {
	return bs
}

// String renders the match-all condition as the empty object, the filter that
// parses back to it.
func (a All) String() string {
	return "{}"
}

// Text is the {"$text":{"$search":"..."}} full-text predicate. Matching and
// ranking are performed by the full-text index (the query is driven by an FTS
// scan), so as a residual predicate Ok always passes: any document the FTS scan
// yields has already matched. It contributes no index bounds.
//
// CAUTION: this makes Text meaningful only inside an FTS-driven query. Used
// standalone — calling Ok directly to post-filter documents, as
// subscription-style consumers of this package do — a $text condition silently
// matches EVERY document; Ok never evaluates the search text. Placement rules
// ($text only at the top level or inside $and, at most one per query) are also
// enforced by the executor, not here. See docs/fts/DESIGN.md.
type Text struct {
	// Search is the raw $search string, preserved verbatim for String() and as
	// the fallback source when Clauses is nil (a directly-constructed Text).
	Search string
	// DefaultAnd is set by {"$defaultOperator":"and"}: bare (should) terms then
	// become required (AND) rather than the default OR.
	DefaultAnd bool
	// Clauses are the parsed clauses of the whole $text predicate: the should
	// clauses from $search (plain terms, phrases, prefixes, phrase-prefixes,
	// each optionally anchored) plus the required and excluded clauses from the
	// $require / $exclude sub-fields. Populated by
	// ParseCondition; a Text built directly with only Search set has nil Clauses
	// and the executor re-parses Search on demand (yielding should clauses only).
	Clauses []TextClause
	// Fields is the {"$fields":[...]} scope: the indexed fields the clauses
	// match in. Empty means every field of the index. A posting outside the
	// scope neither matches nor scores; phrase adjacency and the ^ anchor are
	// evaluated on the in-scope positions only. Names must be index fields —
	// the executor rejects unknown ones.
	Fields []string
}

// TextOp classifies a $text clause's boolean role within the query.
type TextOp uint8

const (
	// TextShould is a default clause: OR'd with the other should-clauses, unless
	// the query sets DefaultAnd, in which case it is required.
	TextShould TextOp = iota
	// TextMust is a $require entry: always required (AND), regardless of
	// DefaultAnd.
	TextMust
	// TextMustNot is an $exclude entry: documents containing it are excluded.
	TextMustNot
)

// TextClause is one parsed unit of a $text $search string: a single term, a
// quoted phrase, a prefix term or a phrase-prefix, optionally anchored, together
// with its boolean role. The raw text is NOT analyzed here — the query package
// stays free of the fts analyzer; the FTS executor analyzes each clause with the
// index's own pipeline.
type TextClause struct {
	// Raw is the unanalyzed clause text: a single word, or the inner text of a
	// "quoted phrase".
	Raw string
	// Phrase marks a "..." clause: Raw analyzes to an ordered term list matched
	// by positional adjacency.
	Phrase bool
	// Prefix marks a trailing-* clause: foo* or "foo bar"*. The LAST analyzed
	// term of Raw is a prefix stem expanded against the vocabulary; any terms
	// before it are matched as a phrase immediately preceding a completion.
	Prefix bool
	// Anchored marks a leading-^ clause (^foo, ^"foo bar", ^foo*): the clause
	// matches only an occurrence starting at the document's first token.
	Anchored bool
	// Op is the clause's boolean role.
	Op TextOp
}

// ParsedClauses returns the parsed clauses, parsing Search on demand for a Text
// that was constructed directly (Clauses nil) rather than via ParseCondition.
func (t Text) ParsedClauses() []TextClause {
	if t.Clauses != nil {
		return t.Clauses
	}
	return ParseTextSearch(t.Search)
}

func (t Text) Ok(v *anyenc.Value, buf *syncpool.DocBuffer) bool {
	return true
}

func (t Text) IndexBounds(fieldName string, bs Bounds) (bounds Bounds) {
	return bs
}

// String renders the predicate as its $text object (valid JSON): $search, then
// $defaultOperator, $require, $exclude (re-synthesized from the parsed
// clauses) and $fields when set.
func (t Text) String() string {
	var sb strings.Builder
	sb.WriteString(`{"$text":{"$search":`)
	sb.WriteString(jsonQuote(t.Search))
	if t.DefaultAnd {
		sb.WriteString(`,"$defaultOperator":"and"`)
	}
	var require, exclude []string
	for _, c := range t.Clauses {
		switch c.Op {
		case TextMust:
			require = append(require, c.String())
		case TextMustNot:
			exclude = append(exclude, c.String())
		}
	}
	if len(require) > 0 {
		sb.WriteString(`,"$require":` + quoteList(require))
	}
	if len(exclude) > 0 {
		sb.WriteString(`,"$exclude":` + quoteList(exclude))
	}
	if len(t.Fields) > 0 {
		sb.WriteString(`,"$fields":` + quoteList(t.Fields))
	}
	sb.WriteString("}}")
	return sb.String()
}

// String renders the clause in $search syntax: ^ for an anchor, quotes for a
// phrase (a quote inside it doubled), a trailing * for a prefix.
func (c TextClause) String() string {
	var sb strings.Builder
	if c.Anchored {
		sb.WriteByte('^')
	}
	if c.Phrase {
		sb.WriteByte('"')
		sb.WriteString(strings.ReplaceAll(c.Raw, `"`, `""`))
		sb.WriteByte('"')
	} else {
		sb.WriteString(c.Raw)
	}
	if c.Prefix {
		sb.WriteByte('*')
	}
	return sb.String()
}

// quoteList renders ss as a JSON array of strings.
func quoteList(ss []string) string {
	var sb strings.Builder
	sb.WriteByte('[')
	for i, s := range ss {
		if i > 0 {
			sb.WriteByte(',')
		}
		sb.WriteString(jsonQuote(s))
	}
	sb.WriteByte(']')
	return sb.String()
}

// jsonQuote renders s as a JSON string literal.
func jsonQuote(s string) string {
	b, err := json.Marshal(s)
	if err != nil {
		return fmt.Sprintf("%q", s)
	}
	return string(b)
}

// jsonQuoteBytes quotes s as a string the parser reads back byte for byte: '"',
// '\' and the control bytes are escaped, and every other byte is kept as it
// is, one of invalid UTF-8 too, which json.Marshal would replace.
func jsonQuoteBytes(s string) string {
	const hex = "0123456789abcdef"
	b := make([]byte, 0, len(s)+2)
	b = append(b, '"')
	for i := 0; i < len(s); i++ {
		switch c := s[i]; {
		case c == '"' || c == '\\':
			b = append(b, '\\', c)
		case c < 0x20:
			b = append(b, '\\', 'u', '0', '0', hex[c>>4], hex[c&0xf])
		default:
			b = append(b, c)
		}
	}
	return string(append(b, '"'))
}

// Knn is the {"<field>":{"$knn":{"$query":[…],"$k":N}}} approximate-nearest-neighbour
// clause. It is NOT a predicate: it selects the K documents whose vector at this
// field the field's vector index ranks closest to Query. "Is this document one of
// the k nearest?" is a property of the CANDIDATE SET, not of the document, so no
// per-document truth value exists.
//
// Ok therefore returns FALSE, unconditionally, and is unreachable in a correct
// plan: the executor detects the clause on EVERY verb, drives the query from the
// ANN source, strips the clause from the residual, and hard-errors on any
// placement where it could not be stripped. The false FAILS CLOSED — a Knn that
// somehow reaches a document-by-document evaluator matches nothing rather than
// everything. Contrast query.Text, whose Ok returns TRUE: fail-open on
// Query.Delete costs the collection. Never do that here.
//
// FAIL-CLOSED IS LOAD-BEARING IN TWO PLACES, both of which must be kept in sync:
//   - ContainsKnn must walk Not/Nor: Not{Knn}.Ok == !false == MATCH-ALL. A $knn
//     that reaches a Not is a mass delete through the front door, reachable from
//     Query.Delete.
//   - GuaranteesPresence must special-case Knn: it calls the inner filter's Ok
//     DIRECTLY and reads !Ok(nil) && !Ok(null) as "guarantees presence" — so a
//     fail-closed Ok yields TRUE, the AGGRESSIVE answer.
type Knn struct {
	Query []float32 // non-empty, finite; len checked against the index dim at detection
	K     int       // required, 1..KnnMaxK
	Ef    int       // 0 = auto; candidate/beam depth (numCandidates); >= K when set
	Index string    // optional: vector index name (disambiguates 2 indexes on one field)
}

const (
	// KnnMaxK bounds $k. Policy, not semantics: raising it later is
	// non-breaking, lowering it is not — start conservative.
	KnnMaxK = 10_000
	// KnnMaxEf bounds $ef, the ANN candidate/beam depth.
	KnnMaxEf = 65_536
)

// Ok fails closed: a Knn is not a predicate (see the type comment).
func (k Knn) Ok(*anyenc.Value, *syncpool.DocBuffer) bool { return false }

// IndexBounds returns bs verbatim: a Knn clause contributes no range-index
// bounds, which Or.IndexBounds reads as "cannot narrow".
func (k Knn) IndexBounds(_ string, bs Bounds) Bounds { return bs }

// String renders the clause losslessly: MustParseCondition round-trips it.
func (k Knn) String() string {
	var b strings.Builder
	b.WriteString(`{"$knn":{"$query":[`)
	for i, f := range k.Query {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(strconv.FormatFloat(float64(f), 'g', -1, 32))
	}
	b.WriteString(`],"$k":`)
	b.WriteString(strconv.Itoa(k.K))
	if k.Ef != 0 {
		b.WriteString(`,"$ef":`)
		b.WriteString(strconv.Itoa(k.Ef))
	}
	if k.Index != "" {
		b.WriteString(`,"$index":`)
		b.WriteString(strconv.Quote(k.Index))
	}
	b.WriteString(`}}`)
	return b.String()
}

// Validate checks the $knn argument rules — the ONE copy shared by the parser
// (parseKnn, after its shape/presence checks) and the executor's detection
// walk (which re-validates because programmatic NewKnn filters never see the
// parser). Message texts are the normative parse-error strings.
func (k Knn) Validate() error {
	if len(k.Query) == 0 {
		return errors.New("$knn: $query must be non-empty")
	}
	for _, f := range k.Query {
		if math.IsNaN(float64(f)) || math.IsInf(float64(f), 0) {
			return errors.New("$knn: $query must contain finite numbers")
		}
	}
	if k.K < 1 || k.K > KnnMaxK {
		return fmt.Errorf("$knn: $k must be an integer in [1, %d], got %d", KnnMaxK, k.K)
	}
	if k.Ef != 0 && (k.Ef < k.K || k.Ef > KnnMaxEf) {
		return fmt.Errorf("$knn: $ef must be an integer in [$k, %d], got %d", KnnMaxEf, k.Ef)
	}
	return nil
}

// KnnOpt is an option for NewKnn.
type KnnOpt func(*Knn)

// KnnEf sets the explicit ANN candidate/beam depth ($ef).
func KnnEf(ef int) KnnOpt { return func(k *Knn) { k.Ef = ef } }

// KnnIndex names the vector index to search ($index) — required only when the
// field has more than one vector index.
func KnnIndex(name string) KnnOpt { return func(k *Knn) { k.Index = name } }

// NewKnn is the programmatic constructor for the $knn clause: wrap it in a
// query.Key naming the vector field. It exists because programmatic consumers
// build their ANN filter as a Go value and never touch JSON; every validation
// the parser applies is re-checked at query build time (detection), which is
// the only validation a hand-built filter ever sees.
func NewKnn(vec []float32, k int, opts ...KnnOpt) Knn {
	kn := Knn{Query: vec, K: k}
	for _, o := range opts {
		o(&kn)
	}
	return kn
}

// FilterTreeAny walks the standard filter tree and reports whether pred is
// true for any node. It descends And/Or/Nor/Not/Key — in BOTH their value and
// pointer forms: every composite here has value-receiver methods, so a
// pointer-built &Not{…}/&Key{…}/&Or{…} satisfies Filter too, and a walker that
// switches only on value types silently skips such nodes. That is not a
// stylistic gap — ContainsKnn is a mass-delete guard (see Knn), and a missed
// node is a guard bypass.
func FilterTreeAny(f Filter, pred func(Filter) bool) bool {
	if f == nil {
		return false
	}
	if pred(f) {
		return true
	}
	switch ft := f.(type) {
	case And:
		return anyFilterTree(ft, pred)
	case *And:
		return anyFilterTree(*ft, pred)
	case Or:
		return anyFilterTree(ft, pred)
	case *Or:
		return anyFilterTree(*ft, pred)
	case Nor:
		return anyFilterTree(ft, pred)
	case *Nor:
		return anyFilterTree(*ft, pred)
	case Not:
		return FilterTreeAny(ft.Filter, pred)
	case *Not:
		return FilterTreeAny(ft.Filter, pred)
	case Key:
		return FilterTreeAny(ft.Filter, pred)
	case *Key:
		return FilterTreeAny(ft.Filter, pred)
	case ElemMatch:
		return FilterTreeAny(ft.Cond, pred)
	case *ElemMatch:
		return FilterTreeAny(ft.Cond, pred)
	}
	return false
}

func anyFilterTree(fs []Filter, pred func(Filter) bool) bool {
	for _, f := range fs {
		if FilterTreeAny(f, pred) {
			return true
		}
	}
	return false
}

// CustomFilter reports whether f is a filter this package does not define:
// one of the caller's own. Its Ok may read any field of the value it is
// given, and its IndexBounds are a superset of its matches' entries in no
// particular order, as the Filter contract has them and no more.
func CustomFilter(f Filter) bool {
	switch f.(type) {
	case nil, All, *All, Text, *Text, Knn, *Knn, Key, *Key, And, *And, Or, *Or, Nor, *Nor, Not, *Not,
		*Comp, In, *In, Exists, *Exists, TypeFilter, *TypeFilter, Regexp, *Regexp, Size, *Size,
		ElemMatch, *ElemMatch:
		return false
	}
	return true
}

// HasCustomFilter reports whether f is, or holds, a CustomFilter.
func HasCustomFilter(f Filter) bool {
	return FilterTreeAny(f, CustomFilter)
}

func isKnnLeaf(f Filter) bool {
	switch f.(type) {
	case Knn, *Knn:
		return true
	}
	return false
}

func isSourceLeaf(f Filter) bool {
	switch f.(type) {
	case Knn, *Knn, Text, *Text:
		return true
	}
	return false
}

func isTextLeaf(f Filter) bool {
	switch f.(type) {
	case Text, *Text:
		return true
	}
	return false
}

// ContainsText reports whether the tree contains a Text ANYWHERE, pointer
// nodes included — same full-walk contract as ContainsKnn. Consumers use it
// both to reject bad placements ($text under $or/$nor/$not) and as the
// post-condition that the fts residual extraction stripped every Text node.
func ContainsText(f Filter) bool {
	return FilterTreeAny(f, isTextLeaf)
}

// ContainsKnn reports whether the tree contains a Knn ANYWHERE. It MUST walk
// the whole tree, pointer nodes included: a Knn under Not would evaluate
// !false == match-all (see the Knn type comment), so every consumer that
// rejects bad placements needs the full walk.
func ContainsKnn(f Filter) bool {
	return FilterTreeAny(f, isKnnLeaf)
}

// ContainsSourceFilter reports whether the tree contains a SOURCE filter — one
// matched by an index (Text, Knn) rather than by Ok. RECURSIVE, not a shallow
// type check: the only legal shapes are Key{path, Knn} and And{Text, …}, so a
// shallow test would return false for every real query and protect nobody.
// External consumers that post-filter by calling Filter.Ok directly (the
// subscription pattern) MUST reject these: Text.Ok matches everything, Knn.Ok
// matches nothing.
func ContainsSourceFilter(f Filter) bool {
	return FilterTreeAny(f, isSourceLeaf)
}

// ContainsElemMatch reports whether f contains a $elemMatch anywhere. Index
// bounds of such a filter are supersets, never the exact value image.
func ContainsElemMatch(f Filter) bool {
	return FilterTreeAny(f, func(f Filter) bool {
		switch f.(type) {
		case ElemMatch, *ElemMatch:
			return true
		}
		return false
	})
}

// IndexBoundsExact reports whether the index bounds of a Key's inner filter
// f are the exact key image of its Ok set on a field stored ascending, or
// inverted when reverse — the premise of every plan that skips the residual
// FilterIter for a covered field (indexCoversFilter, indexScanCoversFilter
// and the verify chain in the planner). IndexBounds is only contracted to
// be a SUPERSET, so the filters whose bounds are that image are listed, and
// every other one keeps its residual:
//
//   - a comparison, $in, and the filter that matches every value;
//   - $type, but for null: a missing field and an empty array are indexed
//     under the null key, and Ok rejects both;
//   - $regex of a whole anchored literal, ascending only: beyond one the
//     prefix range admits every continuation, the pattern only some (^abc$,
//     ^ab.*c, ^a\w), and the reverse transform pads a prefix-derived bound
//     past the group's neighbours (see qplanner.transformReverseBounds);
//   - a disjunction of those, and a conjunction in which one of them
//     constrains the value: And.IndexBounds keeps its first constraining
//     conjunct alone, so two of them bound a superset.
//
// Not among them: $elemMatch (element-level or re-keyed sub-field bounds — a
// scalar, or an object carrying the value, sits inside them without
// matching); $not, $nor, $exists and $size (no bounds at all against a
// selective Ok), as an $in or an $or past orExpressionLimit and an $or of
// nothing; a key inside the key, which bounds its own path; and a filter of
// the caller's own (CustomFilter), whose bounds answer to the contract
// alone.
func IndexBoundsExact(f Filter, reverse bool) bool {
	switch ft := f.(type) {
	case *Comp, All, *All:
		return true
	case In:
		return len(ft.Values) < orExpressionLimit
	case *In:
		return len(ft.Values) < orExpressionLimit
	case And:
		return andBoundsExact(ft, reverse)
	case *And:
		return andBoundsExact(*ft, reverse)
	case Or:
		return orBoundsExact(ft, reverse)
	case *Or:
		return orBoundsExact(*ft, reverse)
	case TypeFilter:
		return ft.Type != anyenc.TypeNull
	case *TypeFilter:
		return ft.Type != anyenc.TypeNull
	case Regexp:
		_, complete := ft.literalPrefix()
		return complete && !reverse
	case *Regexp:
		_, complete := ft.literalPrefix()
		return complete && !reverse
	}
	return false
}

// andBoundsExact: at most one conjunct constrains the value, and its bounds
// are exact.
func andBoundsExact(fs []Filter, reverse bool) bool {
	constraining := 0
	for _, f := range fs {
		if matchesEverything(f) {
			continue
		}
		if constraining++; constraining > 1 || !IndexBoundsExact(f, reverse) {
			return false
		}
	}
	return true
}

// orBoundsExact: Or.IndexBounds is the union of its branches' bounds, where
// each has some and they are not too many.
func orBoundsExact(fs []Filter, reverse bool) bool {
	if len(fs) == 0 || len(fs) > orExpressionLimit {
		return false
	}
	for _, f := range fs {
		if !IndexBoundsExact(f, reverse) {
			return false
		}
	}
	return true
}

// GuaranteesPresence reports whether a SPARSE index on fieldName can serve f:
// every matching document carries fieldName, and every index bound f puts on
// fieldName lands on a key the index wrote. A sparse index omits a missing
// leaf (see index.emitLeaf: presence is the leaf's existence, and an explicit
// null is indexed), so both hold when
//
//   - some top-level conjunct on fieldName rejects a missing field (a nil
//     value): {$exists:true}, a range, an equality to a non-null value,
//     {$type:"null"}, {$ne:null}; and
//   - no conjunct that admits a missing field contributes bounds on
//     fieldName — $ne aside, whose bounds hold every existing leaf of a
//     matching document. Over a path through an array the conjuncts are
//     satisfied leaf by leaf, so {"x.y":{"$exists":true,"$eq":null}}
//     matches {"x":[{"y":1},{"z":2}]} through the missing leaf while its
//     null bound seeks a key the index never wrote. An $or and any other
//     bound source are screened the same way; an object-form $elemMatch on
//     a parent path is re-keyed onto the sub-field and evaluated there — a
//     matching element carries the leaf, so it can guarantee presence
//     itself.
//
// Probing the predicates' own Ok keeps this in lockstep with match semantics.
// An OR, a $exists:false, a lone negation that matches a missing field
// ($ne: x, an $nin without null), an
// equality-to-null, an $in containing null, or no predicate on the field at
// all yield false, keeping that sparse index out of consideration (the planner
// then falls back to a complete index or scan).
func GuaranteesPresence(f Filter, fieldName string) bool {
	guaranteed, sound := sparsePresence(f, fieldName)
	return guaranteed && sound
}

// sparsePresence walks the top-level conjunction: guaranteed reports a
// conjunct on fieldName that rejects a missing field, sound that no conjunct
// admitting one bounds fieldName.
func sparsePresence(f Filter, fieldName string) (guaranteed, sound bool) {
	switch ft := f.(type) {
	case Key:
		// Source filters (Knn, Text) are matched by an index, not by Ok, so
		// their Ok says nothing about presence. Knn is the trap this guard
		// exists for: its fail-closed Ok would probe as rejecting a missing
		// field — the AGGRESSIVE answer, feeding sparse-index selection with
		// a claim the filter never made. (Text is "safe" only because its Ok
		// fails open; special-case it anyway rather than lean on that
		// accident.)
		if isSourceLeaf(ft.Filter) {
			return false, true
		}
		if pathIs(ft.Path, fieldName) {
			return leafPresence(ft.Filter, fieldName)
		}
		// Only a parent path re-keys bounds onto fieldName: the object form
		// of $elemMatch constrains the sub-field inside one element.
		if !pathIsParent(ft.Path, fieldName) {
			return false, true
		}
		if cond, sub, ok := ft.elemMatchSubField(fieldName); ok {
			return sparsePresence(cond, sub)
		}
		return false, true
	case And:
		sound = true
		for _, sub := range ft {
			g, s := sparsePresence(sub, fieldName)
			if !s {
				return false, false
			}
			guaranteed = guaranteed || g
		}
		return guaranteed, sound
	case *And:
		return sparsePresence(*ft, fieldName)
	case nil:
		return false, true
	default:
		return false, len(f.IndexBounds(fieldName, nil)) == 0
	}
}

// leafPresence is sparsePresence for the inner filter of a Key on fieldName,
// whose conjuncts are quantified over the leaf set independently.
func leafPresence(f Filter, fieldName string) (guaranteed, sound bool) {
	switch ft := f.(type) {
	case And:
		sound = true
		for _, sub := range ft {
			g, s := leafPresence(sub, fieldName)
			if !s {
				return false, false
			}
			guaranteed = guaranteed || g
		}
		return guaranteed, sound
	case *And:
		return leafPresence(*ft, fieldName)
	}
	var buf syncpool.DocBuffer
	if !f.Ok(nil, &buf) {
		return true, true
	}
	// $ne holds for EVERY leaf (Comp.OkLeaves), so each existing leaf of a
	// matching document lies inside its bounds: they can miss no written key.
	if c, ok := f.(*Comp); ok && c.CompOp == CompOpNe {
		return false, true
	}
	return false, len(f.IndexBounds(fieldName, nil)) == 0
}

// pathRest consumes path, joined by ".", from the front of name and returns
// what is left of name; ok is false when path is not a dotted prefix of name
// or path is empty. No string is built.
func pathRest(path []string, name string) (rest string, ok bool) {
	for i, seg := range path {
		if i > 0 {
			if len(name) == 0 || name[0] != '.' {
				return "", false
			}
			name = name[1:]
		}
		if !strings.HasPrefix(name, seg) {
			return "", false
		}
		name = name[len(seg):]
	}
	return name, len(path) > 0
}

// pathIs reports whether path joined by "." equals name.
func pathIs(path []string, name string) bool {
	rest, ok := pathRest(path, name)
	return ok && len(rest) == 0
}

// pathIsParent reports whether path joined by "." is a proper dotted prefix
// of name.
func pathIsParent(path []string, name string) bool {
	rest, ok := pathRest(path, name)
	return ok && len(rest) > 1 && rest[0] == '.'
}

type Exists struct{}

func (e Exists) Ok(v *anyenc.Value, buf *syncpool.DocBuffer) bool {
	return v != nil
}

func (e Exists) IndexBounds(fieldName string, bs Bounds) (bounds Bounds) {
	return bs
}

func (e Exists) String() string {
	return fmt.Sprintf(`{"$exists": true}`)
}

type TypeFilter struct {
	Type anyenc.Type
}

// Ok matches the value's own type or, for an array, any element's type (as
// MongoDB: {"$type":"number"} on ["x",1] matches, {"$type":"array"} matches
// the array itself). A missing field has no type: {"$type":"null"} needs an
// explicit null.
func (e TypeFilter) Ok(v *anyenc.Value, buf *syncpool.DocBuffer) bool {
	if v == nil {
		return false
	}
	if v.Type() == e.Type {
		return true
	}
	if v.Type() == anyenc.TypeArray {
		arr, _ := v.Array()
		for _, el := range arr {
			if el.Type() == e.Type {
				return true
			}
		}
	}
	return false
}

func (e TypeFilter) IndexBounds(fieldName string, bs Bounds) (bounds Bounds) {
	if e.Type == anyenc.TypeVectorF32 {
		// A vector is not a range: contribute no bounds and let the filter do the
		// work. The [tag, tag+1) bound below does not survive inversion — on a
		// DESCENDING index the reverse transform of a tag-10 range selects nothing
		// at all, so Count and Iter both return 0 (measured; drop this guard and
		// TestType_VectorF32_AcrossIndexes in any-store-tests:apitest fails on
		// every "-v" config). Costs a scan, which is the right price for a type
		// that has no order.
		//
		// This is separate from — and was masked by — the inverted-vector-tag read
		// bug fixed in anyenc/parser.go: that one silently dropped vector-valued
		// rows from ANY reverse-index scan, filter or not.
		return bs
	}
	// Upper bound is the next type tag, exclusive: this covers every key of
	// type e.Type regardless of its payload bytes (an inclusive
	// {tag, 0xff} end under-approximates — a payload whose first byte is
	// 0xff sorts past it).
	return bs.Append(Bound{
		Start:        tagBound[byte(e.Type)],
		End:          tagBound[byte(e.Type)+1],
		StartInclude: true,
		EndInclude:   false,
		startEdge:    true,
		endEdge:      true,
	})
}

func (e TypeFilter) String() string {
	return fmt.Sprintf(`{"$type": "%s"}`, Type(e.Type).String())
}

type Regexp struct {
	Regexp *regexp.Regexp
	// Options are the Mongo $options flags ("i", "m", "s") the parser baked
	// into Regexp as a leading (?flags) group; String renders them back. A
	// Regexp built by hand carries them here only: the seek prefix then
	// screens i and m itself, since neither survives in the compiled pattern.
	Options string

	// prefix is the literal every match must start with (the head of an
	// anchored ^literal pattern) and prefixComplete whether the pattern is
	// that literal and nothing more, so its match set is exactly the
	// prefix-continuation group. NewRegexp computes them once; a Regexp
	// built as a bare literal derives them on demand.
	prefix         string
	prefixComplete bool
	prefixKnown    bool
}

// NewRegexp builds the $regex predicate for a compiled pattern; options are
// the $options flags the caller folded into it as a leading (?flags) group.
func NewRegexp(re *regexp.Regexp, options string) Regexp {
	prefix, complete := literalPrefix(re.String())
	return Regexp{Regexp: re, Options: options, prefix: prefix, prefixComplete: complete, prefixKnown: true}
}

func (r Regexp) Ok(v *anyenc.Value, buf *syncpool.DocBuffer) bool {
	if v == nil {
		return false
	}
	if v.Type() != anyenc.TypeString && v.Type() != anyenc.TypeArray {
		return false
	}
	if v.Type() == anyenc.TypeArray {
		// Any string element may match; other elements have no text.
		vals, _ := v.Array()
		for _, val := range vals {
			if exp, err := val.StringBytes(); err == nil && r.Regexp.Match(exp) {
				return true
			}
		}
		return false
	}
	exp, err := v.StringBytes()
	if err != nil {
		return false
	}
	return r.Regexp.Match(exp)
}

// rawPattern strips the (?flags) group parseRegexp injected for Options,
// recovering the pattern as written.
func (r Regexp) rawPattern() string {
	pattern := r.Regexp.String()
	if r.Options != "" {
		pattern = strings.TrimPrefix(pattern, "(?"+r.Options+")")
	}
	return pattern
}

func (r Regexp) literalPrefix() (prefix string, complete bool) {
	if r.prefixKnown {
		return r.prefix, r.prefixComplete
	}
	if strings.ContainsAny(r.Options, "im") {
		return "", false
	}
	return literalPrefix(r.Regexp.String())
}

// IndexBounds seeks the prefix-continuation group of an anchored literal
// head: a SOUND superset of the matches (every match starts with the
// prefix), exact only when the pattern is that literal and nothing more
// (literalPrefix's complete) — the planner elides the residual filter on
// that basis alone. No prefix, no bounds.
func (r Regexp) IndexBounds(_ string, bs Bounds) (bounds Bounds) {
	prefix, _ := r.literalPrefix()
	if prefix == "" {
		return bs
	}
	var (
		prefixBuf     = make([]byte, 0, len(prefix)+2)
		prefixEncoded = anyenc.AppendAnyValue(prefixBuf, prefix)
	)
	// strip the 'eof' byte
	prefixEncoded = prefixEncoded[:len(prefixEncoded)-1]
	// Exclusive prefix-successor End, not the inclusive prefix+0xFF idiom:
	// the latter drops any value whose payload continues with a raw 0xFF
	// byte right after the prefix (the key is longer, so it compares greater
	// than the End) — the same under-approximation 192c239 removed from
	// TypeFilter. The successor admits exactly the prefix-continuation
	// group, and survives the reverse-index transform (see
	// qplanner.transformReverseBounds).
	bound := Bound{
		Start:        prefixEncoded,
		End:          PrefixSuccessor(prefixEncoded),
		StartInclude: true,
		EndInclude:   false,
	}
	return bs.Append(bound)
}

// literalPrefix returns the literal every match of pattern must begin with
// — the head of an anchored ^literal… pattern — and whether the pattern is
// that anchored literal and nothing more, i.e. matches exactly the strings
// starting with it. Read off the parsed syntax tree so the prefix means what
// the engine means: a quantifier binds the last literal (^ab* → "a", ^ab+ →
// "ab"), an
// escape class is not a literal (^\d → ""), a top-level alternation has no
// common head (^ab|^xy → ""), a case-folded literal or a line anchor
// (i / m flags, inline or via $options) rules the prefix out, and so does a
// literal U+FFFD, which stands for any invalid byte. An empty prefix is
// never complete.
func literalPrefix(pattern string) (prefix string, complete bool) {
	re, err := syntax.Parse(pattern, syntax.Perl)
	if err != nil {
		return "", false
	}
	re = re.Simplify()
	if re.Op != syntax.OpConcat || len(re.Sub) < 2 || re.Sub[0].Op != syntax.OpBeginText {
		return "", false
	}
	var sb strings.Builder
	i := 1
	for ; i < len(re.Sub); i++ {
		sub := re.Sub[i]
		if sub.Op == syntax.OpPlus && sub.Sub[0].Op == syntax.OpLiteral && sub.Sub[0].Flags&syntax.FoldCase == 0 {
			// x+ requires x at least once: it extends the prefix and ends it.
			for _, c := range sub.Sub[0].Rune {
				sb.WriteRune(c)
			}
			break
		}
		if sub.Op != syntax.OpLiteral || sub.Flags&syntax.FoldCase != 0 {
			break
		}
		for _, c := range sub.Rune {
			sb.WriteRune(c)
		}
	}
	prefix = sb.String()
	if strings.ContainsRune(prefix, utf8.RuneError) {
		// The engine decodes every invalid byte as U+FFFD, so this literal
		// also matches byte strings the UTF-8 form of U+FFFD does not prefix.
		return "", false
	}
	return prefix, i == len(re.Sub)
}

func (r Regexp) String() string {
	if r.Options != "" {
		return fmt.Sprintf(`{"$regex": "%s", "$options": "%s"}`, r.rawPattern(), r.Options)
	}
	return fmt.Sprintf(`{"$regex": "%s"}`, r.Regexp.String())
}

type Size struct {
	Size int64
}

func (s Size) Ok(v *anyenc.Value, buf *syncpool.DocBuffer) bool {
	if v == nil {
		return false
	}
	array, err := v.Array()
	if err != nil {
		return false
	}
	return int64(len(array)) == s.Size
}

func (s Size) IndexBounds(_ string, bs Bounds) (bounds Bounds) {
	return bs
}

func (s Size) String() string {
	return fmt.Sprintf(`{"$size": %d}`, s.Size)
}
