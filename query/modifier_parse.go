package query

import (
	"bytes"
	"fmt"
	"slices"
	"sort"
	"strings"

	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-store/v2/internal/parser"
)

// modifierOps is the modifier grammar's operator vocabulary as data: the
// single source of truth for modifier recognition. parseModRoot dispatches
// through it and ModifierOperators exports it — so the parser, its errors,
// and the advertised vocabulary cannot drift apart.
var modifierOps = map[string]func(key []byte, val *anyenc.Value) (Modifier, error){
	"$set":      newSetModifier,
	"$unset":    newUnsetModifier,
	"$inc":      newIncModifier,
	"$rename":   newRenameModifier,
	"$pop":      newPopModifier,
	"$push":     newPushModifier,
	"$pull":     newPullModifier,
	"$pullAll":  newPullAllModifier,
	"$addToSet": newAddToSetModifier,
}

// ModifierOperators returns the operator vocabulary accepted by the modifier
// parser — every top-level '$'-key ParseModifier recognizes, sorted and with
// the leading '$'. The slice is a fresh copy: callers may keep or mutate it.
// Use it to advertise the grammar (docs, error payloads) instead of
// hand-copying the list.
func ModifierOperators() []string {
	res := make([]string, 0, len(modifierOps))
	for name := range modifierOps {
		res = append(res, name)
	}
	sort.Strings(res)
	return res
}

func MustParseModifier(modifier any) Modifier {
	res, err := ParseModifier(modifier)
	if err != nil {
		panic(err)
	}
	return res
}

// ParseModifier parses an update modifier document. Rejections are reported
// as *ParseError with Source "modifier"; see ParseError.
//
// Modify returns the modified document as its result; read that, not the
// document passed in. A modifier with a path segment that names an array
// index past the padding limit (anyencutil.MaxArrayPadding) is applied once to
// a copy of the document, and the copy is the result: the document passed in
// is left as it was, whether the modifier succeeds or Modify returns an error.
// Any other modifier changes the document passed in and returns it. $set,
// $push and $addToSet store a copy of an operand that can be changed in
// place, so applying a modifier never changes it, and every document gets a
// value of its own.
//
// A modifier given as an *anyenc.Value is copied, so the parsed modifier does
// not depend on the caller's value after the call, and a nil value in it is
// read as null, as it marshals: Set("x", nil) in a $set sets x to null, as
// {"$set":{"x":null}} does, not a removal. It may nest at most 512
// levels, the modifier object being the first, as anyenc's parser reads, so
// an operand is at most 510 levels deep; a deeper one, or a value that
// contains itself, is a *ParseError.
func ParseModifier(modifier any) (Modifier, error) {
	if m, ok := modifier.(Modifier); ok {
		return m, nil
	}

	v, err := parser.Parse(modifier)
	if err != nil {
		return nil, err
	}
	if goValue, ok := modifier.(*anyenc.Value); ok {
		// Built in Go, the value has no parser's depth bound: copied, or
		// stored into a document, a value that contains itself would recurse
		// until the stack ran out. The check stops at the bound.
		if nestsDeeper(goValue, maxModifierDepth) {
			return nil, &ParseError{Source: "modifier", Reason: fmt.Sprintf("modifier is nested deeper than %d levels", maxModifierDepth)}
		}
		a := &anyenc.Arena{}
		v = a.Copy(goValue)
		fillNulls(a, v)
	}
	m, err := parseModRoot(v)
	if err != nil {
		return nil, withSource(err, "modifier")
	}
	if chain, ok := m.(ModifierChain); ok && mayExceedPadding(chain) {
		return paddingStaged{ModifierChain: chain}, nil
	}
	return m, nil
}

// maxModifierDepth is the deepest a modifier given as an *anyenc.Value may
// nest, the modifier object being the first level: the depth anyenc's parser
// reads, to which a modifier given as JSON or bytes is held by its parse.
const maxModifierDepth = 512

// nestsDeeper reports whether v nests objects and arrays more than levels
// deep, v included. It stops at the bound, so a value that contains itself
// is reported deeper rather than walked forever.
func nestsDeeper(v *anyenc.Value, levels int) bool {
	switch v.Type() {
	case anyenc.TypeObject:
		if levels == 0 {
			return true
		}
		deeper := false
		v.GetObject().Visit(func(_ []byte, f *anyenc.Value) {
			deeper = deeper || nestsDeeper(f, levels-1)
		})
		return deeper
	case anyenc.TypeArray:
		if levels == 0 {
			return true
		}
		for _, e := range v.GetArray() {
			if nestsDeeper(e, levels-1) {
				return true
			}
		}
	}
	return false
}

// fillNulls gives each nil field and element of v, a copy the parsed modifier
// owns, an explicit null. Built in Go, Set("x", nil) leaves a nil value that
// marshals as null, and the modifier reads it as the parsed form reads null:
// as an operand, nil would be a removal to $set (anyencutil.Walk removes a
// field its finalize returns nil for) and match no null to $pull. v is
// bounded by maxModifierDepth.
func fillNulls(a *anyenc.Arena, v *anyenc.Value) {
	switch v.Type() {
	case anyenc.TypeObject:
		obj := v.GetObject()
		var nils []string
		obj.Visit(func(k []byte, f *anyenc.Value) {
			if f == nil {
				nils = append(nils, string(k))
			} else {
				fillNulls(a, f)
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
				fillNulls(a, e)
			}
		}
	}
}

func parseModRoot(v *anyenc.Value) (m Modifier, err error) {
	if v.Type() != anyenc.TypeObject {
		return nil, &ParseError{Reason: "modifier must be an object"}
	}
	obj, _ := v.Object()
	root := ModifierChain{}
	obj.Visit(func(key []byte, v *anyenc.Value) {
		if err != nil {
			return
		}
		create, ok := modifierOps[string(key)]
		if !ok {
			err = atPath(&ParseError{
				Op:     string(key),
				Reason: "unknown modifier: " + string(key),
				Err:    ErrUnknownOperator,
			}, string(key))
			return
		}
		var mods ModifierChain
		if mods, err = parseMod(string(key), v, create); err != nil {
			err = atPath(err, string(key))
			return
		}
		root = append(root, mods...)
	})
	if err != nil {
		return nil, err
	}
	if len(root) > 0 {
		return root, nil
	}
	return nil, &ParseError{Reason: "empty modifier"}
}

func parseMod(op string, v *anyenc.Value, create func(key []byte, val *anyenc.Value) (Modifier, error)) (root ModifierChain, err error) {
	if v.Type() != anyenc.TypeObject {
		return nil, &ParseError{Op: op, Reason: op + " must be an object of field paths"}
	}
	obj, _ := v.Object()
	obj.Visit(func(key []byte, v *anyenc.Value) {
		if err != nil {
			return
		}

		if bytes.HasPrefix(key, opBytesPrefix) {
			err = atPath(&ParseError{
				Op:     string(key),
				Reason: "unexpected operator " + string(key) + ", expected a field path",
			}, string(key))
			return
		}
		var mod Modifier
		if mod, err = create(key, v); err != nil {
			err = atPath(err, string(key))
			return
		}
		if curRen, isRen := mod.(modifierRename); isRen {
			for _, prev := range root {
				prevRen := prev.(modifierRename)
				if pathsOverlap(curRen.fieldPath, prevRen.fieldPath) ||
					pathsOverlap(curRen.fieldPath, prevRen.val) ||
					pathsOverlap(curRen.val, prevRen.fieldPath) ||
					pathsOverlap(curRen.val, prevRen.val) {
					err = atPath(&ParseError{
						Op:     "$rename",
						Reason: "conflicting $rename paths",
					}, string(key))
					return
				}
			}
		}
		root = append(root, mod)
	})
	return
}

func newSetModifier(key []byte, v *anyenc.Value) (Modifier, error) {
	return modifierSet{
		fieldPath: strings.Split(string(key), "."),
		val:       v,
	}, nil
}

func newUnsetModifier(key []byte, _ *anyenc.Value) (Modifier, error) {
	return modifierUnset{
		fieldPath: strings.Split(string(key), "."),
	}, nil
}

func newIncModifier(key []byte, v *anyenc.Value) (Modifier, error) {
	if v.Type() != anyenc.TypeNumber {
		return nil, &ParseError{Op: "$inc", Reason: "$inc requires a numeric value, got " + v.String()}
	}
	return modifierInc{
		fieldPath: strings.Split(string(key), "."),
		val:       v.GetFloat64(),
	}, nil
}

func hasPathPrefix(path, prefix []string) bool {
	return len(prefix) <= len(path) && slices.Equal(path[:len(prefix)], prefix)
}

func pathsOverlap(a, b []string) bool {
	return hasPathPrefix(a, b) || hasPathPrefix(b, a)
}

func newRenameModifier(key []byte, v *anyenc.Value) (Modifier, error) {
	stringBytes, err := v.StringBytes()
	if err != nil {
		return nil, &ParseError{Op: "$rename", Reason: "$rename requires a string target field path, got " + v.String(), Err: err}
	}
	srcStr := string(key)
	dstStr := string(stringBytes)
	src := strings.Split(srcStr, ".")
	dst := strings.Split(dstStr, ".")
	if slices.Equal(src, dst) {
		return nil, &ParseError{
			Op:     "$rename",
			Reason: fmt.Sprintf("the source and target field for $rename must differ: %s: %q", srcStr, dstStr),
		}
	}
	if hasPathPrefix(src, dst) || hasPathPrefix(dst, src) {
		return nil, &ParseError{
			Op:     "$rename",
			Reason: fmt.Sprintf("the source and target field for $rename must not be on the same path: %s: %q", srcStr, dstStr),
		}
	}
	return modifierRename{
		fieldPath: src,
		val:       dst,
	}, nil
}

func newPopModifier(key []byte, v *anyenc.Value) (Modifier, error) {
	f, err := v.Float64()
	if err != nil || (f != 1 && f != -1) {
		return nil, &ParseError{Op: "$pop", Reason: "$pop must be 1 (last) or -1 (first), got " + v.String(), Err: err}
	}
	return modifierPop{
		fieldPath: strings.Split(string(key), "."),
		val:       int(f),
	}, nil
}

// eachKey is the key of MongoDB's $each form of $push and $addToSet.
var eachKey = []byte("$each")

// refuseEachForm refuses an operand of $push (firstOnly false) or $addToSet
// (firstOnly true) that MongoDB reads as the operator's $each form, with its
// modifiers (mods), which any-store does not implement: taken as a value,
// the object would be stored as it is where MongoDB stores its elements.
// MongoDB reads a $push operand object with an $each key, wherever it is
// among the keys, as that form (PushNode::init, push_node.cpp:80 at r8.0.0:
// modExpr[kEachClauseName]), and an $addToSet operand object only when $each
// is its first key (AddToSetNode::init, addtoset_node.cpp:77-94). Any other
// operand is one value, an object with keys that start with '$' included: a
// DBRef ({"$ref":"users","$id":7}) is appended as it is, as MongoDB appends
// it, and so is {"n":1,"$slice":2}.
func refuseEachForm(op, mods string, v *anyenc.Value, firstOnly bool) error {
	obj := v.GetObject()
	if obj == nil {
		return nil
	}
	found, first := false, true
	obj.Visit(func(k []byte, _ *anyenc.Value) {
		if (first || !firstOnly) && bytes.Equal(k, eachKey) {
			found = true
		}
		first = false
	})
	if !found {
		return nil
	}
	where := "with an $each key"
	if firstOnly {
		where = "whose first key is $each"
	}
	return &ParseError{
		Op:     op,
		Reason: op + " takes one value: its $each form (" + mods + "), an operand object " + where + ", is not supported",
	}
}

func newPushModifier(key []byte, v *anyenc.Value) (Modifier, error) {
	if err := refuseEachForm("$push", "$each, $position, $slice, $sort", v, false); err != nil {
		return nil, err
	}
	return modifierPush{
		fieldPath: strings.Split(string(key), "."),
		val:       v,
	}, nil
}

func newPullModifier(key []byte, v *anyenc.Value) (Modifier, error) {
	pull := modifierPull{
		fieldPath: strings.Split(string(key), "."),
	}
	if v.Type() == anyenc.TypeObject {
		// Every object operand to $pull is a condition, as in MongoDB (never a
		// literal-equality fallback). Its first key decides the form: a
		// field-level operator other than $not ($gt, $in, $eq, $elemMatch, …)
		// is a value predicate on each element; anything else (a field name,
		// {}, or $and/$or/$nor) is a document condition applied to each object
		// element (MongoDB's ObjectMatcher; leading $not is rejected as an
		// invalid top-level operator).
		obj, _ := v.Object()
		valueForm := false
		if obj.Len() > 0 {
			firstKey, _ := obj.Field(0)
			isOp, op, opErr := isOperator([]byte(firstKey))
			valueForm = opErr == nil && isOp && !isTopLevel(op) && op != opNot
		}
		if valueForm {
			hasCompOp, cond, err := parseCompObjOp(v)
			if err != nil {
				return nil, err
			}
			if !hasCompOp {
				return nil, &ParseError{Op: "$pull", Reason: "expected an object of operators"}
			}
			if ContainsKnn(cond) {
				return nil, &ParseError{Op: "$knn", Reason: "$knn is not allowed under $pull"}
			}
			if ContainsSourceFilter(cond) {
				return nil, &ParseError{Op: "$text", Reason: "$text is not allowed under $pull"}
			}
			pull.filter = cond
			return pull, nil
		}
		cond, err := parseAnd(v)
		if err != nil {
			return nil, err
		}
		if ContainsKnn(cond) {
			return nil, &ParseError{Op: "$knn", Reason: "$knn is not allowed under $pull"}
		}
		if ContainsSourceFilter(cond) {
			return nil, &ParseError{Op: "$text", Reason: "$text is not allowed under $pull"}
		}
		pull.filter = cond
		pull.objectForm = true
		return pull, nil
	}
	pull.val = v
	return pull, nil
}

func newPullAllModifier(key []byte, v *anyenc.Value) (Modifier, error) {
	removedValues, err := v.Array()
	if err != nil {
		return nil, &ParseError{Op: "$pullAll", Reason: "$pullAll must be an array, got " + v.String(), Err: err}
	}
	return modifierPullAll{
		fieldPath:     strings.Split(string(key), "."),
		removedValues: removedValues,
	}, nil
}

func newAddToSetModifier(key []byte, v *anyenc.Value) (Modifier, error) {
	if err := refuseEachForm("$addToSet", "$each", v, true); err != nil {
		return nil, err
	}
	return modifierAddToSet{
		fieldPath: strings.Split(string(key), "."),
		val:       v,
	}, nil
}
