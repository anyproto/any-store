package query

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode"

	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-store/v2/internal/parser"
)

// ErrVectorNotOrderable is returned when an ordering operator ($gt/$gte/$lt/$lte)
// is given a vector operand. Vectors are not points on the scalar order (Rule
// V): the anyenc tag order sorts every vector above every scalar, which made
// such a comparison true for every document — emptying the collection on Delete.
// Equality ($eq/$ne) against a vector remains legal: it is byte equality.
var ErrVectorNotOrderable = errors.New("any-store: a vector is not orderable")

type Operator uint8

const (
	opAnd Operator = iota
	opOr
	opNor
	opText

	_opVal
	opNe
	opEq
	opGt
	opGte
	opLt
	opLte

	opIn
	opNin
	opAll
	opNot
	opExists
	opType
	opRegexp
	opSize

	// opKnn is appended at the END of the block deliberately: it stays > _opVal
	// (field-level for free via isTopLevel) and shifts no existing iota value.
	opKnn

	// opOptions is not a predicate: it is the Mongo-style modifier of a sibling
	// $regex ({f: {"$regex": "...", "$options": "i"}}). It is in the vocabulary
	// so the token is recognized (and advertised by Operators()), but it is
	// consumed by parseCompObjOp's visitor and compiled into the sibling
	// Regexp, never by makeCompFilter. Appended at the end for the same
	// iota-stability reason as opKnn.
	opOptions

	// opElemMatch: {"$elemMatch": …}, field-level (> _opVal); appended for the
	// same iota-stability reason.
	opElemMatch
)

var opBytesPrefix = []byte("$")

func MustParseCondition(cond any) Filter {
	f, err := ParseCondition(cond)
	if err != nil {
		panic(err)
	}
	return f
}

func ParseCondition(cond any) (Filter, error) {
	if cond == nil {
		return All{}, nil
	}
	if f, ok := cond.(Filter); ok {
		return f, nil
	}

	v, err := parser.Parse(cond)
	if err != nil {
		return nil, err
	}
	return parseAnd(v)
}

// errEmptyLogicalArray is the rejection for {"$and": []}, {"$or": []} and
// {"$nor": []} (MongoDB's rule: the operand must be a non-empty array). An
// empty disjunction is false and an empty conjunction is true, so letting the
// shape through would make a filter built from an empty list match nothing or
// everything depending on the operator — and a Delete with it empty the
// collection. A caller that means "every document" writes {}.
func errEmptyLogicalArray(op string) error {
	return &ParseError{Op: op, Reason: op + " must be a non-empty array"}
}

func parseAndArray(v *anyenc.Value) (f Filter, err error) {
	if v.Type() != anyenc.TypeArray {
		return nil, &ParseError{Op: "$and", Reason: "$and must be an array"}
	}
	arr, _ := v.Array()
	if len(arr) == 0 {
		return nil, errEmptyLogicalArray("$and")
	}
	var fs And
	if len(arr) > 1 {
		fs = make(And, 0, len(arr))
	}
	for i, el := range arr {
		if f, err = parseAnd(el); err != nil {
			return nil, atPath(err, strconv.Itoa(i))
		}
		if fs != nil {
			fs = append(fs, f)
		}
	}
	if fs != nil {
		return &fs, nil
	}
	return
}

func parseOrArray(v *anyenc.Value) (f Filter, err error) {
	if v.Type() != anyenc.TypeArray {
		return nil, &ParseError{Op: "$or", Reason: "$or must be an array"}
	}
	arr, _ := v.Array()
	if len(arr) == 0 {
		return nil, errEmptyLogicalArray("$or")
	}
	var fs Or
	if len(arr) > 1 {
		fs = make(Or, 0, len(arr))
	}
	for i, el := range arr {
		if f, err = parseAnd(el); err != nil {
			return nil, atPath(err, strconv.Itoa(i))
		}
		if fs != nil {
			fs = append(fs, f)
		}
	}
	if fs != nil {
		return fs, nil
	}
	return
}

func parseNorArray(v *anyenc.Value) (f Filter, err error) {
	if v.Type() != anyenc.TypeArray {
		return nil, &ParseError{Op: "$nor", Reason: "$nor must be an array"}
	}
	arr, _ := v.Array()
	if len(arr) == 0 {
		return nil, errEmptyLogicalArray("$nor")
	}
	fs := make(Nor, 0, len(arr))
	for i, el := range arr {
		if f, err = parseAnd(el); err != nil {
			return nil, atPath(err, strconv.Itoa(i))
		}
		fs = append(fs, f)
	}
	return fs, nil
}

func parseAnd(val *anyenc.Value) (res Filter, err error) {
	if val.Type() != anyenc.TypeObject {
		return nil, &ParseError{Reason: "query filter must be an object"}
	}
	obj, _ := val.Object()
	var fs And
	var f Filter
	if obj.Len() > 1 {
		fs = make(And, 0, obj.Len())
	}
	var (
		isOp bool
		op   Operator
	)
	obj.Visit(func(key []byte, v *anyenc.Value) {
		if err != nil {
			return
		}
		isOp, op, err = isOperator(key)
		if err != nil {
			err = atPath(err, string(key))
			return
		}
		if isOp {
			if !isTopLevel(op) {
				// isOperator has already recognized the key, so this fires for
				// a KNOWN operator in a position that does not accept it (e.g.
				// {"$eq": 1}) — a distinct fault from an unrecognized token,
				// deliberately not wrapping ErrUnknownOperator.
				err = atPath(&ParseError{
					Op:     string(key),
					Reason: "operator " + string(key) + " is not valid at the top level",
				}, string(key))
				return
			}

			switch op {
			case opAnd:
				if f, err = parseAndArray(v); err != nil {
					err = atPath(err, string(key))
					return
				}
				if fs != nil {
					fs = append(fs, f)
				}
			case opOr:
				if f, err = parseOrArray(v); err != nil {
					err = atPath(err, string(key))
					return
				}
				if fs != nil {
					fs = append(fs, f)
				}
			case opNor:
				if f, err = parseNorArray(v); err != nil {
					err = atPath(err, string(key))
					return
				}
				if fs != nil {
					fs = append(fs, f)
				}
			case opText:
				if f, err = parseText(v); err != nil {
					err = atPath(err, string(key))
					return
				}
				if fs != nil {
					fs = append(fs, f)
				}
			default:
				panic(fmt.Errorf("unexpected top level operator: %v", string(key)))
			}
		} else {
			if f, err = parseComp(string(key), v); err != nil {
				err = atPath(err, string(key))
				return
			}
			if fs != nil {
				fs = append(fs, f)
			}
		}
	})
	if err != nil {
		return nil, err
	}
	if fs != nil {
		return fs, nil
	}
	if f == nil {
		// The empty object {} is the condition every document satisfies
		// (MongoDB's rule), as the whole filter and as an element of
		// $and/$or/$nor. It must be a real filter, never nil: the logical
		// operators evaluate every element they hold.
		return All{}, nil
	}
	return f, nil
}

func parseComp(key string, v *anyenc.Value) (f Filter, err error) {
	var fk Key
	if strings.Contains(key, ".") {
		fk.Path = strings.Split(key, ".")
	} else {
		fk.Path = []string{key}
	}
	if v.Type() == anyenc.TypeObject {
		if fk.Filter, err = parseCompObj(v); err != nil {
			return nil, err
		}
	} else {
		eq := &Comp{}
		eq.EqValue = v.MarshalTo(nil)
		eq.notArray = v.Type() != anyenc.TypeArray
		fk.Filter = eq
	}
	return fk, nil
}

func parseCompObj(v *anyenc.Value) (Filter, error) {
	hasCompOp, f, err := parseCompObjOp(v)
	if err != nil {
		return nil, err
	}
	if hasCompOp {
		return f, nil
	} else {
		cmp := &Comp{}
		cmp.EqValue = v.MarshalTo(nil)
		cmp.CompOp = CompOpEq
		cmp.notArray = v.Type() != anyenc.TypeArray
		return cmp, nil
	}
}

func parseCompObjOp(val *anyenc.Value) (hasOp bool, f Filter, err error) {
	obj, e := val.Object()
	if e != nil {
		return false, nil, &ParseError{Reason: "expected an object of operators"}
	}
	if obj.Len() == 0 {
		// No $-operator keys (the empty object {}): treat as an equality
		// match against the whole object value, like MongoDB.
		return false, nil, nil
	}
	firstKey, _ := obj.Field(0)
	if !strings.HasPrefix(firstKey, "$") {
		// MongoDB classifies an object value by its first key only
		// (isExpressionDocument): an ordinary first key makes the whole
		// object a literal value, even when later keys start with '$'.
		return false, nil, nil
	}
	var (
		isOp   bool
		op     Operator
		hasKnn bool
	)

	// $options is a modifier of a sibling $regex, not a predicate of its own:
	// the visitor validates each occurrence in place and every $regex operand
	// is compiled AFTER the walk, so the pairing is key-order independent and
	// faults are reported in key order.
	var (
		optionsSeen  bool
		regexOptions string
		regexVals    []*anyenc.Value
		regexIdxs    []int // reserved slot in fs; -1 = the single f
	)

	var fs And
	if obj.Len() > 1 {
		fs = make(And, 0, obj.Len())
	}

	obj.Visit(func(key []byte, v *anyenc.Value) {
		if err != nil {
			return
		}
		isOp, op, err = isOperator(key)
		if err != nil {
			err = atPath(err, string(key))
			return
		}
		if isOp {
			if isTopLevel(op) {
				err = atPath(&ParseError{
					Op:     string(key),
					Reason: "operator " + string(key) + " is not valid in a field condition",
				}, string(key))
				return
			}
			if op == opOptions {
				if optionsSeen {
					// Unreachable via JSON (the parser collapses duplicate keys
					// last-wins), but a hand-built anyenc object can carry
					// duplicates — reject rather than guess which one applies.
					err = atPath(&ParseError{
						Op:     string(key),
						Reason: "duplicate $options",
					}, string(key))
					return
				}
				optionsSeen = true
				if regexOptions, err = parseRegexpOptions(v); err != nil {
					err = atPath(err, string(key))
				}
				return
			}
			if op == opKnn {
				hasKnn = true
			}
			if op == opRegexp {
				regexVals = append(regexVals, v)
				if fs != nil {
					regexIdxs = append(regexIdxs, len(fs))
					fs = append(fs, nil)
				} else {
					regexIdxs = append(regexIdxs, -1)
				}
				return
			}
			if f, err = makeCompFilter(op, v); err != nil {
				err = atPath(err, string(key))
				return
			}
			if fs != nil {
				fs = append(fs, f)
			}
		} else {
			err = atPath(&ParseError{
				Reason: "mixed operators and values",
			}, string(key))
			return
		}
	})
	if err != nil {
		return false, nil, err
	}
	if optionsSeen && len(regexVals) == 0 {
		return false, nil, atPath(&ParseError{
			Op:     "$options",
			Reason: "$options requires a $regex in the same condition object",
		}, "$options")
	}
	for i, rv := range regexVals {
		var rf Filter
		if rf, err = parseRegexp(rv, regexOptions); err != nil {
			return false, nil, atPath(err, "$regex")
		}
		if regexIdxs[i] >= 0 {
			fs[regexIdxs[i]] = rf
		} else {
			f = rf
		}
	}
	// A $knn is a ranked SOURCE, not a predicate: And{Knn, Comp} on one field
	// would leave the Comp as a residual on a field the source already owns,
	// with fail-closed Knn.Ok lurking under any evaluator that sees the pair.
	// One JSON object, one operator. (Programmatic And{Key{f,Knn},Key{f,Comp}}
	// stays legal — the residual builder strips by node identity.)
	if hasKnn && obj.Len() > 1 {
		return false, nil, &ParseError{Op: "$knn", Reason: "$knn must be the only operator on its field"}
	}
	if fs != nil {
		// $options occupies a key but compiles into the sibling Regexp, so a
		// canonical {"$regex":…,"$options":…} object holds one predicate —
		// return it bare, not as a one-element And.
		if len(fs) == 1 {
			return true, fs[0], nil
		}
		return true, fs, nil
	}
	return true, f, nil
}

func makeCompFilter(op Operator, v *anyenc.Value) (f Filter, err error) {
	// Rule V at the door: an ordering op against a vector operand is
	// decidable syntactically, so reject it here rather than silently evaluating
	// to false. This also stops it reflecting through $not, where a
	// never-satisfiable inner predicate becomes match-all. Comp.Ok keeps the
	// eval-time guard for hand-built filters, which never see the parser.
	switch op {
	case opGt, opGte, opLt, opLte:
		if v.Type() == anyenc.TypeVectorF32 {
			return nil, &ParseError{
				Op:     opName(op),
				Reason: ErrVectorNotOrderable.Error() + ": use $eq for exact match, or a $vector index for similarity search",
				Err:    ErrVectorNotOrderable,
			}
		}
	}
	switch op {
	case opEq:
		cmp := &Comp{}
		cmp.EqValue = v.MarshalTo(nil)
		cmp.CompOp = CompOpEq
		cmp.notArray = v.Type() != anyenc.TypeArray
		return cmp, nil
	case opNe:
		cmp := &Comp{}
		cmp.EqValue = v.MarshalTo(nil)
		cmp.CompOp = CompOpNe
		cmp.notArray = v.Type() != anyenc.TypeArray
		return cmp, nil
	case opGt:
		cmp := &Comp{}
		cmp.EqValue = v.MarshalTo(nil)
		cmp.CompOp = CompOpGt
		cmp.notArray = v.Type() != anyenc.TypeArray
		return cmp, nil
	case opGte:
		cmp := &Comp{}
		cmp.EqValue = v.MarshalTo(nil)
		cmp.CompOp = CompOpGte
		cmp.notArray = v.Type() != anyenc.TypeArray
		return cmp, nil
	case opLt:
		cmp := &Comp{}
		cmp.EqValue = v.MarshalTo(nil)
		cmp.CompOp = CompOpLt
		cmp.notArray = v.Type() != anyenc.TypeArray
		return cmp, nil
	case opLte:
		cmp := &Comp{}
		cmp.EqValue = v.MarshalTo(nil)
		cmp.CompOp = CompOpLte
		cmp.notArray = v.Type() != anyenc.TypeArray
		return cmp, nil
	case opNot:
		var isOp bool
		not := Not{}
		if isOp, not.Filter, err = parseCompObjOp(v); err != nil {
			// No extra wrapping: the caller's visitor prefixes "$not" onto the
			// ParseError path, which locates the failure better than the old
			// "%w for operator $not" suffix did.
			return nil, err
		}
		if !isOp {
			return nil, &ParseError{Op: "$not", Reason: "no operators found for $not"}
		}
		// A Knn under Not would evaluate !false == match-all (fail-closed Ok
		// reflected). Unrepresentable, at the door.
		if ContainsKnn(not.Filter) {
			return nil, &ParseError{Op: "$knn", Reason: "$knn is not allowed under $not"}
		}
		return not, nil
	case opExists:
		return parseExists(v)
	case opType:
		return parseType(v)
	case opRegexp:
		// Unreached: parseCompObjOp defers $regex to pair it with $options.
		// Kept so a future caller gets a plain regex, not the default arm.
		return parseRegexp(v, "")
	case opSize:
		return parseSize(v)
	case opElemMatch:
		return parseElemMatch(v)
	case opKnn:
		// This arm is critical: without it a $knn value would fall through to
		// makeArrComp, whose default arm panics on an unrecognized op.
		return parseKnn(v)
	default:
		return makeArrComp(op, v)
	}
}

// parseKnn parses the {"$knn":{...}} options object. Exactly one form is
// accepted; every rejection is a parse error with a normative message. All of
// these rules are RE-CHECKED at detection time (query build), because the two
// production consumers construct query.Knn programmatically and never pass
// through this parser.
func parseKnn(v *anyenc.Value) (Filter, error) {
	if v.Type() != anyenc.TypeObject {
		// NOTE: a sole-key {"$vector":[…]} object cannot even reach here as an
		// object — anyenc decodes it into a TypeVectorF32 VALUE before the
		// parser runs. That extjson landmine is why the payload key is $query.
		return nil, &ParseError{Op: "$knn", Reason: `$knn must be an object, e.g. {"$knn":{"$query":[...],"$k":10}}`}
	}
	obj, _ := v.Object()
	var (
		kn       Knn
		hasQuery bool
		hasK     bool
		perr     error
	)
	obj.Visit(func(key []byte, val *anyenc.Value) {
		if perr != nil {
			return
		}
		// fail records a structured rejection located at this $knn sub-key.
		fail := func(reason string) {
			perr = atPath(&ParseError{Op: "$knn", Reason: reason}, string(key))
		}
		switch string(key) {
		case "$query":
			var ok bool
			kn.Query, ok = anyenc.AppendFloat32s(val.MarshalTo(nil), nil)
			if !ok {
				fail(`$knn: $query must be an array of numbers or {"$vector":[...]}`)
				return
			}
			hasQuery = true
		case "$k":
			n, e := val.Int()
			if e != nil || val.Type() != anyenc.TypeNumber || float64(n) != val.GetFloat64() || n < 1 || n > KnnMaxK {
				fail(fmt.Sprintf("$knn: $k must be an integer in [1, %d], got %v", KnnMaxK, val))
				return
			}
			kn.K = n
			hasK = true
		case "$ef":
			n, e := val.Int()
			if e != nil || val.Type() != anyenc.TypeNumber || float64(n) != val.GetFloat64() || n > KnnMaxEf {
				fail(fmt.Sprintf("$knn: $ef must be an integer in [$k, %d], got %v", KnnMaxEf, val))
				return
			}
			kn.Ef = n
		case "$index":
			sb, e := val.StringBytes()
			if e != nil {
				fail("$knn: $index must be a string")
				return
			}
			kn.Index = string(sb)
		case "$vector":
			fail(`unknown $knn field: $vector (did you mean "$query"? $vector is the value-type wrapper: {"$query":{"$vector":[...]}})`)
		case "$maxDistance", "$minScore", "$prefilter", "$nprobe":
			// Reserved so adding them later is non-breaking; rejected in v1.
			fail(fmt.Sprintf("$knn: %s is reserved and not supported", string(key)))
		default:
			fail(fmt.Sprintf("unknown $knn field: %s", string(key)))
		}
	})
	if perr != nil {
		return nil, perr
	}
	if !hasQuery {
		return nil, &ParseError{Op: "$knn", Reason: "$knn requires $query"}
	}
	if !hasK {
		return nil, &ParseError{Op: "$knn", Reason: "$knn requires $k (the number of neighbours to select)"}
	}
	// Range/finiteness rules live in ONE place, shared with the executor's
	// detection walk (which validates programmatic NewKnn filters).
	if err := kn.Validate(); err != nil {
		return nil, &ParseError{Op: "$knn", Reason: err.Error(), Err: err}
	}
	return kn, nil
}

// parseText parses the $text predicate object into a Text filter:
//
//	{
//	  "$search": "free text \"phrases\" prefix* ^anchored",  // should/OR (or AND, see below)
//	  "$defaultOperator": "and" | "or",            // default joins $search terms
//	  "$require": "critical" | ["a", "\"b c\""],   // each entry required (AND)
//	  "$exclude": "spam" | ["draft", "x*"],         // each entry excluded
//	  "$fields": "title" | ["title", "body"]        // match in these index fields only
//	}
//
// $require/$exclude take a string or an array of strings; each entry reuses the
// phrase/prefix/anchor syntax of $search (ParseTextSearch) with its boolean role
// fixed by the field. This replaces inline +/- in the search string, which is
// unsafe for raw user input (see ParseTextSearch). $fields scopes every clause
// to the listed index fields. $language/$caseSensitive/$diacriticSensitive are
// accepted and ignored (the analyzer is language-neutral). Note the Text caveat:
// outside an FTS-driven query its Ok matches everything.
func parseText(v *anyenc.Value) (Filter, error) {
	if v.Type() != anyenc.TypeObject {
		return nil, &ParseError{Op: "$text", Reason: `$text must be an object, e.g. {"$search":"..."}`}
	}
	obj, _ := v.Object()
	var (
		search      string
		hasS        bool
		defaultAnd  bool
		requireRaws []string
		excludeRaws []string
		fields      []string
		perr        error
	)
	// fail records a structured rejection located at the given $text sub-key.
	fail := func(field, reason string) {
		perr = atPath(&ParseError{Op: "$text", Reason: reason}, field)
	}
	// appendStrings reads a string or array-of-strings field into dst.
	appendStrings := func(field string, val *anyenc.Value, dst []string) []string {
		switch val.Type() {
		case anyenc.TypeString:
			sb, _ := val.StringBytes()
			return append(dst, string(sb))
		case anyenc.TypeArray:
			arr, _ := val.Array()
			for _, e := range arr {
				sb, er := e.StringBytes()
				if er != nil {
					fail(field, field+" entries must be strings")
					return dst
				}
				dst = append(dst, string(sb))
			}
			return dst
		default:
			fail(field, field+" must be a string or an array of strings")
			return dst
		}
	}
	obj.Visit(func(key []byte, val *anyenc.Value) {
		if perr != nil {
			return
		}
		switch string(key) {
		case "$search":
			sb, e := val.StringBytes()
			if e != nil {
				fail("$search", "$search must be a string")
				return
			}
			search, hasS = string(sb), true
		case "$defaultOperator":
			sb, e := val.StringBytes()
			if e != nil {
				fail("$defaultOperator", `$defaultOperator must be a string ("and" or "or")`)
				return
			}
			switch strings.ToLower(string(sb)) {
			case "and":
				defaultAnd = true
			case "or", "":
				defaultAnd = false
			default:
				fail("$defaultOperator", fmt.Sprintf(`$defaultOperator must be "and" or "or", got %q`, string(sb)))
			}
		case "$require":
			requireRaws = appendStrings("$require", val, requireRaws)
		case "$exclude":
			excludeRaws = appendStrings("$exclude", val, excludeRaws)
		case "$fields":
			fields = appendStrings("$fields", val, fields)
			if perr == nil && len(fields) == 0 {
				fail("$fields", "$fields must name at least one field")
				return
			}
			for _, f := range fields {
				if f == "" {
					fail("$fields", "$fields entries must be non-empty field names")
					return
				}
			}
			fields = dedupeStrings(fields)
		case "$language", "$caseSensitive", "$diacriticSensitive":
			// accepted for Mongo compatibility, ignored in v1
		default:
			fail(string(key), "unknown $text field: "+string(key))
		}
	})
	if perr != nil {
		return nil, perr
	}
	if !hasS {
		return nil, &ParseError{Op: "$text", Reason: "$text requires $search"}
	}

	clauses := ParseTextSearch(search) // all should
	for _, r := range requireRaws {
		clauses = appendTextClauses(clauses, r, TextMust)
	}
	for _, r := range excludeRaws {
		clauses = appendTextClauses(clauses, r, TextMustNot)
	}
	return Text{Search: search, DefaultAnd: defaultAnd, Clauses: clauses, Fields: fields}, nil
}

// ParseTextSearch splits a $text $search string into clauses. It is a purely
// syntactic scan — no analysis/tokenization happens here (that is the FTS
// executor's job, using the index's analyzer). Every clause it returns is a
// should (OR) clause; required/excluded clauses come from the typed $require /
// $exclude sub-fields instead (see parseText), not from inline string signs.
//
//   - "double quoted"  → a phrase clause (positional adjacency).
//   - word*            → a prefix clause (vocabulary expansion).
//   - "double quoted"* → a phrase-prefix clause: the phrase followed by a
//     completion of its last word (search-as-you-type).
//   - ^word, ^"..."    → an anchored clause: the match must start at the
//     document's first token. Combines with * (^word*, ^"..."*).
//   - word             → a plain term clause.
//
// A ^ or * that is not attached to a word or phrase (a lone "^", "*", "^*") is
// dropped. A * inside the quotes is ignored (the analyzer drops it); only a *
// right after the closing quote makes a phrase-prefix. A doubled quote inside
// a phrase ("" as in FTS5) is a literal quote, for the scripts whose words keep
// one (Hebrew צה"ל).
//
// Deliberately there is NO inline +/- boolean syntax. Parsing boolean intent out
// of a raw human search string is a footgun for an embedded library whose common
// use is "forward the end-user's search box straight into $search": a user typing
// "-9" (meaning −9°C) or "+1" (a vote) would silently get an exclusion/require.
// The same characters are harmless here — they are punctuation the analyzer drops
// — so "-9" is just the term "9". Boolean require/exclude lives in the structured
// $require / $exclude arrays, which are unambiguous and run through the same
// analyzer. An app that wants single-box power-user syntax can parse it itself and
// populate those fields.
func ParseTextSearch(s string) []TextClause {
	var clauses []TextClause
	rs := []rune(s)
	i, n := 0, len(rs)
	for i < n {
		for i < n && unicode.IsSpace(rs[i]) {
			i++
		}
		if i >= n {
			break
		}
		anchored := false
		if rs[i] == '^' {
			anchored = true
			i++
			if i >= n || unicode.IsSpace(rs[i]) {
				continue // a lone ^ anchors nothing
			}
		}
		if rs[i] == '"' {
			i++ // opening quote
			var sb strings.Builder
			for i < n {
				if rs[i] == '"' {
					if i+1 < n && rs[i+1] == '"' {
						sb.WriteByte('"') // "" → a literal quote
						i += 2
						continue
					}
					i++ // closing quote
					break
				}
				sb.WriteRune(rs[i])
				i++
			}
			raw := strings.TrimSpace(sb.String())
			prefix := false
			for i < n && rs[i] == '*' {
				prefix = true // "phrase"* — the last word is a stem
				i++
			}
			if raw != "" {
				clauses = append(clauses, TextClause{Raw: raw, Phrase: true, Prefix: prefix, Anchored: anchored, Op: TextShould})
			}
			continue
		}
		start := i
		for i < n && !unicode.IsSpace(rs[i]) {
			i++
		}
		word := string(rs[start:i])
		prefix := false
		if strings.HasSuffix(word, "*") {
			prefix = true
			word = strings.TrimRight(word, "*")
		}
		if word != "" {
			clauses = append(clauses, TextClause{Raw: word, Prefix: prefix, Anchored: anchored, Op: TextShould})
		}
	}
	return clauses
}

// dedupeStrings drops repeated entries, keeping first occurrences in order.
func dedupeStrings(ss []string) []string {
	out := ss[:0]
	for i, s := range ss {
		if !slices.Contains(ss[:i], s) {
			out = append(out, s)
		}
	}
	return out
}

// appendTextClauses parses raw with ParseTextSearch and appends its clauses to
// dst with their boolean role forced to op (used for $require / $exclude entries,
// which reuse the phrase/prefix/anchor syntax but fix the clause role by field).
func appendTextClauses(dst []TextClause, raw string, op TextOp) []TextClause {
	for _, c := range ParseTextSearch(raw) {
		c.Op = op
		dst = append(dst, c)
	}
	return dst
}

func parseSize(v *anyenc.Value) (Filter, error) {
	f, err := v.Float64()
	if err != nil || math.IsNaN(f) || math.IsInf(f, 0) || f != math.Trunc(f) {
		return nil, &ParseError{Op: "$size", Reason: "$size must be an integer", Err: err}
	}
	if f < 0 || f > math.MaxInt32 {
		return nil, &ParseError{Op: "$size", Reason: "$size must be a non-negative 32-bit integer"}
	}
	return Size{Size: int64(f)}, nil
}

func parseRegexp(v *anyenc.Value, options string) (Filter, error) {
	switch v.Type() {
	case anyenc.TypeString:
		exp, err := v.StringBytes()
		if err != nil {
			return nil, &ParseError{Op: "$regex", Reason: "invalid regular expression: " + err.Error(), Err: err}
		}
		pattern := string(exp)
		// Compile the raw pattern first so diagnostics quote what the caller
		// wrote, not the rewritten pattern with the injected flag group.
		compiledRegexp, err := regexp.Compile(pattern)
		if err != nil {
			return nil, &ParseError{Op: "$regex", Reason: "invalid regular expression: " + err.Error(), Err: err}
		}
		if options != "" {
			// Validated flags (i, m, s) cannot break a pattern that already
			// compiled; the guard is defensive.
			if compiledRegexp, err = regexp.Compile("(?" + options + ")" + pattern); err != nil {
				return nil, &ParseError{Op: "$regex", Reason: "invalid regular expression: " + err.Error(), Err: err}
			}
			return NewRegexp(compiledRegexp, options), nil
		}
		return NewRegexp(compiledRegexp, ""), nil
	default:
		return nil, &ParseError{Op: "$regex", Reason: "$regex must be a string, got " + v.String()}
	}
}

// parseRegexpOptions validates a $options operand: a string using only flags
// Go's RE2 shares with MongoDB — i (case-insensitive), m (multiline ^/$), s
// (dot matches newline). Mongo's x and u have no RE2 equivalent and are
// rejected. The pairing with a sibling $regex is enforced by parseCompObjOp
// after the key walk.
func parseRegexpOptions(v *anyenc.Value) (string, error) {
	flags, err := v.StringBytes()
	if err != nil {
		return "", &ParseError{Op: "$options", Reason: "$options must be a string, got " + v.String(), Err: err}
	}
	for _, c := range flags {
		switch c {
		case 'i', 'm', 's':
		default:
			return "", &ParseError{Op: "$options", Reason: fmt.Sprintf("unsupported $options flag %q; supported: i (case-insensitive), m (multiline), s (dot matches newline)", c)}
		}
	}
	return string(flags), nil
}

func rejectDollarArrayElements(op Operator, vals []*anyenc.Value, knownOpsOnly bool) error {
	for i, el := range vals {
		if el != nil && el.Type() == anyenc.TypeObject {
			if obj := el.GetObject(); obj.Len() > 0 {
				k0, _ := obj.Field(0)
				if !strings.HasPrefix(k0, "$") {
					continue
				}
				if knownOpsOnly {
					if isOp, _, opErr := isOperator([]byte(k0)); opErr != nil || !isOp {
						continue
					}
				}
				return atPath(&ParseError{
					Op:     opName(op),
					Reason: "cannot nest $ under " + opName(op),
				}, strconv.Itoa(i))
			}
		}
	}
	return nil
}

func makeArrComp(op Operator, v *anyenc.Value) (Filter, error) {
	if v.Type() != anyenc.TypeArray {
		return nil, &ParseError{Op: opName(op), Reason: opName(op) + " must be an array"}
	}
	vals, _ := v.Array()
	switch op {
	case opIn:
		if err := rejectDollarArrayElements(op, vals, false); err != nil {
			return nil, err
		}
		return NewInValue(vals...), nil
	case opNin:
		if err := rejectDollarArrayElements(op, vals, false); err != nil {
			return nil, err
		}
		return Nor(makeEqArray(v)), nil
	case opAll:
		if len(vals) == 0 {
			// {"$all": []} matches no document (MongoDB's rule). The
			// conjunction of no equalities would be true for every document,
			// one without the field too, so it compiles to the empty $in:
			// false for every value, and the isUnsatisfiable short-circuit of
			// the query layer.
			return NewInValue(), nil
		}
		if f, ok, err := parseAllElemMatch(vals); err != nil || ok {
			return f, err
		}
		if err := rejectDollarArrayElements(op, vals, true); err != nil {
			return nil, err
		}
		return And(makeEqArray(v)), nil
	default:
		panic(fmt.Errorf("unexpected operator: %v", op))
	}
}

func makeEqArray(v *anyenc.Value) []Filter {
	vals, _ := v.Array()
	res := make([]Filter, len(vals))
	// All EqValues are marshaled into one shared buffer; offsets are recorded
	// first and slices taken after the final append, so buffer reallocation
	// during marshaling cannot invalidate earlier values.
	var buf []byte
	offs := make([]int, len(vals)+1)
	for i, av := range vals {
		buf = av.MarshalTo(buf)
		offs[i+1] = len(buf)
	}
	for i, av := range vals {
		eq := &Comp{CompOp: CompOpEq}
		eq.EqValue = buf[offs[i]:offs[i+1]:offs[i+1]]
		eq.notArray = av.Type() != anyenc.TypeArray
		res[i] = eq
	}
	return res
}

func parseExists(v *anyenc.Value) (f Filter, err error) {
	switch v.Type() {
	case anyenc.TypeFalse, anyenc.TypeNull:
		return Not{Exists{}}, nil
	case anyenc.TypeNumber:
		if v.GetFloat64() == 0 {
			return Not{Exists{}}, nil
		}
	}
	return Exists{}, nil
}

func parseType(v *anyenc.Value) (f Filter, err error) {
	switch v.Type() {
	case anyenc.TypeNumber:
		n, _ := v.Int()
		tv := Type(n)
		if (tv > TypeObject && tv != TypeObjectID && tv != TypeVectorF32 && tv != TypeDateTime) || tv < 0 {
			return nil, &ParseError{Op: "$type", Reason: fmt.Sprintf("unexpected type: %d", n)}
		}
		return TypeFilter{Type: anyenc.Type(tv)}, err
	case anyenc.TypeString:
		bs, _ := v.StringBytes()
		if string(bs) == "bool" {
			// Mongo's alias for either boolean; anyenc keeps true and false as
			// two types, so it is the union of both.
			return Or{TypeFilter{Type: anyenc.TypeTrue}, TypeFilter{Type: anyenc.TypeFalse}}, nil
		}
		tv, ok := stringToType[string(bs)]
		if !ok {
			return nil, &ParseError{Op: "$type", Reason: "unexpected type: " + string(bs)}
		}
		return TypeFilter{Type: anyenc.Type(tv)}, err
	default:
		return nil, &ParseError{Op: "$type", Reason: "$type must be a number or a string, got " + v.String()}
	}
}

func isOperator(key []byte) (ok bool, op Operator, err error) {
	if bytes.HasPrefix(key, opBytesPrefix) {
		// The map[string([]byte)] lookup does not allocate; this is the hot
		// recognition path for every '$'-prefixed key.
		if op, ok = operators[string(key)]; ok {
			return true, op, nil
		}
		return true, 0, &ParseError{
			Op:     string(key),
			Reason: "unknown operator: " + string(key),
			Err:    ErrUnknownOperator,
		}
	}
	return false, 0, nil
}

func isTopLevel(op Operator) bool {
	return op < _opVal
}
