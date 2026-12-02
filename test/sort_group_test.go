package test

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"fmt"
	"math/rand"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	anystore "github.com/anyproto/any-store/v2"
	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-store/v2/internal/pipeperf"
	"github.com/anyproto/any-store/v2/query"
)

// An index that orders the leading fields of a sort feeds a group-wise sort:
// the rows that agree on those fields are sorted together and the scan stops
// at the end of the group that holds the limit's last row. These tests check
// the plan shape and compare every result with an order computed in Go from
// the inserted rows, or with the same query run as a full scan and one sort.

// groupWise reports whether the chain sorts group by group.
func groupWise(line string) bool {
	return strings.Contains(line, ",group)") || strings.Contains(line, "-> Sort(group)")
}

// chosenCandidate is the line of the candidate Explain marks as chosen.
func chosenCandidate(t testing.TB, ex anystore.Explain) string {
	t.Helper()
	for line := range strings.SplitSeq(ex.Plan, "\n") {
		if strings.Contains(line, "[chosen]") {
			return line
		}
	}
	require.Failf(t, "no chosen candidate", "plan:\n%s", ex.Plan)
	return ""
}

// sgWant is the reference: the rows keep accepts in order, ties by id
// ascending whatever the sort's direction, cut to the window.
func sgWant(docs []spDoc, keep func(spDoc) bool, order func(x, y spDoc) int, limit, offset uint) []string {
	var rows []spDoc
	for _, d := range docs {
		if keep == nil || keep(d) {
			rows = append(rows, d)
		}
	}
	slices.SortFunc(rows, func(x, y spDoc) int { return cmp.Or(order(x, y), cmp.Compare(x.id, y.id)) })
	rows = rows[min(int(offset), len(rows)):]
	if limit > 0 && int(limit) < len(rows) {
		rows = rows[:limit]
	}
	var out []string
	for _, d := range rows {
		out = append(out, d.id)
	}
	return out
}

type sgCase struct {
	filter  any
	sort    []any
	index   string // the index a group-wise plan scans; "" for a plan that must not group
	keep    func(spDoc) bool
	order   func(x, y spDoc) int
	windows [][2]uint // {limit, offset}; nil for the default set
}

// sgWindows cut a group, end on a group's last row, skip into a group, and
// leave the tail open.
var sgWindows = [][2]uint{{0, 0}, {7, 0}, {5, 0}, {10, 3}, {1, 0}, {0, 4}, {600, 0}}

func sgWindow(q anystore.Query, w [2]uint) anystore.Query {
	if w[0] > 0 {
		q = q.Limit(w[0])
	}
	if w[1] > 0 {
		q = q.Offset(w[1])
	}
	return q
}

func sgCheck(t *testing.T, coll anystore.Collection, docs []spDoc, tc sgCase) {
	t.Helper()
	windows := tc.windows
	if windows == nil {
		windows = sgWindows
	}
	for _, w := range windows {
		name := fmt.Sprintf("filter=%v sort=%v limit=%d offset=%d", tc.filter, tc.sort, w[0], w[1])
		q := sgWindow(coll.Find(tc.filter).Sort(tc.sort...), w)
		ex, err := q.Explain(ctx)
		require.NoError(t, err, name)
		line := iteratorLine(t, ex)
		if w == windows[0] || w == windows[1] {
			t.Logf("%s: %s", name, line)
		}
		if tc.index != "" {
			assert.Contains(t, line, "IndexScan("+tc.index+")", name)
			assert.True(t, groupWise(line), "%s: %s", name, line)
		} else {
			assert.False(t, groupWise(line), "%s: %s", name, line)
		}
		assert.Equal(t, sgWant(docs, tc.keep, tc.order, w[0], w[1]), collectIdsString(t, q), name)
	}
}

func TestSortGroup_SingleIndex(t *testing.T) {
	docs := spDocs()
	fx := newFixture(t)
	coll := spCollection(t, fx, "single", docs, anystore.IndexInfo{Fields: []string{"a"}})
	inRange := func(d spDoc) bool { return d.a >= 10 && d.a < 30 }
	for _, tc := range []sgCase{
		{sort: sortArgs("a", "name"), index: "a", order: func(x, y spDoc) int {
			return cmp.Or(cmp.Compare(x.a, y.a), cmp.Compare(x.name, y.name))
		}},
		{sort: sortArgs("-a", "name"), index: "a", order: func(x, y spDoc) int {
			return cmp.Or(cmp.Compare(y.a, x.a), cmp.Compare(x.name, y.name))
		}},
		{sort: sortArgs("a", "-name"), index: "a", order: func(x, y spDoc) int {
			return cmp.Or(cmp.Compare(x.a, y.a), cmp.Compare(y.name, x.name))
		}},
		// b ties inside a group fall to the id, ascending in both directions.
		{sort: sortArgs("a", "b"), index: "a", order: func(x, y spDoc) int {
			return cmp.Or(cmp.Compare(x.a, y.a), cmp.Compare(x.b, y.b))
		}},
		{sort: sortArgs("-a", "-b"), index: "a", order: func(x, y spDoc) int {
			return cmp.Or(cmp.Compare(y.a, x.a), cmp.Compare(y.b, x.b))
		}},
		// The primary key against the scan's direction is no index order,
		// but a still is.
		{sort: sortArgs("-a", "id"), index: "a", order: func(x, y spDoc) int { return cmp.Compare(y.a, x.a) }},
		{sort: sortArgs("a", "-id"), index: "a", order: func(x, y spDoc) int {
			return cmp.Or(cmp.Compare(x.a, y.a), cmp.Compare(y.id, x.id))
		}},
		// A range on the grouping field, in both directions.
		{filter: `{"a":{"$gte":10,"$lt":30}}`, sort: sortArgs("a", "name"), index: "a", keep: inRange,
			order: func(x, y spDoc) int { return cmp.Or(cmp.Compare(x.a, y.a), cmp.Compare(x.name, y.name)) }},
		{filter: `{"a":{"$gte":10,"$lt":30}}`, sort: sortArgs("-a", "b", "name"), index: "a", keep: inRange,
			order: func(x, y spDoc) int {
				return cmp.Or(cmp.Compare(y.a, x.a), cmp.Compare(x.b, y.b), cmp.Compare(x.name, y.name))
			}},
		// A residual filter thins the groups, some to nothing. Without a
		// limit its full scan is the cheaper plan.
		{filter: `{"b":1}`, sort: sortArgs("a", "name"), index: "a", keep: func(d spDoc) bool { return d.b == 1 },
			order:   func(x, y spDoc) int { return cmp.Or(cmp.Compare(x.a, y.a), cmp.Compare(x.name, y.name)) },
			windows: [][2]uint{{7, 0}, {5, 0}, {10, 3}, {1, 0}}},
		{filter: `{"b":1}`, sort: sortArgs("a", "name"), keep: func(d spDoc) bool { return d.b == 1 },
			order:   func(x, y spDoc) int { return cmp.Or(cmp.Compare(x.a, y.a), cmp.Compare(x.name, y.name)) },
			windows: [][2]uint{{0, 0}, {0, 4}}},
		// Several points of the grouping field: one group per point.
		{filter: `{"a":{"$in":[40,3,77]}}`, sort: sortArgs("-a", "name"), index: "a",
			keep:  func(d spDoc) bool { return d.a == 3 || d.a == 40 || d.a == 77 },
			order: func(x, y spDoc) int { return cmp.Or(cmp.Compare(y.a, x.a), cmp.Compare(x.name, y.name)) }},
		// No leading field of the sort is indexed.
		{sort: sortArgs("name", "a"), order: func(x, y spDoc) int { return cmp.Compare(x.name, y.name) }},
	} {
		sgCheck(t, coll, docs, tc)
	}
}

// A descending index stores a inverted: its forward scan yields the groups
// of Sort(-a, …), its reverse scan those of Sort(a, …).
func TestSortGroup_DescendingIndex(t *testing.T) {
	docs := spDocs()
	fx := newFixture(t)
	coll := spCollection(t, fx, "desc", docs, anystore.IndexInfo{Fields: []string{"-a"}})
	for _, tc := range []sgCase{
		{sort: sortArgs("-a", "name"), index: "-a", order: func(x, y spDoc) int {
			return cmp.Or(cmp.Compare(y.a, x.a), cmp.Compare(x.name, y.name))
		}},
		{sort: sortArgs("a", "-b"), index: "-a", order: func(x, y spDoc) int {
			return cmp.Or(cmp.Compare(x.a, y.a), cmp.Compare(y.b, x.b))
		}},
		{filter: `{"a":{"$lte":50}}`, sort: sortArgs("a", "name"), index: "-a", keep: func(d spDoc) bool { return d.a <= 50 },
			order: func(x, y spDoc) int { return cmp.Or(cmp.Compare(x.a, y.a), cmp.Compare(x.name, y.name)) }},
	} {
		sgCheck(t, coll, docs, tc)
	}
}

// On a compound index the groups are the runs of the fields the sort shares
// with it: both, the first one, or the one after an equality prefix.
func TestSortGroup_CompoundIndex(t *testing.T) {
	docs := spDocs()
	fx := newFixture(t)
	coll := spCollection(t, fx, "compound", docs, anystore.IndexInfo{Fields: []string{"a", "b"}})
	const pa = 42
	keepA := func(d spDoc) bool { return d.a == pa }
	for _, tc := range []sgCase{
		{sort: sortArgs("a", "b", "name"), index: "a,b", order: func(x, y spDoc) int {
			return cmp.Or(cmp.Compare(x.a, y.a), cmp.Compare(x.b, y.b), cmp.Compare(x.name, y.name))
		}},
		{sort: sortArgs("-a", "-b", "name"), index: "a,b", order: func(x, y spDoc) int {
			return cmp.Or(cmp.Compare(y.a, x.a), cmp.Compare(y.b, x.b), cmp.Compare(x.name, y.name))
		}},
		// b is free: the groups are the runs of a.
		{sort: sortArgs("a", "name"), index: "a,b", order: func(x, y spDoc) int {
			return cmp.Or(cmp.Compare(x.a, y.a), cmp.Compare(x.name, y.name))
		}},
		// b runs against the scan: the index orders a alone.
		{sort: sortArgs("a", "-b", "name"), index: "a,b", order: func(x, y spDoc) int {
			return cmp.Or(cmp.Compare(x.a, y.a), cmp.Compare(y.b, x.b), cmp.Compare(x.name, y.name))
		}},
		// a pinned: the scan yields b's runs inside it.
		{filter: fmt.Sprintf(`{"a":%d}`, pa), sort: sortArgs("b", "name"), index: "a,b", keep: keepA,
			order: func(x, y spDoc) int { return cmp.Or(cmp.Compare(x.b, y.b), cmp.Compare(x.name, y.name)) }},
		{filter: fmt.Sprintf(`{"a":%d}`, pa), sort: sortArgs("-b", "name"), index: "a,b", keep: keepA,
			order: func(x, y spDoc) int { return cmp.Or(cmp.Compare(y.b, x.b), cmp.Compare(x.name, y.name)) }},
		// The sort names the pinned field: one group, the whole range.
		{filter: fmt.Sprintf(`{"a":%d}`, pa), sort: sortArgs("a", "name"), index: "a,b", keep: keepA,
			order: func(x, y spDoc) int { return cmp.Compare(x.name, y.name) }},
		// Several points of a, each with every b: groups of a.
		{filter: `{"a":{"$in":[5,90]},"b":{"$in":[0,2]}}`, sort: sortArgs("a", "name"), index: "a,b",
			keep:  func(d spDoc) bool { return (d.a == 5 || d.a == 90) && d.b != 1 },
			order: func(x, y spDoc) int { return cmp.Or(cmp.Compare(x.a, y.a), cmp.Compare(x.name, y.name)) }},
		// b is checked on the index entry before the fetch: the entries
		// that pass still come in runs of a.
		{filter: `{"b":1}`, sort: sortArgs("a", "name"), index: "a,b", keep: func(d spDoc) bool { return d.b == 1 },
			order:   func(x, y spDoc) int { return cmp.Or(cmp.Compare(x.a, y.a), cmp.Compare(x.name, y.name)) },
			windows: [][2]uint{{7, 0}, {5, 0}, {10, 3}, {1, 0}}},
		// A sort that starts at the second field with the first one free.
		{sort: sortArgs("b", "name"), order: func(x, y spDoc) int {
			return cmp.Or(cmp.Compare(x.b, y.b), cmp.Compare(x.name, y.name))
		}},
	} {
		sgCheck(t, coll, docs, tc)
	}
}

// A unique index's cover lookups come back in bound order, so their sort
// stays whole.
func TestSortGroup_CoverLookup(t *testing.T) {
	docs := spDocs()
	fx := newFixture(t)
	coll := spCollection(t, fx, "cover", docs, anystore.IndexInfo{Fields: []string{"u"}, Unique: true})
	in := []int{17, 400, 3, 250}
	sgCheck(t, coll, docs, sgCase{
		filter: fmt.Sprintf(`{"u":{"$in":[%d,%d,%d,%d]}}`, in[0], in[1], in[2], in[3]),
		sort:   sortArgs("-u", "name"),
		keep:   func(d spDoc) bool { return slices.Contains(in, d.u) },
		order:  func(x, y spDoc) int { return cmp.Compare(y.u, x.u) },
	})
	// Without bounds the unique index is scanned: groups of one row.
	sgCheck(t, coll, docs, sgCase{
		sort: sortArgs("-u", "name"), index: "u",
		order: func(x, y spDoc) int { return cmp.Compare(y.u, x.u) },
	})
}

// sgCollection is a collection of n rows whose field m holds runs of ties
// equal values, ids and names permuted against it.
func sgCollection(t testing.TB, n, ties int, extra func(i int) string, idx ...anystore.IndexInfo) (anystore.Collection, []string) {
	t.Helper()
	return sgCollectionIn(t, newFixture(t), n, ties, extra, idx...)
}

func sgCollectionIn(t testing.TB, fx *fixture, n, ties int, extra func(i int) string, idx ...anystore.IndexInfo) (anystore.Collection, []string) {
	t.Helper()
	coll, err := fx.CreateCollection(ctx, "group")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, idx...))
	names := make([]string, 0, len(idx))
	for _, info := range idx {
		names = append(names, strings.Join(info.Fields, ","))
	}
	vals := sgDocs(n, ties, extra)
	for start := 0; start < n; start += 1000 {
		require.NoError(t, coll.Insert(ctx, vals[start:min(start+1000, n)]...))
	}
	return coll, names
}

// sgDocs are the rows of sgCollection.
func sgDocs(n, ties int, extra func(i int) string) []*anyenc.Value {
	rng := rand.New(rand.NewSource(8))
	idPerm, namePerm := rng.Perm(n), rng.Perm(n)
	vals := make([]*anyenc.Value, 0, n)
	for i := range n {
		more := ""
		if extra != nil {
			more = extra(i)
		}
		vals = append(vals, anyenc.MustParseJson(fmt.Sprintf(`{"id":"g%05d","m":%d,"c":%d,"name":"n%05d"%s}`,
			idPerm[i], i/ties, i%2, namePerm[i], more)))
	}
	return vals
}

// sgReference returns the rows of a query over docs as no plan computes
// them: the documents the filter passes, ordered in Go by the keys the sort
// builds of them, ties by id, and cut to the window.
func sgReference(t testing.TB, docs []*anyenc.Value, filter any, sort []any, w [2]uint) []string {
	t.Helper()
	var pass query.Filter = query.All{}
	if filter != nil {
		pass = query.MustParseCondition(filter)
	}
	sorter := query.MustParseSort(sort...)
	type row struct {
		key []byte
		id  string
	}
	var rows []row
	for _, doc := range docs {
		if pass.Ok(doc, nil) {
			rows = append(rows, row{key: sorter.AppendKey(nil, doc), id: string(doc.GetStringBytes("id"))})
		}
	}
	slices.SortFunc(rows, func(a, b row) int {
		return cmp.Or(bytes.Compare(a.key, b.key), strings.Compare(a.id, b.id))
	})
	lo, hi := min(int(w[1]), len(rows)), len(rows)
	if w[0] > 0 {
		hi = min(lo+int(w[0]), len(rows))
	}
	ids := make([]string, 0, hi-lo)
	for _, r := range rows[lo:hi] {
		ids = append(ids, r.id)
	}
	return ids
}

// sgFullScan returns the reference rows of the query mk builds: the query
// with every index priced out, a full scan and one sort of the whole stream.
// mk builds a new query each time: IndexHint sets the hints of the query it
// is called on.
func sgFullScan(t testing.TB, mk func() anystore.Query, indexes []string) []string {
	t.Helper()
	hints := make([]anystore.IndexHint, len(indexes))
	for i, name := range indexes {
		hints[i] = anystore.IndexHint{IndexName: name, Boost: -1_000_000_000}
	}
	ref := mk().IndexHint(hints...)
	ex, err := ref.Explain(ctx)
	require.NoError(t, err)
	line := iteratorLine(t, ex)
	require.True(t, strings.HasPrefix(line, "FullScan"), "reference plan %s", line)
	require.False(t, groupWise(line), "reference plan %s", line)
	return collectIdsString(t, ref)
}

// A group-wise sort under a LIMIT fetches the limit's rows, the rest of the
// group that holds the last of them, and the one row that ends that group;
// an offset's rows as well.
func TestSortGroup_FetchBound(t *testing.T) {
	const n, ties = 4000, 5
	coll, _ := sgCollection(t, n, ties, nil, anystore.IndexInfo{Fields: []string{"m"}})
	qplannerEnableCounters(t) // process-global: this test must not run in parallel
	for _, tc := range []struct {
		filter        any
		sort          []any
		limit, offset uint
		bound         uint64
	}{
		// The groups that hold the limit's rows, and no row behind them: the
		// scan ends at the next group's first index entry, unfetched.
		{sort: sortArgs("m", "name"), limit: 50, bound: 50},
		{sort: sortArgs("-m", "name"), limit: 50, bound: 50},
		{sort: sortArgs("m", "name"), limit: 7, bound: 2 * ties},
		{sort: sortArgs("m", "name"), limit: 50, offset: 120, bound: 170},
		{filter: `{"m":{"$gt":300}}`, sort: sortArgs("m", "name"), limit: 50, bound: 50},
		// Half the rows pass the filter: twice the rows are fetched.
		{filter: `{"c":1}`, sort: sortArgs("m", "name"), limit: 50, bound: 2 * 50},
	} {
		name := fmt.Sprintf("filter=%v sort=%v limit=%d offset=%d", tc.filter, tc.sort, tc.limit, tc.offset)
		q := sgWindow(coll.Find(tc.filter).Sort(tc.sort...), [2]uint{tc.limit, tc.offset})
		ex, err := q.Explain(ctx)
		require.NoError(t, err, name)
		line := iteratorLine(t, ex)
		t.Logf("%s: %s", name, line)
		require.Contains(t, line, "IndexScan(m)", name)
		require.True(t, groupWise(line), "%s: %s", name, line)

		pipeperf.Reset()
		rows := collectIdsString(t, q)
		fetched := qplannerSnapshot().Planner.FetchYields
		require.Len(t, rows, int(tc.limit), name)
		assert.GreaterOrEqual(t, fetched, uint64(tc.limit+tc.offset), name)
		assert.LessOrEqual(t, fetched, tc.bound, "%s: fetched %d rows", name, fetched)
	}
}

// A LIMIT reads the groups at the scan's entry side. Most documents lack z,
// so an ascending sort starts with their group and a full scan is cheaper,
// while a descending one starts at the few distinct values and reads a
// limit's worth of them.
func TestSortGroup_HeavyFirstGroup(t *testing.T) {
	const n = 4000
	coll, indexes := sgCollection(t, n, 5, func(i int) string {
		if i%10 < 7 {
			return ""
		}
		return fmt.Sprintf(`,"z":%d`, i)
	}, anystore.IndexInfo{Fields: []string{"z"}})
	qplannerEnableCounters(t)

	asc := func() anystore.Query { return coll.Find(nil).Sort("z", "name").Limit(50) }
	ex, err := asc().Explain(ctx)
	require.NoError(t, err)
	t.Logf("ascending: %s", iteratorLine(t, ex))
	assert.True(t, strings.HasPrefix(iteratorLine(t, ex), "FullScan"), ex.Plan)

	desc := func() anystore.Query { return coll.Find(nil).Sort("-z", "name").Limit(50) }
	ex, err = desc().Explain(ctx)
	require.NoError(t, err)
	line := iteratorLine(t, ex)
	t.Logf("descending: %s", line)
	require.Contains(t, line, "IndexScan(z)(reverse)", ex.Plan)
	require.True(t, groupWise(line), line)
	pipeperf.Reset()
	got := collectIdsString(t, desc())
	assert.LessOrEqual(t, qplannerSnapshot().Planner.FetchYields, uint64(52))
	assert.Equal(t, sgFullScan(t, desc, indexes), got)

	// Read from the index all the same, the heavy group comes back whole
	// and in order.
	forced := asc().IndexHint(anystore.IndexHint{IndexName: "z", Boost: 1_000_000_000})
	ex, err = forced.Explain(ctx)
	require.NoError(t, err)
	require.True(t, groupWise(iteratorLine(t, ex)), ex.Plan)
	assert.Equal(t, sgFullScan(t, asc, indexes), collectIdsString(t, forced))
}

// A rare value sorts just before the value most documents hold: the limit's
// rows run past the small first group into the heavy one, so the full scan
// stays the plan, for the sort alone and under an $in of the two values.
// Read from the other end the same limit costs a few rows.
func TestSortGroup_HeavyGroupAfterTheFirst(t *testing.T) {
	const n, rare, heavy = 4000, 5, 3200
	coll, indexes := sgCollection(t, n, 1, func(i int) string {
		switch {
		case i < rare:
			return `,"e":0`
		case i < rare+heavy:
			return `,"e":1`
		case i == rare+heavy:
			return `,"e":0.5` // between the two: outside an $in of them
		}
		return fmt.Sprintf(`,"e":%d`, i)
	}, anystore.IndexInfo{Fields: []string{"e"}})
	qplannerEnableCounters(t)

	for _, filter := range []any{nil, `{"e":{"$in":[0,1]}}`} {
		name := fmt.Sprintf("filter=%v", filter)
		mk := func() anystore.Query { return coll.Find(filter).Sort("e", "name").Limit(10) }
		ex, err := mk().Explain(ctx)
		require.NoError(t, err, name)
		line := iteratorLine(t, ex)
		t.Logf("%s: %s", name, line)
		assert.True(t, strings.HasPrefix(line, "FullScan"), "%s: %s\n%s", name, line, ex.Plan)
		// Read from the index all the same, the rows are the same.
		forced := mk().IndexHint(anystore.IndexHint{IndexName: "e", Boost: 1_000_000_000})
		assert.Equal(t, sgFullScan(t, mk, indexes), collectIdsString(t, forced), name)
	}

	desc := func() anystore.Query { return coll.Find(nil).Sort("-e", "name").Limit(10) }
	ex, err := desc().Explain(ctx)
	require.NoError(t, err)
	line := iteratorLine(t, ex)
	t.Logf("descending: %s", line)
	require.True(t, strings.HasPrefix(line, "IndexScan(e)(reverse)") && groupWise(line), ex.Plan)
	pipeperf.Reset()
	got := collectIdsString(t, desc())
	assert.LessOrEqual(t, qplannerSnapshot().Planner.FetchYields, uint64(12))
	assert.Equal(t, sgFullScan(t, desc, indexes), got)
}

// One value in every document: the index orders nothing, and the plan is
// the full scan with or without a limit.
func TestSortGroup_OneGroup(t *testing.T) {
	coll, _ := sgCollection(t, 2000, 2000, nil, anystore.IndexInfo{Fields: []string{"m"}})
	for _, limit := range []uint{0, 50} {
		q := sgWindow(coll.Find(nil).Sort("m", "name"), [2]uint{limit, 0})
		ex, err := q.Explain(ctx)
		require.NoError(t, err)
		line := iteratorLine(t, ex)
		t.Logf("limit=%d: %s", limit, line)
		assert.True(t, strings.HasPrefix(line, "FullScan"), ex.Plan)
		assert.False(t, groupWise(line), line)
	}
}

// Strings that continue one another across a NUL are distinct groups in
// both byte orders: the encoding of "ab" is a prefix of that of "ab\x00c".
func TestSortGroup_NulContinuation(t *testing.T) {
	values := []string{`ab`, `ab\u0000`, `ab\u0000c`, `ab\u0000\u0000`, `abc`, `a`, ``}
	for _, field := range []string{"s", "-s"} {
		fx := newFixture(t)
		coll, err := fx.CreateCollection(ctx, "nul")
		require.NoError(t, err)
		require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{field}}))
		rng := rand.New(rand.NewSource(9))
		var vals []*anyenc.Value
		for i := range 700 {
			vals = append(vals, anyenc.MustParseJson(fmt.Sprintf(`{"id":"d%04d","s":"%s","name":"n%04d"}`,
				i, values[rng.Intn(len(values))], rng.Intn(100000))))
		}
		require.NoError(t, coll.Insert(ctx, vals...))
		for _, tc := range []struct {
			filter any
			sort   []any
		}{
			{sort: sortArgs("s", "name")},
			{sort: sortArgs("-s", "name")},
			{sort: sortArgs("-s", "-name")},
			{filter: `{"s":{"$in":["ab","ab\u0000c","ab\u0000"]}}`, sort: sortArgs("s", "name")},
			{filter: `{"s":{"$in":["ab","ab\u0000c","ab\u0000"]}}`, sort: sortArgs("-s", "name")},
			{filter: `{"s":{"$gt":"ab","$lte":"ab\u0000c"}}`, sort: sortArgs("-s", "name")},
		} {
			for _, w := range [][2]uint{{0, 0}, {40, 0}, {40, 130}} {
				name := fmt.Sprintf("index=%s filter=%v sort=%v limit=%d offset=%d", field, tc.filter, tc.sort, w[0], w[1])
				mk := func() anystore.Query { return sgWindow(coll.Find(tc.filter).Sort(tc.sort...), w) }
				q := mk().IndexHint(anystore.IndexHint{IndexName: field, Boost: 1_000_000_000})
				ex, err := q.Explain(ctx)
				require.NoError(t, err, name)
				line := iteratorLine(t, ex)
				require.True(t, groupWise(line), "%s: %s", name, line)
				assert.Equal(t, sgFullScan(t, mk, []string{field}), collectIdsString(t, q), "%s: %s", name, line)
			}
		}
	}
}

// An array that holds a string and its NUL continuation gives a document two
// entries that differ only past the shorter one's end. On either index
// direction the document surfaces at the element its sort key uses, for a
// sort the index orders in full and for one it orders in groups.
func TestSortGroup_NulContinuationArrays(t *testing.T) {
	values := []string{
		`["ab\u0000","ab"]`, `["ab","ab\u0000c"]`, `["ab\u0000\u0000","ab\u0000"]`, `["a","abc","ab\u0000"]`,
		`"ab"`, `"ab\u0000"`, `"ab\u0000c"`, `"abc"`,
	}
	for _, field := range []string{"s", "-s"} {
		fx := newFixture(t)
		coll, err := fx.CreateCollection(ctx, "nularrays")
		require.NoError(t, err)
		require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{field}}))
		rng := rand.New(rand.NewSource(12))
		var vals []*anyenc.Value
		for i := range 700 {
			vals = append(vals, anyenc.MustParseJson(fmt.Sprintf(`{"id":"d%04d","s":%s,"name":"n%04d"}`,
				i, values[rng.Intn(len(values))], rng.Intn(100000))))
		}
		require.NoError(t, coll.Insert(ctx, vals...))
		// The primary key continues the index's own order in one direction
		// of each scan: no sort in memory.
		exact := [][]any{sortArgs("s", "id"), sortArgs("-s", "-id")}
		if field == "-s" {
			exact = [][]any{sortArgs("-s", "id"), sortArgs("s", "-id")}
		}
		grouped := [][]any{sortArgs("s", "name"), sortArgs("-s", "name"), sortArgs("-s", "-name")}
		for i, sort := range append(exact, grouped...) {
			for _, w := range [][2]uint{{0, 0}, {2, 0}, {40, 0}, {40, 130}} {
				name := fmt.Sprintf("index=%s sort=%v limit=%d offset=%d", field, sort, w[0], w[1])
				mk := func() anystore.Query { return sgWindow(coll.Find(nil).Sort(sort...), w) }
				want := sgFullScan(t, mk, []string{field})
				for _, q := range []anystore.Query{mk(), mk().IndexHint(anystore.IndexHint{IndexName: field, Boost: 1_000_000_000})} {
					ex, err := q.Explain(ctx)
					require.NoError(t, err, name)
					line := iteratorLine(t, ex)
					assert.Equal(t, want, collectIdsString(t, q), "%s: %s", name, line)
				}
				ex, err := mk().IndexHint(anystore.IndexHint{IndexName: field, Boost: 1_000_000_000}).Explain(ctx)
				require.NoError(t, err, name)
				line := iteratorLine(t, ex)
				require.True(t, strings.HasPrefix(line, "IndexScan("+field+")"), "%s: %s", name, line)
				if i < len(exact) {
					require.False(t, sortsInMemory(line), "%s: %s", name, line)
				} else {
					require.True(t, groupWise(line), "%s: %s", name, line)
				}
			}
		}
	}
}

// sgMultiKeyDocs are rows whose tags is missing, a scalar, an empty array or
// an array of a few numbers, strings among them.
func sgMultiKeyDocs(n int) []*anyenc.Value {
	rng := rand.New(rand.NewSource(10))
	vals := make([]*anyenc.Value, n)
	for i := range vals {
		var tags string
		switch {
		case i%97 == 0:
			tags = `,"tags":[]`
		case i%89 == 0:
			tags = "" // field missing
		case i%83 == 0:
			tags = `,"tags":["x",3]`
		case i%4 == 0:
			tags = fmt.Sprintf(`,"tags":%d`, rng.Intn(20))
		default:
			parts := make([]string, 1+rng.Intn(3))
			for j := range parts {
				parts[j] = fmt.Sprint(rng.Intn(20))
			}
			tags = `,"tags":[` + strings.Join(parts, ",") + `]`
		}
		vals[i] = anyenc.MustParseJson(fmt.Sprintf(`{"id":"d%04d","g":%d,"name":"n%04d"%s}`, i, i%7, rng.Intn(100000), tags))
	}
	return vals
}

// Over a multikey index a document's group is its sort key's: the least
// element ascending, the greatest descending. The index provides those
// groups unless a bound can hide that element, and then the sort stays
// whole. Every plan returns what a full scan returns.
func TestSortGroup_MultiKey(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "multikey")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"tags"}}))
	require.NoError(t, coll.Insert(ctx, sgMultiKeyDocs(spRows)...))
	useIndex := anystore.IndexHint{IndexName: "tags", Boost: 1_000_000_000}

	for _, tc := range []struct {
		name    string
		filter  any
		sort    []any
		grouped bool // the index provides the groups
		either  bool // the planner prices an ordered scan against a seek and a whole sort
		picked  bool // and under LIMIT 50 the ordered scan is the plan
	}{
		{name: "unbounded ascending", sort: sortArgs("tags", "name"), grouped: true},
		{name: "unbounded descending", sort: sortArgs("-tags", "name"), grouped: true},
		{name: "unbounded, primary key against the scan", sort: sortArgs("-tags", "id"), grouped: true},
		// An upper bound cannot hide the least element. Its type-bracket
		// edge below is opened on a second candidate, priced against the
		// seek over the filter's own bounds and one sort of its rows.
		{name: "upper bound ascending", filter: `{"tags":{"$lte":12}}`, sort: sortArgs("tags", "name"), either: true, picked: true},
		{name: "lower bound descending", filter: `{"tags":{"$gte":5}}`, sort: sortArgs("-tags", "name"), either: true},
		// A cut on the sort's side can: the document then surfaces at an
		// element that is not its sort key.
		{name: "lower bound ascending", filter: `{"tags":{"$gte":5}}`, sort: sortArgs("tags", "name")},
		{name: "upper bound descending", filter: `{"tags":{"$lte":12}}`, sort: sortArgs("-tags", "name")},
		{name: "point", filter: `{"tags":7}`, sort: sortArgs("tags", "name")},
		{name: "points", filter: `{"tags":{"$in":[3,11,17]}}`, sort: sortArgs("-tags", "name")},
		// Two conjuncts: the one that keeps the order is a candidate of its
		// own, scanned from the open side.
		{name: "range ascending", filter: `{"tags":{"$gte":5,"$lte":12}}`, sort: sortArgs("tags", "name"), either: true, picked: true},
		{name: "range descending", filter: `{"tags":{"$gte":5,"$lte":12}}`, sort: sortArgs("-tags", "name"), either: true},
	} {
		for _, w := range [][2]uint{{0, 0}, {50, 0}, {50, 20}, {300, 0}} {
			name := fmt.Sprintf("%s limit=%d offset=%d", tc.name, w[0], w[1])
			mk := func() anystore.Query { return sgWindow(coll.Find(tc.filter).Sort(tc.sort...), w) }
			want := sgFullScan(t, mk, []string{"tags"})
			for _, q := range []anystore.Query{mk(), mk().IndexHint(useIndex)} {
				ex, err := q.Explain(ctx)
				require.NoError(t, err, name)
				line := iteratorLine(t, ex)
				if w[0] == 50 && w[1] == 0 {
					t.Logf("%s: %s", name, line)
				}
				if !tc.grouped && !tc.either {
					assert.False(t, groupWise(line), "%s: %s", name, line)
				}
				if tc.either {
					// The order-keeping conjunct is a candidate of its own,
					// and the only one that reads the groups.
					assert.Contains(t, ex.Plan, "(tags)[ordered]", name)
					if groupWise(line) {
						assert.Contains(t, chosenCandidate(t, ex), "[ordered]", "%s: %s", name, ex.Plan)
					}
				}
				assert.Equal(t, want, collectIdsString(t, q), "%s: %s", name, line)
			}
			if tc.picked && w == [2]uint{50, 0} {
				ex, err := mk().Explain(ctx)
				require.NoError(t, err, name)
				line := iteratorLine(t, ex)
				assert.True(t, strings.HasPrefix(line, "IndexScan(tags)") && groupWise(line), "%s: %s", name, ex.Plan)
			}
			// The hinted plan of an order-keeping shape reads the index.
			if tc.grouped {
				ex, err := mk().IndexHint(useIndex).Explain(ctx)
				require.NoError(t, err, name)
				line := iteratorLine(t, ex)
				assert.True(t, strings.HasPrefix(line, "IndexScan(tags)") && groupWise(line), "%s: %s", name, line)
			}
		}
	}
}

// A compound index over data that may fan out keeps the first entry it meets
// for a document, which need not be its sort key's: its sort stays whole
// until the index is proven scalar.
func TestSortGroup_MultiKeyCompound(t *testing.T) {
	for _, arrays := range []bool{true, false} {
		fx := newFixture(t)
		coll, err := fx.CreateCollection(ctx, "compound")
		require.NoError(t, err)
		require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"g", "tags"}}))
		vals := sgMultiKeyDocs(spRows)
		if !arrays {
			for i, v := range vals {
				v.Set("tags", (&anyenc.Arena{}).NewNumberInt(i%13))
			}
		}
		require.NoError(t, coll.Insert(ctx, vals...))
		useIndex := anystore.IndexHint{IndexName: "g,tags", Boost: 1_000_000_000}
		for _, tc := range []struct {
			filter any
			sort   []any
		}{
			{sort: sortArgs("g", "name")},
			{sort: sortArgs("-g", "-tags", "name")},
			{filter: `{"g":3}`, sort: sortArgs("tags", "name")},
		} {
			for _, w := range [][2]uint{{0, 0}, {50, 0}} {
				name := fmt.Sprintf("arrays=%v filter=%v sort=%v limit=%d", arrays, tc.filter, tc.sort, w[0])
				mk := func() anystore.Query { return sgWindow(coll.Find(tc.filter).Sort(tc.sort...), w) }
				want := sgReference(t, vals, tc.filter, tc.sort, w)
				assert.Equal(t, want, sgFullScan(t, mk, []string{"g,tags"}), "%s: the full scan", name)
				q := mk().IndexHint(useIndex)
				ex, err := q.Explain(ctx)
				require.NoError(t, err, name)
				line := iteratorLine(t, ex)
				t.Logf("%s: %s", name, line)
				assert.Equal(t, !arrays, groupWise(line), "%s: %s", name, line)
				if arrays && tc.filter == nil {
					// No order and no bounds: the index is no candidate, and
					// the hint has nothing to pick.
					assert.True(t, strings.HasPrefix(line, "FullScan"), "%s: %s", name, line)
				}
				assert.Equal(t, want, collectIdsString(t, q), name)
				assert.Equal(t, want, collectIdsString(t, mk()), "%s: the planner's own plan", name)
			}
		}
	}
}

// A sparse index holds no entry for a document without the field: it orders
// a sort only for a filter that guarantees the field, and over scalar data.
func TestSortGroup_Sparse(t *testing.T) {
	const n = 2000
	coll, indexes := sgCollection(t, n, 5, func(i int) string {
		if i%3 == 0 {
			return ""
		}
		return fmt.Sprintf(`,"s":%d`, i/7)
	}, anystore.IndexInfo{Fields: []string{"s"}, Sparse: true})

	present := func() anystore.Query { return coll.Find(`{"s":{"$exists":true}}`).Sort("s", "name").Limit(40) }
	ex, err := present().Explain(ctx)
	require.NoError(t, err)
	line := iteratorLine(t, ex)
	t.Logf("guaranteed: %s", line)
	assert.True(t, strings.HasPrefix(line, "IndexScan(s)") && groupWise(line), line)
	assert.Equal(t, sgFullScan(t, present, indexes), collectIdsString(t, present()))

	// Without the guarantee the index would drop the documents that lack s.
	all := func() anystore.Query { return coll.Find(nil).Sort("s", "name").Limit(40) }
	ex, err = all().IndexHint(anystore.IndexHint{IndexName: "s", Boost: 1_000_000_000}).Explain(ctx)
	require.NoError(t, err)
	assert.True(t, strings.HasPrefix(iteratorLine(t, ex), "FullScan"), ex.Plan)

	// One array, and a document can surface at an element that is not its
	// sort key: the sort stays whole.
	require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":"array","s":[900,1],"name":"n"}`)))
	hinted := present().IndexHint(anystore.IndexHint{IndexName: "s", Boost: 1_000_000_000})
	ex, err = hinted.Explain(ctx)
	require.NoError(t, err)
	t.Logf("fan-out: %s", iteratorLine(t, ex))
	assert.True(t, strings.HasPrefix(iteratorLine(t, ex), "IndexScan(s)"), ex.Plan)
	assert.False(t, groupWise(iteratorLine(t, ex)), ex.Plan)
	assert.Equal(t, sgFullScan(t, present, indexes), collectIdsString(t, hinted))
}

// A $text query probes along the index that orders the leading sort fields
// and sorts its matches group by group.
func TestSortGroup_Text(t *testing.T) {
	docs := spDocs()
	fx := newFixture(t)
	coll := spCollection(t, fx, "text", docs,
		anystore.IndexInfo{Kind: anystore.IndexKindFulltext, Fields: []string{"text"}},
		anystore.IndexInfo{Fields: []string{"a"}},
	)
	for _, tc := range []sgCase{
		{filter: `{"$text":{"$search":"alpha"}}`, sort: sortArgs("a", "name"), index: "a",
			keep:  func(d spDoc) bool { return d.text == "alpha" },
			order: func(x, y spDoc) int { return cmp.Or(cmp.Compare(x.a, y.a), cmp.Compare(x.name, y.name)) }},
		{filter: `{"$text":{"$search":"alpha"},"a":{"$gt":30}}`, sort: sortArgs("-a", "name"), index: "a",
			keep:  func(d spDoc) bool { return d.text == "alpha" && d.a > 30 },
			order: func(x, y spDoc) int { return cmp.Or(cmp.Compare(y.a, x.a), cmp.Compare(x.name, y.name)) }},
	} {
		tc.windows = [][2]uint{{7, 0}, {5, 0}, {10, 3}}
		sgCheck(t, coll, docs, tc)
	}
}

// An aggregation's pushed $sort reads the index's groups, with or without a
// pushed $limit and $match.
func TestSortGroup_Aggregate(t *testing.T) {
	docs := spDocs()
	fx := newFixture(t)
	coll := spCollection(t, fx, "agg", docs, anystore.IndexInfo{Fields: []string{"a"}})
	for _, tc := range []struct {
		pipeline string
		keep     func(spDoc) bool
		limit    uint
	}{
		{pipeline: `[{"$sort":{"a":-1,"name":1}},{"$limit":10}]`, limit: 10},
		{pipeline: `[{"$match":{"a":{"$lt":50}}},{"$sort":{"a":-1,"name":1}},{"$skip":0},{"$limit":12}]`,
			keep: func(d spDoc) bool { return d.a < 50 }, limit: 12},
		{pipeline: `[{"$sort":{"a":-1,"name":1}}]`},
	} {
		agg := coll.Aggregate(tc.pipeline)
		ex, err := agg.Explain(ctx)
		require.NoError(t, err, tc.pipeline)
		line := iteratorLine(t, ex)
		t.Logf("%s: %s", tc.pipeline, line)
		assert.Contains(t, line, "IndexScan(a)", tc.pipeline)
		assert.True(t, groupWise(line), "%s: %s", tc.pipeline, line)

		iter, err := agg.Iter(ctx)
		require.NoError(t, err)
		var got []string
		for iter.Next() {
			d, err := iter.Doc()
			require.NoError(t, err)
			got = append(got, d.Value().GetString("id"))
		}
		require.NoError(t, iter.Err())
		require.NoError(t, iter.Close())
		want := sgWant(docs, tc.keep, func(x, y spDoc) int {
			return cmp.Or(cmp.Compare(y.a, x.a), cmp.Compare(x.name, y.name))
		}, tc.limit, 0)
		assert.Equal(t, want, got, tc.pipeline)
	}
}

// A bounded write selects its window through the same plan as the read.
func TestSortGroup_BoundedWrites(t *testing.T) {
	docs := spDocs()
	fx := newFixture(t)
	coll := spCollection(t, fx, "writes", docs, anystore.IndexInfo{Fields: []string{"a"}})
	order := func(x, y spDoc) int { return cmp.Or(cmp.Compare(y.a, x.a), cmp.Compare(x.name, y.name)) }

	res, err := coll.Find(nil).Sort("-a", "name").Limit(7).Offset(3).Update(ctx, `{"$set":{"hit":true}}`)
	require.NoError(t, err)
	require.Equal(t, 7, res.Modified)
	hit := collectIdsString(t, coll.Find(`{"hit":true}`))
	want := sgWant(docs, nil, order, 7, 3)
	slices.Sort(hit)
	slices.Sort(want)
	assert.Equal(t, want, hit)

	res, err = coll.Find(nil).Sort("-a", "name").Limit(7).Delete(ctx)
	require.NoError(t, err)
	require.Equal(t, 7, res.Modified)
	gone := sgWant(docs, nil, order, 7, 0)
	left := collectIdsString(t, coll.Find(nil).Sort("-a", "name").Limit(3))
	assert.Equal(t, sgWant(docs, func(d spDoc) bool { return !slices.Contains(gone, d.id) }, order, 3, 0), left)
}

// modSort orders by a modulo 10: it names a as its field, as a custom
// sorter does, but its key is its own.
type modSort struct{}

func (modSort) Fields() []query.SortField {
	return []query.SortField{{Field: "a", Path: []string{"a"}}}
}

func (modSort) AppendKey(k anyenc.Tuple, v *anyenc.Value) anyenc.Tuple {
	return anyenc.AppendAnyValue(k, v.GetInt("a")%10)
}

// rawSort orders by k as eight raw bytes: a key that starts with no type
// tag, as a custom sorter is free to build.
type rawSort struct{ invert bool }

func (rawSort) Fields() []query.SortField {
	return []query.SortField{{Field: "k", Path: []string{"k"}}}
}

func (s rawSort) AppendKey(k anyenc.Tuple, v *anyenc.Value) anyenc.Tuple {
	n := uint64(v.GetInt("k"))
	if s.invert {
		n = ^n
	}
	return binary.BigEndian.AppendUint64(k, n)
}

// A custom sorter's key is its own: a sort that holds one is sorted whole,
// wherever the sorter stands, and its rows come in the sorter's order.
func TestSortGroup_CustomSorter(t *testing.T) {
	docs := spDocs()
	fx := newFixture(t)
	coll := spCollection(t, fx, "custom", docs, anystore.IndexInfo{Fields: []string{"a"}}, anystore.IndexInfo{Fields: []string{"b"}})
	name := query.MustParseSort("name")

	for _, limit := range []uint{0, 9} {
		q := sgWindow(coll.Find(nil).Sort(modSort{}, name), [2]uint{limit, 0})
		ex, err := q.Explain(ctx)
		require.NoError(t, err)
		line := iteratorLine(t, ex)
		t.Logf("custom first, limit=%d: %s", limit, line)
		assert.False(t, groupWise(line), line)
		assert.Equal(t, sgWant(docs, nil, func(x, y spDoc) int {
			return cmp.Or(cmp.Compare(x.a%10, y.a%10), cmp.Compare(x.name, y.name))
		}, limit, 0), collectIdsString(t, q))

		q = sgWindow(coll.Find(nil).Sort("b", modSort{}, name), [2]uint{limit, 0}).
			IndexHint(anystore.IndexHint{IndexName: "b", Boost: 1_000_000_000})
		ex, err = q.Explain(ctx)
		require.NoError(t, err)
		line = iteratorLine(t, ex)
		t.Logf("custom second, limit=%d: %s", limit, line)
		assert.False(t, groupWise(line), line)
		assert.Equal(t, sgWant(docs, nil, func(x, y spDoc) int {
			return cmp.Or(cmp.Compare(x.b, y.b), cmp.Compare(x.a%10, y.a%10), cmp.Compare(x.name, y.name))
		}, limit, 0), collectIdsString(t, q))
	}
}

// A custom key that starts with the byte a NUL-continued string goes on
// with compares against that string's tail in one sort of whole keys.
// Sorted in groups by the string its rows would come out in another order,
// so the sort stays whole and every plan agrees.
func TestSortGroup_CustomSorterRawKey(t *testing.T) {
	for _, tc := range []struct {
		first  string
		custom rawSort
		want   []string
	}{
		// The order of whole keys; groups of s would yield each pair the
		// other way round.
		{"-s", rawSort{}, []string{"A", "B"}},
		{"s", rawSort{invert: true}, []string{"B", "A"}},
	} {
		fx := newFixture(t)
		coll, err := fx.CreateCollection(ctx, "rawkey")
		require.NoError(t, err)
		require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"s"}}))
		require.NoError(t, coll.Insert(ctx,
			anyenc.MustParseJson(`{"id":"A","s":"ab","k":1}`),
			anyenc.MustParseJson(`{"id":"B","s":"ab\u0000\u0001","k":1}`)))
		mk := func() anystore.Query { return coll.Find(nil).Sort(tc.first, tc.custom) }
		q := mk().IndexHint(anystore.IndexHint{IndexName: "s", Boost: 1_000_000_000})
		ex, err := q.Explain(ctx)
		require.NoError(t, err)
		assert.False(t, groupWise(iteratorLine(t, ex)), ex.Plan)
		assert.Equal(t, tc.want, collectIdsString(t, q), "sort=(%s, raw)", tc.first)
	}
}

// A sort list nested in another is one list of fields.
func TestSortGroup_NestedSorts(t *testing.T) {
	docs := spDocs()
	fx := newFixture(t)
	coll := spCollection(t, fx, "nested", docs, anystore.IndexInfo{Fields: []string{"a", "b"}})
	nested := query.Sorts{query.Sorts{query.MustParseSort("a"), query.MustParseSort("-b")}, query.MustParseSort("name")}
	for _, w := range sgWindows {
		q := sgWindow(coll.Find(nil).Sort(nested), w)
		ex, err := q.Explain(ctx)
		require.NoError(t, err)
		line := iteratorLine(t, ex)
		assert.True(t, strings.HasPrefix(line, "IndexScan(a,b)") && groupWise(line), line)
		assert.Equal(t, sgWant(docs, nil, func(x, y spDoc) int {
			return cmp.Or(cmp.Compare(x.a, y.a), cmp.Compare(y.b, x.b), cmp.Compare(x.name, y.name))
		}, w[0], w[1]), collectIdsString(t, q), "limit=%d offset=%d", w[0], w[1])
	}
}

// A group-wise sort holds one group and the first row of the next, and reads
// the rest from its cursor: a write through the same transaction is seen
// from the rows after those on, and a document of the held rows deleted
// since fails its Doc.
func TestSortGroup_WriteWhileIterating(t *testing.T) {
	const n, ties = 400, 5
	fx := newFixture(t)
	coll, _ := sgCollectionIn(t, fx, n, ties, nil, anystore.IndexInfo{Fields: []string{"m"}})
	group := func(m int, sort string) []string {
		t.Helper()
		ids := collectIdsString(t, coll.Find(fmt.Sprintf(`{"m":%d}`, m)).Sort(sort))
		require.Len(t, ids, ties)
		return ids
	}
	// The row of group 0 yielded last. Of group 1, the row the index yields
	// first, read ahead when group 0 ends, and another one, still unread
	// then. One row of a group far ahead.
	held := group(0, "-name")[0]
	ahead, unread := group(1, "id")[0], group(1, "id")[1]
	far := group(40, "name")[0]

	tx, err := fx.WriteTx(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	it, err := coll.Find(nil).Sort("m", "name").Iter(tx.Context())
	require.NoError(t, err)
	defer it.Close()
	require.Contains(t, fmt.Sprint(it), "Sort(group)")

	require.True(t, it.Next())
	first, err := it.Doc()
	require.NoError(t, err)
	require.Equal(t, 0, first.Value().GetInt("m"))

	for _, id := range []string{held, ahead, unread, far} {
		require.NoError(t, coll.DeleteId(tx.Context(), id))
	}
	require.NoError(t, coll.Insert(tx.Context(),
		anyenc.MustParseJson(`{"id":"new-held","m":0,"name":"zz"}`),
		anyenc.MustParseJson(`{"id":"new-far","m":41,"name":"zz"}`)))

	var got []string
	var notFound []int
	for row := 2; it.Next(); row++ {
		d, err := it.Doc()
		if err != nil {
			require.ErrorIs(t, err, anystore.ErrDocNotFound)
			notFound = append(notFound, row)
			continue
		}
		got = append(got, d.Value().GetString("id"))
	}
	require.NoError(t, it.Err())
	// The held rows deleted since: the last of group 0, and the row read
	// ahead, somewhere among the four rows group 1 still yields.
	require.Len(t, notFound, 2)
	assert.Equal(t, ties, notFound[0])
	assert.True(t, notFound[1] > ties && notFound[1] < 2*ties, "row %d", notFound[1])
	assert.NotContains(t, got, unread, "deleted before the scan reached it")
	assert.NotContains(t, got, far)
	assert.NotContains(t, got, "new-held", "inserted into a group already collected")
	assert.Contains(t, got, "new-far", "inserted ahead of the scan")
	// Every row but the first, the two not found and the two never reached,
	// and the one inserted ahead.
	assert.Len(t, got, n-1-2-2+1)
}

// On a multikey index the entries behind a group may all be other elements
// of documents already read. The scan ends at the first of them: a group
// ends where the index key's leading fields change, whichever document the
// entry belongs to.
func TestSortGroup_MultiKeyStopsAtTheGroup(t *testing.T) {
	const arrays, elements, scalars = 20, 200, 3000
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "stop")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"tags"}}))
	var vals []*anyenc.Value
	for i := range arrays {
		// The least element is 0; the others lie between 0 and every other
		// document's tags, and above every one of them read backwards.
		var tags strings.Builder
		tags.WriteString("0")
		for e := range elements {
			fmt.Fprintf(&tags, ",0.%03d%03d", i+1, e+1)
		}
		vals = append(vals, anyenc.MustParseJson(fmt.Sprintf(`{"id":"a%04d","name":"n%04d","tags":[%s]}`, i, (i*7)%arrays, tags.String())))
	}
	for i := range scalars {
		vals = append(vals, anyenc.MustParseJson(fmt.Sprintf(`{"id":"s%04d","name":"n%04d","tags":%d}`, i, (i*7)%scalars, 1+i/3)))
	}
	require.NoError(t, coll.Insert(ctx, vals...))
	qplannerEnableCounters(t)
	useIndex := anystore.IndexHint{IndexName: "tags", Boost: 1_000_000_000}
	for _, tc := range []struct {
		limit uint
		bound uint64
	}{
		{limit: 5, bound: arrays},      // the group of 0
		{limit: arrays, bound: arrays}, // filled by its last row
		// One row more: the next group lies behind every other element.
		{limit: arrays + 1, bound: arrays*(1+elements) + 3},
	} {
		name := fmt.Sprintf("limit=%d", tc.limit)
		mk := func() anystore.Query { return coll.Find(nil).Sort("tags", "name").Limit(tc.limit) }
		ex, err := mk().IndexHint(useIndex).Explain(ctx)
		require.NoError(t, err, name)
		line := iteratorLine(t, ex)
		require.True(t, strings.HasPrefix(line, "IndexScan(tags)") && groupWise(line), "%s: %s", name, line)
		pipeperf.Reset()
		got := collectIdsString(t, mk().IndexHint(useIndex))
		fetched := qplannerSnapshot().Planner.FetchYields
		assert.Equal(t, tc.bound, fetched, name)
		assert.Equal(t, sgFullScan(t, mk, []string{"tags"}), got, name)
	}
	// Read backwards, the scan meets the arrays' whole-array entries first,
	// which are no document's sort key, then the group of the greatest tag.
	mk := func() anystore.Query { return coll.Find(nil).Sort("-tags", "name").Limit(2) }
	pipeperf.Reset()
	got := collectIdsString(t, mk().IndexHint(useIndex))
	assert.Equal(t, uint64(arrays+3), qplannerSnapshot().Planner.FetchYields)
	assert.Equal(t, sgFullScan(t, mk, []string{"tags"}), got)
}

// Over array data an index orders a bounded sort field only from an opened
// edge, a scan that starts at the index's end. Few documents hold tags, so
// that scan would cross every document without it: the plan stays the seek
// over the filter's own bounds and one sort of its rows.
func TestSortGroup_MultiKeyKeepsSeek(t *testing.T) {
	const n = 4000
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "seek")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"tags"}}))
	var vals []*anyenc.Value
	holding := 0
	for i := range n {
		tags := "" // missing: a null entry below every number
		if i%20 == 0 {
			tags = fmt.Sprintf(`,"tags":[%d,%d]`, i%7, 10+i%3)
			holding++
		}
		vals = append(vals, anyenc.MustParseJson(fmt.Sprintf(`{"id":"d%04d","name":"n%04d"%s}`, i, (i*7)%n, tags)))
	}
	require.NoError(t, coll.Insert(ctx, vals...))
	qplannerEnableCounters(t)
	for _, tc := range []struct {
		filter string
		sort   []any
	}{
		{`{"tags":{"$lt":5}}`, sortArgs("tags", "name")},
		{`{"tags":{"$gt":3}}`, sortArgs("-tags", "name")},
	} {
		for _, limit := range []uint{0, 20} {
			name := fmt.Sprintf("filter=%s sort=%v limit=%d", tc.filter, tc.sort, limit)
			mk := func() anystore.Query { return sgWindow(coll.Find(tc.filter).Sort(tc.sort...), [2]uint{limit, 0}) }
			ex, err := mk().Explain(ctx)
			require.NoError(t, err, name)
			line := iteratorLine(t, ex)
			t.Logf("%s: %s", name, line)
			assert.True(t, strings.HasPrefix(line, "IndexScan(tags)"), "%s: %s", name, line)
			pipeperf.Reset()
			got := collectIdsString(t, mk())
			fetched := qplannerSnapshot().Planner.FetchYields
			assert.LessOrEqual(t, fetched, uint64(2*holding), "%s: fetched %d rows", name, fetched)
			assert.Equal(t, sgFullScan(t, mk, []string{"tags"}), got, name)
		}
	}
}

// A $text probe along an index ends its scan with the group that fills the
// limit, as the ordinary chains do: the entries behind that group are not
// probed.
func TestSortGroup_TextStopsAtTheGroup(t *testing.T) {
	const n, matches = 4000, 100
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "textstop")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx,
		anystore.IndexInfo{Kind: anystore.IndexKindFulltext, Fields: []string{"body"}},
		anystore.IndexInfo{Fields: []string{"g"}}))
	var vals []*anyenc.Value
	for i := range n {
		// Every match lies in the first group of g; no document behind it
		// matches.
		g, body := 0, "alpha"
		if i >= matches {
			g, body = i, "beta"
		}
		vals = append(vals, anyenc.MustParseJson(fmt.Sprintf(`{"id":"d%05d","g":%d,"k":%d,"body":%q}`, i, g, n-i, body)))
	}
	require.NoError(t, coll.Insert(ctx, vals...))
	qplannerEnableCounters(t)
	mk := func() anystore.Query { return coll.Find(`{"$text":{"$search":"alpha"}}`).Sort("g", "k").Limit(1) }
	probe := func() anystore.Query {
		return mk().IndexHint(anystore.IndexHint{IndexName: "g", Boost: 1_000_000_000})
	}
	ex, err := probe().Explain(ctx)
	require.NoError(t, err)
	line := iteratorLine(t, ex)
	require.True(t, strings.HasPrefix(line, "IndexScan(g) -> FtsProbe") && groupWise(line), ex.Plan)
	pipeperf.Reset()
	got := collectIdsString(t, probe())
	// The group's entries, the entry that ends it, and what the plan reads.
	assert.LessOrEqual(t, qplannerSnapshot().Planner.IndexYields, uint64(matches+8))
	driver := mk().IndexHint(anystore.IndexHint{IndexName: "g", Boost: -1_000_000_000})
	ex, err = driver.Explain(ctx)
	require.NoError(t, err)
	require.True(t, strings.HasPrefix(iteratorLine(t, ex), "FtsSearch"), ex.Plan)
	assert.Equal(t, collectIdsString(t, driver), got)
}

// A sort field reads the document along its path. One named like an indexed
// field that reads another key is not that index's: the literal key "a.b" is
// not the b of a.
func TestSortGroup_SortPathIsNotTheIndexPath(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "path")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"a.b"}}))
	require.NoError(t, coll.Insert(ctx,
		anyenc.MustParseJson(`{"id":"A","a":{"b":1},"a.b":9,"name":"x"}`),
		anyenc.MustParseJson(`{"id":"Z","a":{"b":2},"a.b":0,"name":"y"}`)))
	literal := func() query.Sort { return &query.SortField{Field: "a.b", Path: []string{"a.b"}} }
	useIndex := anystore.IndexHint{IndexName: "a.b", Boost: 1_000_000_000}
	for name, q := range map[string]anystore.Query{
		"exact":   coll.Find(nil).Sort(literal()).Limit(1).IndexHint(useIndex),
		"partial": coll.Find(nil).Sort(literal(), "name").Limit(1).IndexHint(useIndex),
	} {
		ex, err := q.Explain(ctx)
		require.NoError(t, err, name)
		assert.True(t, strings.HasPrefix(iteratorLine(t, ex), "FullScan"), "%s: %s", name, ex.Plan)
		assert.Equal(t, []string{"Z"}, collectIdsString(t, q), name)
	}
	// The nested path is the index's.
	for name, q := range map[string]anystore.Query{
		"exact":   coll.Find(nil).Sort("a.b").Limit(1).IndexHint(useIndex),
		"partial": coll.Find(nil).Sort("a.b", "name").Limit(1).IndexHint(useIndex),
	} {
		ex, err := q.Explain(ctx)
		require.NoError(t, err, name)
		assert.True(t, strings.HasPrefix(iteratorLine(t, ex), "IndexScan(a.b)"), "%s: %s", name, ex.Plan)
		assert.Equal(t, []string{"A"}, collectIdsString(t, q), name)
	}
}

// A document with a long array fills the scan's first entries with one row:
// the limit's second row lies behind them, in the group most documents
// share, and the full scan stays the plan. One row is the array's first
// element.
func TestSortGroup_MultiKeyLongArrayFirst(t *testing.T) {
	const elements, scalars = 1000, 3000
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "fanout")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"g"}}))
	var tags strings.Builder
	for e := range elements {
		if e > 0 {
			tags.WriteByte(',')
		}
		fmt.Fprintf(&tags, "%d", e)
	}
	vals := []*anyenc.Value{anyenc.MustParseJson(fmt.Sprintf(`{"id":"arr","g":[%s],"k":0}`, tags.String()))}
	for i := range scalars {
		vals = append(vals, anyenc.MustParseJson(fmt.Sprintf(`{"id":"d%05d","g":%d,"k":%d}`, i, 2*elements, scalars-i)))
	}
	require.NoError(t, coll.Insert(ctx, vals...))
	qplannerEnableCounters(t)

	two := func() anystore.Query { return coll.Find(nil).Sort("g", "k").Limit(2) }
	ex, err := two().Explain(ctx)
	require.NoError(t, err)
	assert.True(t, strings.HasPrefix(iteratorLine(t, ex), "FullScan"), ex.Plan)
	assert.Equal(t, []string{"arr", fmt.Sprintf("d%05d", scalars-1)}, collectIdsString(t, two()))

	one := func() anystore.Query { return coll.Find(nil).Sort("g", "k").Limit(1) }
	ex, err = one().Explain(ctx)
	require.NoError(t, err)
	line := iteratorLine(t, ex)
	require.True(t, strings.HasPrefix(line, "IndexScan(g)") && groupWise(line), ex.Plan)
	pipeperf.Reset()
	assert.Equal(t, []string{"arr"}, collectIdsString(t, one()))
	assert.LessOrEqual(t, qplannerSnapshot().Planner.FetchYields, uint64(2))
}

// Keys a few to a leaf: the plan reads a bounded part of the index for a
// limit, and prices the rest of it from the statistics, not as the whole
// collection.
func TestSortGroup_LongKeys(t *testing.T) {
	const n = 4000
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "longkeys")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"g"}}))
	pad := strings.Repeat("p", 990)
	for start := 0; start < n; start += 500 {
		var vals []*anyenc.Value
		for i := start; i < start+500; i++ {
			vals = append(vals, anyenc.MustParseJson(fmt.Sprintf(`{"id":"d%05d","g":"%06d%s","k":%d}`, i, i, pad, n-i)))
		}
		require.NoError(t, coll.Insert(ctx, vals...))
	}
	qplannerEnableCounters(t)
	for _, limit := range []uint{10, 300, 900} {
		mk := func() anystore.Query { return coll.Find(nil).Sort("g", "k").Limit(limit) }
		ex, err := mk().Explain(ctx)
		require.NoError(t, err)
		line := iteratorLine(t, ex)
		require.True(t, strings.HasPrefix(line, "IndexScan(g)") && groupWise(line), "limit=%d: %s", limit, ex.Plan)
		pipeperf.Reset()
		got := collectIdsString(t, mk())
		assert.LessOrEqual(t, qplannerSnapshot().Planner.FetchYields, uint64(limit), "limit=%d", limit)
		assert.Equal(t, sgFullScan(t, mk, []string{"g"}), got, "limit=%d", limit)
	}
}

// Keys longer than a leaf: the plan reads what their leaves hold of them,
// none of their overflow pages, and finds the limit's group by the leading
// field.
func TestSortGroup_LongKeysNotRead(t *testing.T) {
	const size, n, ties = 256 << 10, 24, 4
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "blobkeys")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"g", "blob"}}))
	blob := strings.Repeat("x", size)
	for i := range n {
		require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(fmt.Sprintf(`{"id":"d%02d","g":%d,"blob":"%s%02d","k":%d}`, i, i/ties, blob, i, n-i))))
	}
	qplannerEnableCounters(t)
	mk := func() anystore.Query { return coll.Find(nil).Sort("g", "k").Limit(1) }
	ex, err := mk().Explain(ctx)
	require.NoError(t, err)
	line := iteratorLine(t, ex)
	require.True(t, strings.HasPrefix(line, "IndexScan(g,blob)") && groupWise(line), ex.Plan)
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	for range 8 {
		_, err := mk().Explain(ctx)
		require.NoError(t, err)
	}
	runtime.ReadMemStats(&after)
	assert.Less(t, (after.TotalAlloc-before.TotalAlloc)/8, uint64(size/4), "an Explain reads no key past its leaf")
	pipeperf.Reset()
	assert.Equal(t, []string{fmt.Sprintf("d%02d", ties-1)}, collectIdsString(t, mk()))
	assert.LessOrEqual(t, qplannerSnapshot().Planner.FetchYields, uint64(ties))
}

// Two values in one bucket of the sketch, a rare one before the one most
// documents hold: the statistics show one group, the index tree two, and
// the limit's row is the rare one's.
func TestSortGroup_ValuesInOneBucket(t *testing.T) {
	const heavy = 3999
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "bucket")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"g"}}))
	vals := []*anyenc.Value{anyenc.MustParseJson(`{"id":"one","g":"g010","k":0}`)}
	for i := range heavy {
		vals = append(vals, anyenc.MustParseJson(fmt.Sprintf(`{"id":"d%05d","g":"g026","k":%d}`, i, heavy-i)))
	}
	require.NoError(t, coll.Insert(ctx, vals...))
	qplannerEnableCounters(t)
	mk := func() anystore.Query { return coll.Find(nil).Sort("g", "k").Limit(1) }
	ex, err := mk().Explain(ctx)
	require.NoError(t, err)
	line := iteratorLine(t, ex)
	require.True(t, strings.HasPrefix(line, "IndexScan(g)") && groupWise(line), ex.Plan)
	pipeperf.Reset()
	assert.Equal(t, []string{"one"}, collectIdsString(t, mk()))
	assert.LessOrEqual(t, qplannerSnapshot().Planner.FetchYields, uint64(1))
	// The second row is the heavy value's: its whole group is read, and the
	// full scan is the plan.
	two := coll.Find(nil).Sort("g", "k").Limit(2)
	ex, err = two.Explain(ctx)
	require.NoError(t, err)
	assert.True(t, strings.HasPrefix(iteratorLine(t, ex), "FullScan"), ex.Plan)
}

// Point bounds on a field behind the grouping one cut one group into pieces.
// A limit that runs through the first piece into the second sorts both as
// that one group, and is priced so.
func TestSortGroup_GroupAcrossPointBounds(t *testing.T) {
	const first = 999
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "pieces")
	require.NoError(t, err)
	// The index on b rates the $in: nearly every document matches.
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"b"}}, anystore.IndexInfo{Fields: []string{"g", "b"}}))
	var vals []*anyenc.Value
	for i := range first {
		vals = append(vals, anyenc.MustParseJson(fmt.Sprintf(`{"id":"d%04d","g":0,"b":1,"k":%d}`, i, first-i)))
	}
	vals = append(vals, anyenc.MustParseJson(`{"id":"e0","g":0,"b":2,"k":-1}`), anyenc.MustParseJson(`{"id":"e1","g":1,"b":1,"k":-2}`))
	require.NoError(t, coll.Insert(ctx, vals...))
	mk := func() anystore.Query {
		return coll.Find(`{"g":0,"b":{"$in":[1,2]}}`).Sort("g", "k").Limit(first + 1)
	}
	seek := mk().IndexHint(anystore.IndexHint{IndexName: "g,b", Boost: 1_000_000_000})
	ex, err := seek.Explain(ctx)
	require.NoError(t, err)
	line := iteratorLine(t, ex)
	require.True(t, strings.HasPrefix(line, "IndexScan(g,b)") && groupWise(line), ex.Plan)
	// One group of every row the bounds hold: its sort is the whole sort.
	assert.NotContains(t, ex.Plan, "sort=1.0", ex.Plan)
	want := sgFullScan(t, mk, []string{"g,b", "b"})
	require.Len(t, want, first+1)
	assert.Equal(t, "e0", want[0])
	assert.Equal(t, want, collectIdsString(t, seek))
}

// estRows reads the row estimates of the Explain candidates whose line
// holds name.
func estRows(t testing.TB, ex anystore.Explain, name string) (out []float64) {
	t.Helper()
	for line := range strings.SplitSeq(ex.Plan, "\n") {
		if _, rest, ok := strings.Cut(line, "est_rows="); ok && strings.Contains(line, name) {
			var n float64
			_, err := fmt.Sscanf(rest, "%f", &n)
			require.NoError(t, err, line)
			out = append(out, n)
		}
	}
	return out
}

// Under a filter on the sort's field an ordered second candidate first reads
// the entries below the filter's range, the documents that lack the field:
// none of them is a row. The limit's row is the first behind them, and its
// group is read whole, however long that stretch was rated.
func TestSortGroup_OrderedLeadIn(t *testing.T) {
	for _, tc := range []struct{ missing, zeros int }{
		{200, 5000}, {1000, 5000}, {200, 100},
		// A stretch longer than the plan reads of it.
		{3000, 3000},
	} {
		name := fmt.Sprintf("missing=%d zeros=%d", tc.missing, tc.zeros)
		fx := newFixture(t)
		coll, err := fx.CreateCollection(ctx, "leadin")
		require.NoError(t, err)
		require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"g"}}))
		// One array makes the index multikey: the order-keeping conjunct is
		// then a candidate of its own.
		vals := []*anyenc.Value{anyenc.MustParseJson(`{"id":"arr","g":[5,6,7],"k":1}`)}
		for i := range tc.missing {
			vals = append(vals, anyenc.MustParseJson(fmt.Sprintf(`{"id":"m%05d","k":%d}`, i, i)))
		}
		for i := range tc.zeros {
			vals = append(vals, anyenc.MustParseJson(fmt.Sprintf(`{"id":"z%05d","g":0,"k":%d}`, i, i)))
		}
		for i := range 2000 {
			vals = append(vals, anyenc.MustParseJson(fmt.Sprintf(`{"id":"s%05d","g":%d,"k":%d}`, i, 1+i/2, i)))
		}
		for start := 0; start < len(vals); start += 1000 {
			require.NoError(t, coll.Insert(ctx, vals[start:min(start+1000, len(vals))]...))
		}
		mk := func() anystore.Query { return coll.Find(`{"g":{"$lt":1000}}`).Sort("g", "k").Limit(1) }
		ex, err := mk().Explain(ctx)
		require.NoError(t, err, name)
		ordered := estRows(t, ex, "(g)[ordered]")
		require.NotEmpty(t, ordered, "%s: %s", name, ex.Plan)
		for _, est := range ordered {
			assert.GreaterOrEqual(t, est, 0.9*float64(tc.missing+tc.zeros), "%s: %s", name, ex.Plan)
		}
		assert.Equal(t, []string{"z00000"}, collectIdsString(t, mk()), name)
	}
}

// The stretch's first key is longer than the plan reads: its entry, alone in
// its group, is no row either, and the stretch behind it is priced as rated.
func TestSortGroup_OrderedLeadInLongFirstKey(t *testing.T) {
	const below = 3000
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "leadinlong")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"g"}}))
	vals := []*anyenc.Value{
		anyenc.MustParseJson(`{"id":"arr","g":[900001,900003],"k":1}`),
		// The one document without the field: the scan's first entry.
		anyenc.MustParseJson(fmt.Sprintf(`{"id":"a%s","k":-1}`, strings.Repeat("x", 6000))),
	}
	for i := range below {
		vals = append(vals, anyenc.MustParseJson(fmt.Sprintf(`{"id":"b%05d","g":%d,"k":%d}`, i, i-below, i)))
	}
	for i := range 2000 {
		vals = append(vals, anyenc.MustParseJson(fmt.Sprintf(`{"id":"s%05d","g":%d,"k":%d}`, i, i/2, 2000-i)))
	}
	for start := 0; start < len(vals); start += 1000 {
		require.NoError(t, coll.Insert(ctx, vals[start:min(start+1000, len(vals))]...))
	}
	mk := func() anystore.Query { return coll.Find(`{"g":{"$gte":0,"$lt":800000}}`).Sort("g", "k").Limit(1) }
	ex, err := mk().Explain(ctx)
	require.NoError(t, err)
	ordered := estRows(t, ex, "(g)[ordered]")
	require.NotEmpty(t, ordered, ex.Plan)
	for _, est := range ordered {
		assert.GreaterOrEqual(t, est, 0.8*below, ex.Plan)
	}
	assert.Equal(t, []string{"s00001"}, collectIdsString(t, mk()))
}

// Documents with long arrays surface at the scan's entry, one row each, and
// then fill it with their other elements: a limit they do not meet lies
// behind all of those, and the full scan stays the plan. A limit they meet
// reads a few entries.
func TestSortGroup_MultiKeyRowsStopComing(t *testing.T) {
	const arrays, elements, heavy = 30, 300, 3000
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "rate")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"g"}}))
	var vals []*anyenc.Value
	for i := range arrays {
		var tags strings.Builder
		for e := range elements {
			if e > 0 {
				tags.WriteByte(',')
			}
			fmt.Fprintf(&tags, "%d", 5000+e*13+i)
		}
		vals = append(vals, anyenc.MustParseJson(fmt.Sprintf(`{"id":"a%02d","g":[%s],"k":%d}`, i, tags.String(), i)))
	}
	for i := range heavy {
		vals = append(vals, anyenc.MustParseJson(fmt.Sprintf(`{"id":"h%04d","g":5,"k":%d}`, i, i)))
	}
	for i := range 300 {
		vals = append(vals, anyenc.MustParseJson(fmt.Sprintf(`{"id":"s%04d","g":%d,"k":%d}`, i, 6+i, i)))
	}
	for start := 0; start < len(vals); start += 500 {
		require.NoError(t, coll.Insert(ctx, vals[start:min(start+500, len(vals))]...))
	}
	qplannerEnableCounters(t)

	past := func() anystore.Query { return coll.Find(nil).Sort("-g", "k").Limit(arrays + 20) }
	ex, err := past().Explain(ctx)
	require.NoError(t, err)
	assert.True(t, strings.HasPrefix(iteratorLine(t, ex), "FullScan"), ex.Plan)

	met := func() anystore.Query { return coll.Find(nil).Sort("-g", "k").Limit(arrays - 10) }
	ex, err = met().Explain(ctx)
	require.NoError(t, err)
	line := iteratorLine(t, ex)
	require.True(t, strings.HasPrefix(line, "IndexScan(g)(reverse)") && groupWise(line), ex.Plan)
	pipeperf.Reset()
	got := collectIdsString(t, met())
	assert.LessOrEqual(t, qplannerSnapshot().Planner.FetchYields, uint64(3*arrays))
	assert.Equal(t, sgFullScan(t, met, []string{"g"}), got)
}

// The entry of a whole array holds the array: a long one is a key the plan
// stops reading at. A reverse scan meets those entries first, and they are
// no rows: the plan is not priced by them.
func TestSortGroup_MultiKeyLongArrayKeys(t *testing.T) {
	const arrays, elements, heavy = 30, 500, 3000
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "arraykeys")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"g"}}))
	var vals []*anyenc.Value
	for i := range arrays {
		var tags strings.Builder
		for e := range elements {
			if e > 0 {
				tags.WriteByte(',')
			}
			fmt.Fprintf(&tags, "%d", 5000+e*7+i)
		}
		vals = append(vals, anyenc.MustParseJson(fmt.Sprintf(`{"id":"a%02d","g":[%s],"k":%d}`, i, tags.String(), i)))
	}
	for i := range heavy {
		vals = append(vals, anyenc.MustParseJson(fmt.Sprintf(`{"id":"h%04d","g":5,"k":%d}`, i, i)))
	}
	for i := range 300 {
		vals = append(vals, anyenc.MustParseJson(fmt.Sprintf(`{"id":"s%04d","g":%d,"k":%d}`, i, 6+i, i)))
	}
	for start := 0; start < len(vals); start += 500 {
		require.NoError(t, coll.Insert(ctx, vals[start:min(start+500, len(vals))]...))
	}
	ex, err := coll.Find(nil).Sort("-g", "k").Limit(arrays + 20).Explain(ctx)
	require.NoError(t, err)
	assert.True(t, strings.HasPrefix(iteratorLine(t, ex), "FullScan"), ex.Plan)
}

// A unique index over an array holds an entry per element: the scan's first
// entries are one document's, and the limit's second row lies behind all of
// them. One row is the array's first element.
func TestSortGroup_UniqueMultiKey(t *testing.T) {
	const elements, scalars = 600, 400
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "uniquefan")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"g"}, Unique: true}))
	var tags strings.Builder
	for e := range elements {
		if e > 0 {
			tags.WriteByte(',')
		}
		fmt.Fprintf(&tags, "%d", e)
	}
	vals := []*anyenc.Value{anyenc.MustParseJson(fmt.Sprintf(`{"id":"arr","g":[%s],"k":0}`, tags.String()))}
	for i := range scalars {
		vals = append(vals, anyenc.MustParseJson(fmt.Sprintf(`{"id":"d%04d","g":%d,"k":%d}`, i, elements+i, scalars-i)))
	}
	require.NoError(t, coll.Insert(ctx, vals...))
	qplannerEnableCounters(t)

	two := func() anystore.Query { return coll.Find(nil).Sort("g", "k").Limit(2) }
	ex, err := two().Explain(ctx)
	require.NoError(t, err)
	for _, est := range estRows(t, ex, "IndexScan(g)") {
		assert.GreaterOrEqual(t, est, float64(elements), ex.Plan)
	}
	assert.True(t, strings.HasPrefix(iteratorLine(t, ex), "FullScan"), ex.Plan)
	assert.Equal(t, []string{"arr", "d0000"}, collectIdsString(t, two()))

	one := func() anystore.Query { return coll.Find(nil).Sort("g", "k").Limit(1) }
	ex, err = one().Explain(ctx)
	require.NoError(t, err)
	line := iteratorLine(t, ex)
	require.True(t, strings.HasPrefix(line, "IndexScan(g)") && groupWise(line), ex.Plan)
	pipeperf.Reset()
	assert.Equal(t, []string{"arr"}, collectIdsString(t, one()))
	assert.LessOrEqual(t, qplannerSnapshot().Planner.FetchYields, uint64(2))
}

// An element that is an array itself has its entry among the arrays, before
// its whole array's: the document's row, read where the scan begins.
func TestSortGroup_ArrayElements(t *testing.T) {
	const n = 1400
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "nested")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"g"}}))
	var vals []*anyenc.Value
	for i := range n {
		vals = append(vals, anyenc.MustParseJson(fmt.Sprintf(`{"id":"d%04d","g":[[%d]],"k":%d}`, i, i/2, n-i)))
	}
	for start := 0; start < len(vals); start += 500 {
		require.NoError(t, coll.Insert(ctx, vals[start:min(start+500, len(vals))]...))
	}
	qplannerEnableCounters(t)
	for _, limit := range []uint{1, 10} {
		mk := func() anystore.Query { return coll.Find(nil).Sort("g", "k").Limit(limit) }
		ex, err := mk().Explain(ctx)
		require.NoError(t, err)
		line := iteratorLine(t, ex)
		require.True(t, strings.HasPrefix(line, "IndexScan(g)") && groupWise(line), "limit=%d: %s", limit, ex.Plan)
		pipeperf.Reset()
		got := collectIdsString(t, mk())
		// The limit's rows and the rest of the group they end in.
		assert.LessOrEqual(t, qplannerSnapshot().Planner.FetchYields, uint64(limit+2), "limit=%d", limit)
		assert.Equal(t, sgFullScan(t, mk, []string{"g"}), got, "limit=%d", limit)
	}
	// Descending, the whole arrays' entries come first, and no row is told
	// among them: any plan returns the full scan's rows.
	desc := func() anystore.Query { return coll.Find(nil).Sort("-g", "k").Limit(10) }
	want := sgFullScan(t, desc, []string{"g"})
	assert.Equal(t, want, collectIdsString(t, desc()))
	assert.Equal(t, want, collectIdsString(t, desc().IndexHint(anystore.IndexHint{IndexName: "g", Boost: 1_000_000_000})))
}

// Between two points of an $in an ordered second candidate reads entries
// that are no rows. A limit the first point does not fill is priced through
// that gap, and the seek over the points stays the plan.
func TestSortGroup_OrderedGapBetweenPoints(t *testing.T) {
	const gap, heavy = 3000, 1000
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "gap")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"g"}}))
	// One array makes the index multikey: the order-keeping conjunct is then
	// a candidate of its own.
	vals := []*anyenc.Value{
		anyenc.MustParseJson(`{"id":"arr","g":[900001,900003],"k":0}`),
		anyenc.MustParseJson(`{"id":"p0","g":10,"k":5}`),
	}
	for i := range gap {
		vals = append(vals, anyenc.MustParseJson(fmt.Sprintf(`{"id":"g%04d","g":%d,"k":%d}`, i, 11+i, i)))
	}
	for i := range heavy {
		vals = append(vals, anyenc.MustParseJson(fmt.Sprintf(`{"id":"h%04d","g":9000,"k":%d}`, i, heavy-i)))
	}
	for start := 0; start < len(vals); start += 500 {
		require.NoError(t, coll.Insert(ctx, vals[start:min(start+500, len(vals))]...))
	}
	qplannerEnableCounters(t)
	mk := func() anystore.Query {
		return coll.Find(`{"g":{"$in":[10,9000],"$lt":800000}}`).Sort("g", "k").Limit(2)
	}
	ex, err := mk().Explain(ctx)
	require.NoError(t, err)
	ordered := estRows(t, ex, "(g)[ordered]")
	require.NotEmpty(t, ordered, ex.Plan)
	for _, est := range ordered {
		assert.GreaterOrEqual(t, est, float64(gap), ex.Plan)
	}
	assert.NotContains(t, chosenCandidate(t, ex), "[ordered]", ex.Plan)
	pipeperf.Reset()
	assert.Equal(t, []string{"p0", fmt.Sprintf("h%04d", heavy-1)}, collectIdsString(t, mk()))
	assert.LessOrEqual(t, qplannerSnapshot().Planner.FetchYields, uint64(heavy+8))

	// Where the points lie side by side the ordered scan reads the few
	// entries before them and the first one's group, and is the plan.
	near := func() anystore.Query {
		return coll.Find(`{"g":{"$in":[11,12],"$lt":800000}}`).Sort("g", "k").Limit(1)
	}
	ex, err = near().Explain(ctx)
	require.NoError(t, err)
	for _, est := range estRows(t, ex, "(g)[ordered]") {
		assert.LessOrEqual(t, est, 8.0, ex.Plan)
	}
	pipeperf.Reset()
	assert.Equal(t, []string{"g0000"}, collectIdsString(t, near()))
	assert.LessOrEqual(t, qplannerSnapshot().Planner.FetchYields, uint64(8))
}

// A $text probe along a multikey index probes every entry: the plan is
// priced by the entries, and the full-text index drives the query where
// they outnumber its matches.
func TestSortGroup_TextMultiKey(t *testing.T) {
	const n, elements = 1600, 12
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "textfan")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx,
		anystore.IndexInfo{Kind: anystore.IndexKindFulltext, Fields: []string{"body"}},
		anystore.IndexInfo{Fields: []string{"g"}}))
	var vals []*anyenc.Value
	for i := range n {
		var tags strings.Builder
		for e := range elements {
			if e > 0 {
				tags.WriteByte(',')
			}
			fmt.Fprintf(&tags, "%d", i*13+e)
		}
		vals = append(vals, anyenc.MustParseJson(fmt.Sprintf(`{"id":"d%04d","g":[%s],"k":%d,"body":"alpha"}`, i, tags.String(), n-i)))
	}
	for start := 0; start < len(vals); start += 400 {
		require.NoError(t, coll.Insert(ctx, vals[start:min(start+400, len(vals))]...))
	}
	qplannerEnableCounters(t)
	all := func() anystore.Query { return coll.Find(`{"$text":{"$search":"alpha"}}`).Sort("g", "k") }
	ex, err := all().Explain(ctx)
	require.NoError(t, err)
	for _, est := range estRows(t, ex, "FtsProbeScan(g)") {
		assert.GreaterOrEqual(t, est, float64(n*elements), ex.Plan)
	}
	assert.True(t, strings.HasPrefix(iteratorLine(t, ex), "FtsSearch"), ex.Plan)
	// Under a limit the probe reads the first documents' entries.
	few := func() anystore.Query { return all().Limit(5) }
	ex, err = few().Explain(ctx)
	require.NoError(t, err)
	line := iteratorLine(t, ex)
	require.True(t, strings.HasPrefix(line, "IndexScan(g) -> FtsProbe") && groupWise(line), ex.Plan)
	pipeperf.Reset()
	got := collectIdsString(t, few())
	assert.LessOrEqual(t, qplannerSnapshot().Planner.IndexYields, uint64(6*(elements+1)))
	driver := few().IndexHint(anystore.IndexHint{IndexName: "g", Boost: -1_000_000_000})
	assert.Equal(t, collectIdsString(t, driver), got)
}

// Descending, the order-keeping conjunct is a lower bound: its second
// candidate scans the index backward from its top and reads the groups.
// Where few arrays lie before the first rows, it is the plan.
func TestSortGroup_MultiKeyOrderedDescending(t *testing.T) {
	const n, values = 3000, 50
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "ordereddesc")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"tags"}}))
	// One array makes the index multikey.
	vals := []*anyenc.Value{anyenc.MustParseJson(`{"id":"arr","tags":[1,2],"name":"n"}`)}
	for i := range n {
		vals = append(vals, anyenc.MustParseJson(fmt.Sprintf(`{"id":"d%04d","tags":%d,"name":"n%04d"}`, i, i%values, n-i)))
	}
	for start := 0; start < len(vals); start += 500 {
		require.NoError(t, coll.Insert(ctx, vals[start:min(start+500, len(vals))]...))
	}
	qplannerEnableCounters(t)
	for _, filter := range []string{`{"tags":{"$gte":5}}`, `{"tags":{"$gte":5,"$lte":1000}}`} {
		mk := func() anystore.Query { return coll.Find(filter).Sort("-tags", "name").Limit(5) }
		ex, err := mk().Explain(ctx)
		require.NoError(t, err, filter)
		line := iteratorLine(t, ex)
		require.Contains(t, chosenCandidate(t, ex), "(tags)[ordered]", "%s: %s", filter, ex.Plan)
		require.True(t, strings.HasPrefix(line, "IndexScan(tags)(reverse)") && groupWise(line), "%s: %s", filter, ex.Plan)
		pipeperf.Reset()
		got := collectIdsString(t, mk())
		// The first group, and the entries before it.
		assert.LessOrEqual(t, qplannerSnapshot().Planner.FetchYields, uint64(n/values+8), filter)
		assert.Equal(t, sgFullScan(t, mk, []string{"tags"}), got, filter)
	}
}

// A group-wise $text probe reads _score as every other plan does: a bounded
// write acts on the document the read returns.
func TestSortGroup_TextScorePath(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "textscore")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx,
		anystore.IndexInfo{Kind: anystore.IndexKindFulltext, Fields: []string{"body"}},
		anystore.IndexInfo{Fields: []string{"g"}}))
	// The stored path runs against the ids.
	require.NoError(t, coll.Insert(ctx,
		anyenc.MustParseJson(`{"id":"d000","g":0,"_score":{"x":2},"body":"alpha"}`),
		anyenc.MustParseJson(`{"id":"d001","g":0,"_score":{"x":1},"body":"alpha"}`),
		anyenc.MustParseJson(`{"id":"d002","g":1,"_score":{"x":0},"body":"alpha"}`)))
	mk := func() anystore.Query {
		return coll.Find(`{"$text":{"$search":"alpha"}}`).Sort("g", "_score.x").Limit(1).
			IndexHint(anystore.IndexHint{IndexName: "g", Boost: 1_000_000_000})
	}
	ex, err := mk().Explain(ctx)
	require.NoError(t, err)
	line := iteratorLine(t, ex)
	require.True(t, strings.HasPrefix(line, "IndexScan(g) -> FtsProbe") && groupWise(line), ex.Plan)
	// Every row ties on the missing path: the id decides.
	assert.Equal(t, []string{"d000"}, collectIdsString(t, mk()))
	res, err := mk().Update(ctx, `{"$set":{"hit":1}}`)
	require.NoError(t, err)
	assert.Equal(t, 1, res.Modified)
	assert.Equal(t, []string{"d000"}, collectIdsString(t, coll.Find(`{"hit":1}`)))
}

// A document of several entries that an ordered second candidate meets
// outside the filter's own bounds may match through another entry: it counts
// for the share of documents the filter holds, not for a row. Arrays that
// match nothing, between two points of an $in, then do not fill the limit,
// and the seek over the points stays the plan.
func TestSortGroup_OrderedArraysOutsideTheBounds(t *testing.T) {
	const arrays, heavy = 3000, 20
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "arraygap")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"g"}}))
	vals := []*anyenc.Value{anyenc.MustParseJson(`{"id":"p0","g":10,"k":5}`)}
	for i := range arrays {
		vals = append(vals, anyenc.MustParseJson(fmt.Sprintf(`{"id":"a%05d","g":[%d,%d],"k":%d}`, i, 11+2*i, 12+2*i, i)))
	}
	for i := range heavy {
		vals = append(vals, anyenc.MustParseJson(fmt.Sprintf(`{"id":"h%04d","g":900000,"k":%d}`, i, heavy-i)))
	}
	for start := 0; start < len(vals); start += 500 {
		require.NoError(t, coll.Insert(ctx, vals[start:min(start+500, len(vals))]...))
	}
	qplannerEnableCounters(t)
	mk := func() anystore.Query {
		return coll.Find(`{"g":{"$in":[10,900000],"$lt":9000000}}`).Sort("g", "k").Limit(2)
	}
	ex, err := mk().Explain(ctx)
	require.NoError(t, err)
	require.NotEmpty(t, estRows(t, ex, "(g)[ordered]"), ex.Plan)
	assert.NotContains(t, chosenCandidate(t, ex), "[ordered]", ex.Plan)
	pipeperf.Reset()
	assert.Equal(t, []string{"p0", fmt.Sprintf("h%04d", heavy-1)}, collectIdsString(t, mk()))
	assert.LessOrEqual(t, qplannerSnapshot().Planner.IndexYields, uint64(heavy+8))
}

// Tags: every document holds a few values, and matches a range through any
// of them. The ordered second candidate yields a document at its least
// value, below the range too: those are rows, the scan ends with the first
// group, and the estimate is what it reads.
func TestSortGroup_OrderedRangeOverTags(t *testing.T) {
	const n, values = 3000, 100
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "tagrange")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"g"}}))
	rng := rand.New(rand.NewSource(7))
	var vals []*anyenc.Value
	for i := range n {
		vals = append(vals, anyenc.MustParseJson(fmt.Sprintf(`{"id":"d%05d","g":[%d,%d,%d],"k":%d}`,
			i, rng.Intn(values), rng.Intn(values), rng.Intn(values), rng.Intn(10007))))
	}
	for start := 0; start < len(vals); start += 500 {
		require.NoError(t, coll.Insert(ctx, vals[start:min(start+500, len(vals))]...))
	}
	qplannerEnableCounters(t)
	for _, limit := range []uint{1, 5, 50} {
		mk := func() anystore.Query { return coll.Find(`{"g":{"$gte":20,"$lt":60}}`).Sort("g", "k").Limit(limit) }
		ex, err := mk().Explain(ctx)
		require.NoError(t, err)
		line := iteratorLine(t, ex)
		require.Contains(t, chosenCandidate(t, ex), "[ordered]", "limit=%d: %s", limit, ex.Plan)
		require.True(t, strings.HasPrefix(line, "IndexScan(g)") && groupWise(line), "limit=%d: %s", limit, ex.Plan)
		pipeperf.Reset()
		got := collectIdsString(t, mk())
		read := float64(qplannerSnapshot().Planner.IndexYields)
		assert.Less(t, read, float64(n)/4, "limit=%d", limit)
		for _, est := range estRows(t, ex, "(g)[ordered]") {
			assert.InDelta(t, read, est, 0.5*read+16, "limit=%d: %s", limit, ex.Plan)
		}
		assert.Equal(t, sgFullScan(t, mk, []string{"g"}), got, "limit=%d", limit)
	}
}

// Two conjuncts on the sort's field, the one on the scan's entry side not
// the seek's pick: the entries it cuts are no rows of the ordered second
// candidate either, and the limit's rows are priced behind them.
func TestSortGroup_OrderedLeadInOfTheOtherConjunct(t *testing.T) {
	const values, ties = 100, 30
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "othercut")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"g"}}))
	// One array makes the index multikey.
	vals := []*anyenc.Value{anyenc.MustParseJson(`{"id":"arr","g":[900001,900003],"k":0}`)}
	for i := range values * ties {
		vals = append(vals, anyenc.MustParseJson(fmt.Sprintf(`{"id":"d%04d","g":%d,"k":%d}`, i, i/ties, values*ties-i)))
	}
	for start := 0; start < len(vals); start += 500 {
		require.NoError(t, coll.Insert(ctx, vals[start:min(start+500, len(vals))]...))
	}
	qplannerEnableCounters(t)
	mk := func() anystore.Query {
		return coll.Find(`{"g":{"$gte":20,"$lt":60}}`).Sort("g", "k").Limit(1)
	}
	ex, err := mk().Explain(ctx)
	require.NoError(t, err)
	// The ordered scan reads the entries below 20 and the first group; the
	// seek over either conjunct reads more, and sorts.
	line := iteratorLine(t, ex)
	require.Contains(t, chosenCandidate(t, ex), "(g)[ordered]", ex.Plan)
	require.True(t, strings.HasPrefix(line, "IndexScan(g)") && groupWise(line), ex.Plan)
	pipeperf.Reset()
	got := collectIdsString(t, mk())
	read := float64(qplannerSnapshot().Planner.IndexYields)
	assert.Equal(t, sgFullScan(t, mk, []string{"g"}), got)
	assert.GreaterOrEqual(t, read, float64(20*ties))
	ordered := estRows(t, ex, "(g)[ordered]")
	require.NotEmpty(t, ordered, ex.Plan)
	for _, est := range ordered {
		assert.InDelta(t, read, est, 0.2*read, ex.Plan)
	}
}

// A range that begins at a value longer than a leaf: the plan reads the
// first key as far as its leaf holds it, which is the bound's own beginning,
// and the bound holds its entries all the same.
func TestSortGroup_RangeFromALongValue(t *testing.T) {
	const n = 400
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "longedge")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"g"}}, anystore.IndexInfo{Fields: []string{"x"}}))
	long := strings.Repeat("g", 6500)
	var vals []*anyenc.Value
	for i := range n {
		vals = append(vals, anyenc.MustParseJson(fmt.Sprintf(`{"id":"d%04d","g":"%s","x":%d,"k":%d}`, i, long, i, n-i)))
	}
	for start := 0; start < len(vals); start += 100 {
		require.NoError(t, coll.Insert(ctx, vals[start:min(start+100, len(vals))]...))
	}
	qplannerEnableCounters(t)
	for _, sort := range [][]any{sortArgs("g", "k"), sortArgs("-g", "k")} {
		mk := func() anystore.Query {
			return coll.Find(fmt.Sprintf(`{"g":{"$gte":"%s"},"x":7}`, long)).Sort(sort...).Limit(1)
		}
		ex, err := mk().Explain(ctx)
		require.NoError(t, err)
		for _, est := range estRows(t, ex, "(g)") {
			assert.GreaterOrEqual(t, est, float64(n)/2, "sort=%v: %s", sort, ex.Plan)
		}
		assert.Contains(t, chosenCandidate(t, ex), "(x)", "sort=%v: %s", sort, ex.Plan)
		pipeperf.Reset()
		assert.Equal(t, []string{"d0007"}, collectIdsString(t, mk()), "sort=%v", sort)
		assert.LessOrEqual(t, qplannerSnapshot().Planner.FetchYields, uint64(2), "sort=%v", sort)
	}
}

// A long array among documents that count for part of a row is one document:
// its elements do not fill the limit, and the seek over the points stays the
// plan.
func TestSortGroup_OrderedLongArrayOutsideTheBounds(t *testing.T) {
	const elements, first, second = 800, 300, 500
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "longarray")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"g"}}))
	var vals []*anyenc.Value
	for i := range 6 {
		vals = append(vals, anyenc.MustParseJson(fmt.Sprintf(`{"id":"a%d","g":[%d,%d],"k":%d}`, i, 10+2*i, 11+2*i, i)))
	}
	var tags strings.Builder
	for e := range elements {
		if e > 0 {
			tags.WriteByte(',')
		}
		fmt.Fprintf(&tags, "%d", 100+e)
	}
	vals = append(vals, anyenc.MustParseJson(fmt.Sprintf(`{"id":"big","g":[%s],"k":9}`, tags.String())))
	for i := range first {
		vals = append(vals, anyenc.MustParseJson(fmt.Sprintf(`{"id":"p%04d","g":5000,"k":%d}`, i, first-i)))
	}
	for i := range second {
		vals = append(vals, anyenc.MustParseJson(fmt.Sprintf(`{"id":"q%04d","g":9000,"k":%d}`, i, second-i)))
	}
	for i := range 5000 {
		vals = append(vals, anyenc.MustParseJson(fmt.Sprintf(`{"id":"s%04d","g":%d,"k":%d}`, i, 20000+i, i)))
	}
	for start := 0; start < len(vals); start += 500 {
		require.NoError(t, coll.Insert(ctx, vals[start:min(start+500, len(vals))]...))
	}
	qplannerEnableCounters(t)
	for _, limit := range []uint{1, 2} {
		mk := func() anystore.Query {
			return coll.Find(`{"g":{"$in":[5000,9000],"$lt":100000}}`).Sort("g", "k").Limit(limit)
		}
		ex, err := mk().Explain(ctx)
		require.NoError(t, err)
		ordered := estRows(t, ex, "(g)[ordered]")
		require.NotEmpty(t, ordered, "limit=%d: %s", limit, ex.Plan)
		for _, est := range ordered {
			// The arrays' entries, then the first point's group.
			assert.GreaterOrEqual(t, est, float64(elements+first), "limit=%d: %s", limit, ex.Plan)
		}
		assert.NotContains(t, chosenCandidate(t, ex), "[ordered]", "limit=%d: %s", limit, ex.Plan)
		pipeperf.Reset()
		got := collectIdsString(t, mk())
		assert.LessOrEqual(t, qplannerSnapshot().Planner.IndexYields, uint64(first+second+8), "limit=%d", limit)
		assert.Equal(t, sgFullScan(t, mk, []string{"g"}), got, "limit=%d", limit)
	}
}

// A descending index holds the entries of a string's NUL continuations
// before the string's own. An ordered second candidate whose first key is
// longer than the plan reads is priced through them.
func TestSortGroup_OrderedLeadInDescendingNul(t *testing.T) {
	const continued = 1000
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "descnul")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"-g"}}))
	vals := []*anyenc.Value{
		anyenc.MustParseJson(`{"id":"arr","g":["zzz1","zzz2"],"k":0}`),
		anyenc.MustParseJson(fmt.Sprintf(`{"id":"long","g":"zz%s","k":0}`, strings.Repeat("y", 6000))),
	}
	for i := range continued {
		vals = append(vals, anyenc.MustParseJson(fmt.Sprintf(`{"id":"n%04d","g":"a\u0000z%04d","k":%d}`, i, i, i)))
	}
	for i := range 50 {
		vals = append(vals, anyenc.MustParseJson(fmt.Sprintf(`{"id":"p%04d","g":"a","k":%d}`, i, 50-i)))
	}
	for i := range 2000 {
		vals = append(vals, anyenc.MustParseJson(fmt.Sprintf(`{"id":"r%04d","g":"A%04d","k":%d}`, i, i/4, i)))
	}
	for start := 0; start < len(vals); start += 500 {
		require.NoError(t, coll.Insert(ctx, vals[start:min(start+500, len(vals))]...))
	}
	mk := func() anystore.Query {
		return coll.Find(`{"g":{"$in":["a","A0001"],"$gte":"0"}}`).Sort("-g", "k").Limit(1)
	}
	ex, err := mk().Explain(ctx)
	require.NoError(t, err)
	ordered := estRows(t, ex, "(-g)[ordered]")
	require.NotEmpty(t, ordered, ex.Plan)
	for _, est := range ordered {
		assert.GreaterOrEqual(t, est, 0.8*continued, ex.Plan)
	}
	assert.Equal(t, []string{"p0049"}, collectIdsString(t, mk()))
}

// The primary-key bounds are part of the filter: an index that orders the
// sort is priced by how few of its entries they pass, and the lookups by
// key stay the plan.
func TestSortGroup_PrimaryKeyBounds(t *testing.T) {
	const n = 3000
	coll, _ := sgCollection(t, n, 3, nil, anystore.IndexInfo{Fields: []string{"m"}})
	docs := sgDocs(n, 3, nil)
	var ids []string
	for i := n - 10; i < n; i++ {
		ids = append(ids, fmt.Sprintf(`"g%05d"`, i))
	}
	for _, filter := range []string{
		fmt.Sprintf(`{"id":{"$in":[%s]}}`, strings.Join(ids, ",")),
		fmt.Sprintf(`{"id":{"$gte":"g%05d"}}`, n-10),
	} {
		mk := func() anystore.Query { return coll.Find(filter).Sort("m", "name").Limit(1) }
		ex, err := mk().Explain(ctx)
		require.NoError(t, err)
		line := iteratorLine(t, ex)
		assert.True(t, strings.HasPrefix(line, "FullScan[idBounds="), "%s: %s", filter, ex.Plan)
		for _, est := range estRows(t, ex, "IndexScan(m)") {
			assert.GreaterOrEqual(t, est, 100.0, "%s: %s", filter, ex.Plan)
		}
		assert.Equal(t, sgReference(t, docs, filter, sortArgs("m", "name"), [2]uint{1, 0}), collectIdsString(t, mk()), filter)
		// And the rows of the index's own plan, which the bounds price out.
		hinted := func() anystore.Query {
			return coll.Find(filter).Sort("m", "name").Limit(3).IndexHint(anystore.IndexHint{IndexName: "m", Boost: 1_000_000_000})
		}
		ex, err = hinted().Explain(ctx)
		require.NoError(t, err)
		line = iteratorLine(t, ex)
		require.True(t, strings.HasPrefix(line, "IndexScan(m)") && groupWise(line), "%s: %s", filter, ex.Plan)
		assert.Equal(t, sgReference(t, docs, filter, sortArgs("m", "name"), [2]uint{3, 0}), collectIdsString(t, hinted()), filter)
	}
}

// An empty array among a document's elements, and an element three arrays
// deep, are entries before their whole arrays': the documents' rows.
func TestSortGroup_ArrayElementsNested(t *testing.T) {
	for _, first := range []string{`[[]]`, `[[[7]]]`} {
		fx := newFixture(t)
		coll, err := fx.CreateCollection(ctx, "nesteddeep")
		require.NoError(t, err)
		require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"g"}}))
		vals := []*anyenc.Value{anyenc.MustParseJson(fmt.Sprintf(`{"id":"first","g":%s,"k":0}`, first))}
		for i := range 400 {
			vals = append(vals, anyenc.MustParseJson(fmt.Sprintf(`{"id":"d%04d","g":{},"k":%d}`, i, i)))
		}
		require.NoError(t, coll.Insert(ctx, vals...))
		qplannerEnableCounters(t)
		mk := func() anystore.Query { return coll.Find(nil).Sort("g", "k").Limit(1) }
		ex, err := mk().Explain(ctx)
		require.NoError(t, err)
		line := iteratorLine(t, ex)
		require.True(t, strings.HasPrefix(line, "IndexScan(g)") && groupWise(line), "%s: %s", first, ex.Plan)
		for _, est := range estRows(t, ex, "IndexScan(g)") {
			assert.LessOrEqual(t, est, 4.0, "%s: %s", first, ex.Plan)
		}
		pipeperf.Reset()
		assert.Equal(t, []string{"first"}, collectIdsString(t, mk()), first)
		assert.LessOrEqual(t, qplannerSnapshot().Planner.FetchYields, uint64(2), first)
	}
}

// A filter of the caller's own may read _score: a group-wise $text probe
// gives it the relevance on a write as on a read, and the write acts on no
// row the read rejects.
func TestSortGroup_TextCustomFilter(t *testing.T) {
	const n = 160
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "textcustom")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx,
		anystore.IndexInfo{Kind: anystore.IndexKindFulltext, Fields: []string{"body"}},
		anystore.IndexInfo{Fields: []string{"g"}}))
	var vals []*anyenc.Value
	for i := range n {
		vals = append(vals, anyenc.MustParseJson(fmt.Sprintf(`{"id":"d%03d","g":%d,"k":%d,"_score":999,"body":"alpha"}`, i, i/4, n-i)))
	}
	require.NoError(t, coll.Insert(ctx, vals...))
	// No relevance is above 100; every stored value is.
	mk := func() anystore.Query {
		return coll.Find(query.And{query.MustParseCondition(`{"$text":{"$search":"alpha"}}`), scoreAbove{100}}).Sort("g", "k").Limit(1)
	}
	ex, err := mk().Explain(ctx)
	require.NoError(t, err)
	line := iteratorLine(t, ex)
	require.True(t, strings.HasPrefix(line, "IndexScan(g) -> FtsProbe") && groupWise(line), ex.Plan)
	assert.Empty(t, collectIdsString(t, mk()))
	res, err := mk().Delete(ctx)
	require.NoError(t, err)
	assert.Zero(t, res.Matched)
	left, err := coll.Find(nil).Count(ctx)
	require.NoError(t, err)
	assert.Equal(t, n, left)
}

// A descending index holds a string's NUL continuations before the string.
// Two points of an $in that begin alike are walked in that order: the
// lead-in of an ordered second candidate ends at the first of them the scan
// meets, not at the one whose bare key sorts first.
func TestSortGroup_OrderedLeadInDescendingPoints(t *testing.T) {
	const between, each = 2000, 200
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "descpoints")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"-g"}}))
	// One array makes the index multikey.
	vals := []*anyenc.Value{anyenc.MustParseJson(`{"id":"arr","g":["zzz1","zzz2"],"k":0}`)}
	for i := range each {
		vals = append(vals, anyenc.MustParseJson(fmt.Sprintf(`{"id":"p%04d","g":"a\u0000\u0000","k":%d}`, i, each-i)))
		vals = append(vals, anyenc.MustParseJson(fmt.Sprintf(`{"id":"q%04d","g":"a","k":%d}`, i, each-i)))
	}
	// Between the two points, in the index's order.
	for i := range between {
		vals = append(vals, anyenc.MustParseJson(fmt.Sprintf(`{"id":"n%04d","g":"a\u0000","k":%d}`, i, i)))
	}
	for i := range 2000 {
		vals = append(vals, anyenc.MustParseJson(fmt.Sprintf(`{"id":"r%04d","g":"A%04d","k":%d}`, i, i/4, i)))
	}
	for start := 0; start < len(vals); start += 500 {
		require.NoError(t, coll.Insert(ctx, vals[start:min(start+500, len(vals))]...))
	}
	qplannerEnableCounters(t)
	// The index orders the whole sort: its ordered candidate is priced by
	// the lead-in alone, no walk of the tree behind it.
	mk := func() anystore.Query {
		return coll.Find(`{"g":{"$in":["a\u0000\u0000","a"],"$gte":"0"}}`).Sort("-g").Limit(1)
	}
	ex, err := mk().Explain(ctx)
	require.NoError(t, err)
	ordered := estRows(t, ex, "(-g)[ordered]")
	require.NotEmpty(t, ordered, ex.Plan)
	for _, est := range ordered {
		assert.Less(t, est, 0.3*between, ex.Plan)
	}
	require.Contains(t, chosenCandidate(t, ex), "(-g)[ordered]", ex.Plan)
	pipeperf.Reset()
	got := collectIdsString(t, mk())
	require.Len(t, got, 1)
	assert.True(t, strings.HasPrefix(got[0], "p"), got[0])
	assert.Less(t, float64(qplannerSnapshot().Planner.IndexYields), 0.3*between)
}

// A type bracket's edge begins every key of its type, a string that begins
// with a NUL included: the lead-in of an ordered candidate ends at the
// bracket, where the pick's first bound begins, not at a point behind it.
func TestSortGroup_OrderedLeadInBracketEdge(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "bracketedge")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"g"}}))
	// One array makes the index multikey.
	vals := []*anyenc.Value{anyenc.MustParseJson(`{"id":"arr","g":["x1","x2"],"k":0}`)}
	// g is a JSON string.
	add := func(count int, g string) {
		for range count {
			i := len(vals)
			vals = append(vals, anyenc.MustParseJson(fmt.Sprintf(`{"id":"d%05d","g":%s,"k":%d}`, i, g, 100000-i)))
		}
	}
	add(600, `""`)
	add(300, `"\u0000a"`)
	add(50, `"\u0000z"`)
	for range 3000 {
		add(1, fmt.Sprintf(`"m%05d"`, len(vals)))
	}
	for start := 0; start < len(vals); start += 500 {
		require.NoError(t, coll.Insert(ctx, vals[start:min(start+500, len(vals))]...))
	}
	qplannerEnableCounters(t)
	const filter = `{"$and":[{"$or":[{"g":{"$lt":"\u0000b"}},{"g":"\u0000z"}]},{"g":{"$lt":"z"}},{"g":{"$lt":"zz"}}]}`
	for _, tc := range []struct {
		sort []any
		most float64
	}{
		// The scan's first entry is the row; a group-wise sort reads its
		// group of 600.
		{sortArgs("g"), 50}, {sortArgs("g", "k"), 700},
	} {
		mk := func() anystore.Query { return coll.Find(filter).Sort(tc.sort...).Limit(1) }
		ex, err := mk().Explain(ctx)
		require.NoError(t, err)
		ordered := estRows(t, ex, "(g)[ordered]")
		require.NotEmpty(t, ordered, "%v: %s", tc.sort, ex.Plan)
		for _, est := range ordered {
			assert.LessOrEqual(t, est, tc.most, "%v: %s", tc.sort, ex.Plan)
		}
		require.Len(t, collectIdsString(t, mk()), 1)
	}
	// The exact sort's plan is that candidate, and reads the row.
	mk := func() anystore.Query { return coll.Find(filter).Sort("g").Limit(1) }
	ex, err := mk().Explain(ctx)
	require.NoError(t, err)
	require.Contains(t, chosenCandidate(t, ex), "(g)[ordered]", ex.Plan)
	pipeperf.Reset()
	require.Len(t, collectIdsString(t, mk()), 1)
	assert.LessOrEqual(t, qplannerSnapshot().Planner.IndexYields, uint64(50))
}

// sgOpenCost is what opening the query's iterator allocates, a run.
func sgOpenCost(t testing.TB, q anystore.Query) (allocs, size uint64) {
	t.Helper()
	open := func() {
		it, err := q.Iter(ctx)
		require.NoError(t, err)
		require.NoError(t, it.Close())
	}
	open()
	const runs = 8
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	for range runs {
		open()
	}
	runtime.ReadMemStats(&after)
	return (after.Mallocs - before.Mallocs) / runs, (after.TotalAlloc - before.TotalAlloc) / runs
}

// Pricing a candidate pads a view of its bounds, and copies none: a long
// list of points costs a plan no allocation for each, a long bound none of
// its size.
func TestSortGroup_PlanCopiesNoBounds(t *testing.T) {
	const n = 4000
	scalar, _ := sgCollection(t, n, 1, nil, anystore.IndexInfo{Fields: []string{"m"}})
	fx := newFixture(t)
	arrays, _ := sgCollectionIn(t, fx, n, 1, nil, anystore.IndexInfo{Fields: []string{"m"}})
	require.NoError(t, arrays.Insert(ctx, anyenc.MustParseJson(`{"id":"arr","m":[1,2],"name":"n"}`)))
	var points []string
	for i := range 2000 {
		points = append(points, fmt.Sprint(2*i))
	}
	in := `{"m":{"$in":[` + strings.Join(points, ",") + `],"$lt":100000}}`
	megabyte := strings.Repeat("a", 1<<20)
	long := `{"m":{"$gte":"` + megabyte + `","$lt":"zz"}}`
	longEnd := `{"m":{"$lte":"` + megabyte + `"}}`
	// The candidate priced and not chosen: the full scan runs.
	rejected := anystore.IndexHint{IndexName: "m", Boost: -1_000_000_000}
	for _, tc := range []struct {
		name    string
		q       anystore.Query
		ordered bool
	}{
		{"points, proven scalar", scalar.Find(in).Sort("m", "name").Limit(1), false},
		{"points, an ordered candidate", arrays.Find(in).Sort("m", "name").Limit(1), true},
		{"a long bound", scalar.Find(long).Sort("m", "name").Limit(1), false},
		{"a long bound over arrays", arrays.Find(long).Sort("m", "name").Limit(1), false},
		{"a long end", scalar.Find(longEnd).Sort("m", "name").Limit(1).IndexHint(rejected), false},
		{"a long end over arrays", arrays.Find(longEnd).Sort("m", "name").Limit(1).IndexHint(rejected), false},
	} {
		ex, err := tc.q.Explain(ctx)
		require.NoError(t, err, tc.name)
		if tc.ordered {
			require.NotEmpty(t, estRows(t, ex, "(m)[ordered]"), "%s: %s", tc.name, ex.Plan)
		}
		allocs, size := sgOpenCost(t, tc.q)
		t.Logf("%s: %d allocations, %d bytes", tc.name, allocs, size)
		// A copy of each point's two ends is 4,000 allocations; a copy of
		// the long bound is its megabyte. The points' list itself is the
		// megabyte the query allocates either way.
		assert.Less(t, allocs, uint64(500), tc.name)
		assert.Less(t, size, uint64(1<<20+1<<18), tc.name)
		if !strings.Contains(tc.name, "points") {
			assert.Less(t, size, uint64(1<<18), tc.name)
		}
	}
}

// Filters of the caller's own under a group-wise plan: the index scan keeps
// the filter that decides its rows, walks the filter's bounds in its own
// order, and orders no sort over array data through a bound that holds
// whole arrays.
func TestSortGroup_CustomFilters(t *testing.T) {
	const n = 400
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "groupown")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx,
		anystore.IndexInfo{Fields: []string{"g", "h"}},
		anystore.IndexInfo{Fields: []string{"p"}},
		anystore.IndexInfo{Fields: []string{"a"}}))
	var vals []*anyenc.Value
	for i := range n {
		h := ""
		if i%2 == 1 {
			h = `,"h":null`
		}
		vals = append(vals, anyenc.MustParseJson(fmt.Sprintf(`{"id":"d%03d","g":%d,"p":%d,"a":[%d,%d],"k":%d%s}`,
			i, i/2, i%10, i%7, 1000-i, i, h)))
	}
	require.NoError(t, coll.Insert(ctx, vals...))

	residual := func() anystore.Query {
		return coll.Find(query.Key{Path: []string{"h"}, Filter: explicitNull{}}).Sort("g", "k").Limit(1)
	}
	ex, err := residual().Explain(ctx)
	require.NoError(t, err)
	line := iteratorLine(t, ex)
	require.True(t, strings.HasPrefix(line, "IndexScan(g,h)") && groupWise(line), ex.Plan)
	assert.Contains(t, line, "-> Filter", ex.Plan)
	assert.Equal(t, []string{"d001"}, collectIdsString(t, residual()))

	points := func() anystore.Query {
		return coll.Find(pointsOf{field: "p", vals: []any{9, 1}}).Sort("p", "k").Limit(1)
	}
	ex, err = points().Explain(ctx)
	require.NoError(t, err)
	line = iteratorLine(t, ex)
	require.True(t, strings.HasPrefix(line, "IndexScan(p)") && groupWise(line), ex.Plan)
	assert.Equal(t, []string{"d001"}, collectIdsString(t, points()))

	// Every document's whole array is in the bound, none of its numbers.
	own := oneSided{cond: query.MustParseCondition(`{"a":{"$type":"array"}}`), field: "a", start: []byte{byte(anyenc.TypeArray)}}
	arrays := func() anystore.Query { return coll.Find(own).Sort("-a", "k").Limit(3) }
	ex, err = arrays().Explain(ctx)
	require.NoError(t, err)
	line = iteratorLine(t, ex)
	assert.False(t, groupWise(line), ex.Plan)
	assert.True(t, sortsInMemory(line), ex.Plan)
	// The greatest element descending: 1000-i, of the first rows.
	assert.Equal(t, []string{"d000", "d001", "d002"}, collectIdsString(t, arrays()))
}

// A scan seeks each of its bounds: the points of a long $in that the index
// holds nothing of are priced as the seek plan prices them, not passed over.
func TestSortGroup_BoundedScanSeeksItsBounds(t *testing.T) {
	const points = 600
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "seeks")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx,
		anystore.IndexInfo{Fields: []string{"x"}, Sparse: true},
		anystore.IndexInfo{Fields: []string{"y"}}))
	var vals []*anyenc.Value
	for i := range 2000 {
		x := ""
		if i%100 == 0 {
			x = `,"x":1000`
		}
		vals = append(vals, anyenc.MustParseJson(fmt.Sprintf(`{"id":"d%04d","y":%t,"k":%d%s}`, i, i%200 == 0, i, x)))
	}
	require.NoError(t, coll.Insert(ctx, vals...))
	var absent []string
	for i := range points {
		absent = append(absent, fmt.Sprint(i))
	}
	mk := func() anystore.Query {
		return coll.Find(`{"x":{"$in":[`+strings.Join(absent, ",")+`,1000]},"y":true}`).Sort("x", "k").Limit(1)
	}
	ex, err := mk().Explain(ctx)
	require.NoError(t, err)
	// Half a seek's cost a point: 600 of them are 300.
	assert.GreaterOrEqual(t, candidateNumber(t, ex, "IndexScan(x)", "cost="), 0.5*points, ex.Plan)
	assert.Equal(t, []string{"d0000"}, collectIdsString(t, mk()))
}
