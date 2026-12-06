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

// An index that orders the leading fields of a sort feeds a group-wise sort
// under a LIMIT: the rows that agree on those fields are sorted together and
// the scan stops at the end of the group that holds the limit's last row.
// These tests check the plan shape, inside the feature's gate and outside it,
// and compare every result with an order computed in Go from the inserted
// rows, or with the same query run as a full scan and one sort.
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
	index   string // the index a group-wise plan scans under a LIMIT; "" for a plan that must not group
	keep    func(spDoc) bool
	order   func(x, y spDoc) int
	windows [][2]uint // {limit, offset}; nil for the default set
}

// sgWindows cut a group, end on a group's last row, skip into a group, leave
// the tail open, and reach past the last row: without a LIMIT, and under one
// the scan would read its whole range for, the rows are sorted whole.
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
		// A group-wise sort is planned for a scan that ends before its
		// range does: one whose window holds every row sorts them whole.
		if matched := len(sgWant(docs, tc.keep, tc.order, 0, 0)); tc.index != "" && w[0] > 0 && int(w[0]+w[1]) < matched {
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
		// A filter on a field the index's bounds do not carry: the scan
		// would read entries that are no rows, and the sort stays whole.
		{filter: `{"b":1}`, sort: sortArgs("a", "name"), keep: func(d spDoc) bool { return d.b == 1 },
			order: func(x, y spDoc) int { return cmp.Or(cmp.Compare(x.a, y.a), cmp.Compare(x.name, y.name)) }},
		{filter: `{"a":{"$gte":10,"$lt":30},"b":1}`, sort: sortArgs("a", "name"), keep: func(d spDoc) bool { return inRange(d) && d.b == 1 },
			order: func(x, y spDoc) int { return cmp.Or(cmp.Compare(x.a, y.a), cmp.Compare(x.name, y.name)) }},
		// Several points of the grouping field: a lookup, sorted whole.
		{filter: `{"a":{"$in":[40,3,77]}}`, sort: sortArgs("-a", "name"),
			keep:  func(d spDoc) bool { return d.a == 3 || d.a == 40 || d.a == 77 },
			order: func(x, y spDoc) int { return cmp.Or(cmp.Compare(y.a, x.a), cmp.Compare(x.name, y.name)) }},
		// Two ranges, the pieces of a $ne, are a scan the plan locates.
		{filter: `{"a":{"$ne":3}}`, sort: sortArgs("-a", "name"), index: "a", keep: func(d spDoc) bool { return d.a != 3 },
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
		// a pinned: the scan yields b's runs inside it. The point holds a
		// few rows, fewer than a group-wise plan costs to price: they are
		// sorted whole (TestSortGroup_FetchBoundBehindAnEqualityPrefix sorts
		// a larger point in groups).
		{filter: fmt.Sprintf(`{"a":%d}`, pa), sort: sortArgs("b", "name"), keep: keepA,
			order: func(x, y spDoc) int { return cmp.Or(cmp.Compare(x.b, y.b), cmp.Compare(x.name, y.name)) }},
		{filter: fmt.Sprintf(`{"a":%d}`, pa), sort: sortArgs("-b", "name"), keep: keepA,
			order: func(x, y spDoc) int { return cmp.Or(cmp.Compare(y.b, x.b), cmp.Compare(x.name, y.name)) }},
		// The sort names the pinned field: one group, sorted whole.
		{filter: fmt.Sprintf(`{"a":%d}`, pa), sort: sortArgs("a", "name"), keep: keepA,
			order: func(x, y spDoc) int { return cmp.Compare(x.name, y.name) }},
		// Several points of a, each with every b: a lookup, sorted whole.
		{filter: `{"a":{"$in":[5,90]},"b":{"$in":[0,2]}}`, sort: sortArgs("a", "name"),
			keep:  func(d spDoc) bool { return (d.a == 5 || d.a == 90) && d.b != 1 },
			order: func(x, y spDoc) int { return cmp.Or(cmp.Compare(x.a, y.a), cmp.Compare(x.name, y.name)) }},
		// Several points of a, with a run that goes on past them: a lookup
		// all the same.
		{filter: `{"a":{"$in":[5,90]}}`, sort: sortArgs("a", "b", "name"),
			keep: func(d spDoc) bool { return d.a == 5 || d.a == 90 },
			order: func(x, y spDoc) int {
				return cmp.Or(cmp.Compare(x.a, y.a), cmp.Compare(x.b, y.b), cmp.Compare(x.name, y.name))
			}},
		// A range of b under each of three points of a: three ranges, and
		// more than two are sorted whole.
		{filter: `{"a":{"$in":[5,20,90]},"b":{"$gt":0}}`, sort: sortArgs("a", "name"),
			keep:  func(d spDoc) bool { return (d.a == 5 || d.a == 20 || d.a == 90) && d.b > 0 },
			order: func(x, y spDoc) int { return cmp.Or(cmp.Compare(x.a, y.a), cmp.Compare(x.name, y.name)) }},
		// b lies behind the bounds: checked on the index entry or on the
		// document, it leaves entries that are no rows, and the sort stays
		// whole.
		{filter: `{"b":1}`, sort: sortArgs("a", "name"), keep: func(d spDoc) bool { return d.b == 1 },
			order: func(x, y spDoc) int { return cmp.Or(cmp.Compare(x.a, y.a), cmp.Compare(x.name, y.name)) }},
		// a pinned and a range of b: the bounds carry both, over a few rows.
		{filter: fmt.Sprintf(`{"a":%d,"b":{"$gte":1}}`, pa), sort: sortArgs("b", "name"),
			keep:  func(d spDoc) bool { return d.a == pa && d.b >= 1 },
			order: func(x, y spDoc) int { return cmp.Or(cmp.Compare(x.b, y.b), cmp.Compare(x.name, y.name)) }},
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

// Behind an equality prefix the scan ends with a group of the fields the
// sort shares with the index, inside the pinned ones: it fetches the limit's
// rows and the rest of the group that holds the last of them.
func TestSortGroup_FetchBoundBehindAnEqualityPrefix(t *testing.T) {
	const n, ties = 4000, 5
	coll, _ := sgCollection(t, n, ties, nil, anystore.IndexInfo{Fields: []string{"c", "m"}})
	qplannerEnableCounters(t) // process-global: this test must not run in parallel
	q := coll.Find(`{"c":1}`).Sort("m", "name").Limit(50)
	ex, err := q.Explain(ctx)
	require.NoError(t, err)
	line := iteratorLine(t, ex)
	require.True(t, strings.HasPrefix(line, "IndexScan(c,m)") && groupWise(line), ex.Plan)
	assert.NotContains(t, line, "Dedup", "a proven index yields a document once")
	pipeperf.Reset()
	rows := collectIdsString(t, q)
	fetched := qplannerSnapshot().Planner.FetchYields
	require.Len(t, rows, 50)
	assert.GreaterOrEqual(t, fetched, uint64(50))
	assert.LessOrEqual(t, fetched, uint64(50+ties), "fetched %d rows", fetched)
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
		{filter: `{"m":{"$gte":100,"$lt":700}}`, sort: sortArgs("-m", "name"), limit: 50, offset: 20, bound: 70},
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
// stays the plan for the sort alone. Read from the index all the same, alone
// or under a range that holds the two values, the rows are the same. Read
// from the other end the same limit costs a few rows.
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

	for _, filter := range []any{nil, `{"e":{"$lte":1}}`} {
		name := fmt.Sprintf("filter=%v", filter)
		mk := func() anystore.Query { return coll.Find(filter).Sort("e", "name").Limit(10) }
		ex, err := mk().Explain(ctx)
		require.NoError(t, err, name)
		line := iteratorLine(t, ex)
		t.Logf("%s: %s", name, line)
		if filter == nil {
			assert.True(t, strings.HasPrefix(line, "FullScan"), "%s: %s\n%s", name, line, ex.Plan)
		}
		// Under the upper bound the heavy group is the range's last: the
		// scan reads the range whole, and its rows are sorted whole.
		forced := mk().IndexHint(anystore.IndexHint{IndexName: "e", Boost: 1_000_000_000})
		ex, err = forced.Explain(ctx)
		require.NoError(t, err, name)
		require.Contains(t, iteratorLine(t, ex), "IndexScan(e)", "%s: %s", name, ex.Plan)
		require.Equal(t, filter == nil, groupWise(iteratorLine(t, ex)), "%s: %s", name, ex.Plan)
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

// A range that is one group is sorted whole: its scan would read the range
// to its end, and the plan is the one it has without the group-wise sort.
// So is a range whose predicates exclude one another.
func TestSortGroup_OneGroupRange(t *testing.T) {
	const n, ties = 4096, 64
	coll, indexes := sgCollection(t, n, ties, nil, anystore.IndexInfo{Fields: []string{"m"}})
	for _, tc := range []struct {
		name   string
		filter string
		limit  uint
		group  bool
	}{
		{"one group", `{"m":{"$gte":3,"$lt":4}}`, 1, false},
		{"one group, between its neighbours", `{"m":{"$gt":2,"$lte":3}}`, 1, false},
		{"the last group of the index", `{"m":{"$gte":63}}`, 1, false},
		{"a limit past the range", `{"m":{"$gte":3,"$lt":5}}`, 2 * ties, false},
		{"predicates that exclude one another", `{"m":{"$gt":5,"$lt":2}}`, 1, false},
		{"two groups", `{"m":{"$gte":3,"$lt":5}}`, 1, true},
	} {
		mk := func() anystore.Query { return coll.Find(tc.filter).Sort("m", "name").Limit(tc.limit) }
		ex, err := mk().Explain(ctx)
		require.NoError(t, err, tc.name)
		assert.Equal(t, tc.group, groupWise(iteratorLine(t, ex)), "%s: %s", tc.name, ex.Plan)
		assert.Equal(t, tc.group, strings.Contains(ex.Plan, "[group]"), "%s: %s", tc.name, ex.Plan)
		assert.Equal(t, sgFullScan(t, mk, indexes), collectIdsString(t, mk()), tc.name)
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
			ranged bool
		}{
			{sort: sortArgs("s", "name")},
			{sort: sortArgs("-s", "name")},
			{sort: sortArgs("-s", "-name")},
			{filter: `{"s":{"$gte":"ab","$lt":"abc"}}`, sort: sortArgs("s", "name"), ranged: true},
			{filter: `{"s":{"$gte":"ab","$lt":"abc"}}`, sort: sortArgs("-s", "name"), ranged: true},
			{filter: `{"s":{"$gt":"ab","$lte":"ab\u0000c"}}`, sort: sortArgs("-s", "name"), ranged: true},
			{filter: `{"s":{"$ne":"ab\u0000"}}`, sort: sortArgs("s", "name")},
			{filter: `{"s":{"$ne":"ab\u0000"}}`, sort: sortArgs("-s", "-name")},
		} {
			matched, err := coll.Find(tc.filter).Count(ctx)
			require.NoError(t, err)
			for _, w := range [][2]uint{{40, 0}, {40, 130}, {1, 0}, {700, 0}} {
				name := fmt.Sprintf("index=%s filter=%v sort=%v limit=%d offset=%d", field, tc.filter, tc.sort, w[0], w[1])
				mk := func() anystore.Query { return sgWindow(coll.Find(tc.filter).Sort(tc.sort...), w) }
				q := mk().IndexHint(anystore.IndexHint{IndexName: field, Boost: 1_000_000_000})
				ex, err := q.Explain(ctx)
				require.NoError(t, err, name)
				line := iteratorLine(t, ex)
				// A window that holds every row is sorted whole. So is a
				// range the descending index rates at about its first
				// group: the plan then reads it whole.
				if !tc.ranged || field == "s" {
					assert.Equal(t, int(w[0]+w[1]) < matched, groupWise(line), "%s: %s", name, line)
				}
				assert.Equal(t, sgFullScan(t, mk, []string{field}), collectIdsString(t, q), "%s: %s", name, line)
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

// An index that holds a document under several keys orders no group: its
// rows are sorted whole, whatever plan reads them, and every plan returns
// what a full scan returns.
func TestSortGroup_MultiKey(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "multikey")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"tags"}}, anystore.IndexInfo{Fields: []string{"g", "tags"}}))
	require.NoError(t, coll.Insert(ctx, sgMultiKeyDocs(spRows)...))

	for _, tc := range []struct {
		name   string
		filter any
		sort   []any
		index  string
	}{
		{name: "unbounded ascending", sort: sortArgs("tags", "name"), index: "tags"},
		{name: "unbounded descending", sort: sortArgs("-tags", "name"), index: "tags"},
		{name: "upper bound ascending", filter: `{"tags":{"$lte":12}}`, sort: sortArgs("tags", "name"), index: "tags"},
		{name: "lower bound descending", filter: `{"tags":{"$gte":5}}`, sort: sortArgs("-tags", "name"), index: "tags"},
		{name: "range", filter: `{"tags":{"$gte":5,"$lte":12}}`, sort: sortArgs("tags", "name"), index: "tags"},
		{name: "compound, the scalar field first", sort: sortArgs("g", "name"), index: "g,tags"},
		{name: "compound, behind an equality", filter: `{"g":3}`, sort: sortArgs("tags", "name"), index: "g,tags"},
	} {
		for _, w := range [][2]uint{{50, 0}, {50, 20}, {300, 0}, {1, 0}} {
			name := fmt.Sprintf("%s limit=%d offset=%d", tc.name, w[0], w[1])
			mk := func() anystore.Query { return sgWindow(coll.Find(tc.filter).Sort(tc.sort...), w) }
			want := sgFullScan(t, mk, []string{"tags", "g,tags"})
			for _, q := range []anystore.Query{mk(), mk().IndexHint(anystore.IndexHint{IndexName: tc.index, Boost: 1_000_000_000})} {
				ex, err := q.Explain(ctx)
				require.NoError(t, err, name)
				line := iteratorLine(t, ex)
				assert.False(t, groupWise(line), "%s: %s", name, line)
				assert.Equal(t, want, collectIdsString(t, q), "%s: %s", name, line)
			}
		}
	}
}

// The proof is the index's, as it stands: one array among scalar documents
// ends the group-wise sort, and the rows stay those of a full scan.
func TestSortGroup_ProofLost(t *testing.T) {
	const n, ties = 2000, 5
	coll, indexes := sgCollection(t, n, ties, nil, anystore.IndexInfo{Fields: []string{"m"}})
	mk := func() anystore.Query { return coll.Find(nil).Sort("m", "name").Limit(20) }
	ex, err := mk().Explain(ctx)
	require.NoError(t, err)
	require.True(t, groupWise(iteratorLine(t, ex)), ex.Plan)
	assert.Equal(t, sgFullScan(t, mk, indexes), collectIdsString(t, mk()))

	require.NoError(t, coll.Insert(ctx, anyenc.MustParseJson(`{"id":"array","m":[900,-1],"name":"n"}`)))
	for _, q := range []anystore.Query{mk(), mk().IndexHint(anystore.IndexHint{IndexName: "m", Boost: 1_000_000_000})} {
		ex, err = q.Explain(ctx)
		require.NoError(t, err)
		assert.False(t, groupWise(iteratorLine(t, ex)), ex.Plan)
		got := collectIdsString(t, q)
		assert.Equal(t, sgFullScan(t, mk, indexes), got)
		assert.Equal(t, "array", got[0], "its least element sorts first")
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

// A $text query is planned on its own: an index that orders the leading
// sort fields feeds it no group-wise sort.
func TestSortGroup_Text(t *testing.T) {
	docs := spDocs()
	fx := newFixture(t)
	coll := spCollection(t, fx, "text", docs,
		anystore.IndexInfo{Kind: anystore.IndexKindFulltext, Fields: []string{"text"}},
		anystore.IndexInfo{Fields: []string{"a"}},
		anystore.IndexInfo{Fields: []string{"a", "b"}},
	)
	// Nor is an index's proof read for the sort's sake: a probe along the
	// compound index keeps the dedup stage of an index not known to be
	// scalar.
	probe := coll.Find(`{"$text":{"$search":"alpha"},"a":{"$gte":10}}`).Sort("a", "name").Limit(10).
		IndexHint(anystore.IndexHint{IndexName: "a,b", Boost: 1_000_000_000})
	ex, err := probe.Explain(ctx)
	require.NoError(t, err)
	line := iteratorLine(t, ex)
	require.Contains(t, line, "IndexScan(a,b)", ex.Plan)
	assert.Contains(t, line, "Dedup(docid)", ex.Plan)
	assert.False(t, groupWise(line), ex.Plan)
	for _, tc := range []sgCase{
		{filter: `{"$text":{"$search":"alpha"}}`, sort: sortArgs("a", "name"),
			keep:  func(d spDoc) bool { return d.text == "alpha" },
			order: func(x, y spDoc) int { return cmp.Or(cmp.Compare(x.a, y.a), cmp.Compare(x.name, y.name)) }},
		{filter: `{"$text":{"$search":"alpha"},"a":{"$gt":30}}`, sort: sortArgs("-a", "name"),
			keep:  func(d spDoc) bool { return d.text == "alpha" && d.a > 30 },
			order: func(x, y spDoc) int { return cmp.Or(cmp.Compare(y.a, x.a), cmp.Compare(x.name, y.name)) }},
	} {
		tc.windows = [][2]uint{{7, 0}, {5, 0}, {10, 3}}
		sgCheck(t, coll, docs, tc)
	}
}

// An aggregation's pushed $sort reads the index's groups under a pushed
// $limit, with or without a $match; without a limit it is sorted whole.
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
		if tc.limit > 0 {
			assert.Contains(t, line, "IndexScan(a)", tc.pipeline)
		}
		assert.Equal(t, tc.limit > 0, groupWise(line), "%s: %s", tc.pipeline, line)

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
		assert.Equal(t, w[0] > 0 && int(w[0]+w[1]) < len(docs), strings.HasPrefix(line, "IndexScan(a,b)") && groupWise(line), line)
		assert.Equal(t, sgWant(docs, nil, func(x, y spDoc) int {
			return cmp.Or(cmp.Compare(x.a, y.a), cmp.Compare(y.b, x.b), cmp.Compare(x.name, y.name))
		}, w[0], w[1]), collectIdsString(t, q), "limit=%d offset=%d", w[0], w[1])
	}
}

// A group-wise sort reads its index while its rows are yielded, over the
// proof that the index holds one entry per document, and a write through the
// reading transaction can end that proof between two rows. A query read
// inside a write transaction sorts whole: an array written behind the open
// iterator neither repeats a row nor moves one out of its place.
func TestSortGroup_WriteTxSortsWhole(t *testing.T) {
	for _, tc := range []struct {
		name   string
		index  []string
		docs   []string
		update string
		want   []string
	}{
		// The index holds d1 twice once its h is an array: a scan that
		// drops no duplicate would yield it twice within the limit.
		{"a second entry of a row", []string{"g", "h"},
			[]string{`{"id":"d1","g":0,"h":1,"t":0}`, `{"id":"d2","g":0,"h":2,"t":1}`},
			`{"id":"d1","g":0,"h":[0,1],"t":0}`, []string{"d1", "d2"}},
		// d2 keeps an entry in group 2 and gains one in group 3: read at
		// the edge of the two it would be sorted into neither.
		{"a row at a group's edge", []string{"g"},
			[]string{`{"id":"d1","g":1,"t":10}`, `{"id":"d2","g":2,"t":0}`, `{"id":"d3","g":2,"t":-1}`},
			`{"id":"d2","g":[2,3],"t":0}`, []string{"d1", "d3"}},
	} {
		fx := newFixture(t)
		coll, err := fx.CreateCollection(ctx, "writetx")
		require.NoError(t, err)
		require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: tc.index}))
		var docs []*anyenc.Value
		for _, d := range tc.docs {
			docs = append(docs, anyenc.MustParseJson(d))
		}
		// Groups behind them, for a limit to leave unread.
		for i := range 600 {
			docs = append(docs, anyenc.MustParseJson(fmt.Sprintf(`{"id":"f%03d","g":%d,"h":%d,"t":%d}`, i, 10+i/3, i%3, i)))
		}
		require.NoError(t, coll.Insert(ctx, docs...))
		mk := func() anystore.Query { return coll.Find(nil).Sort("g", "t").Limit(2) }

		// Read on its own, the query sorts in groups.
		ex, err := mk().Explain(ctx)
		require.NoError(t, err, tc.name)
		require.True(t, groupWise(iteratorLine(t, ex)), "%s: %s", tc.name, ex.Plan)

		tx, err := fx.WriteTx(ctx)
		require.NoError(t, err, tc.name)
		ex, err = mk().Explain(tx.Context())
		require.NoError(t, err, tc.name)
		assert.False(t, groupWise(iteratorLine(t, ex)), "%s: %s", tc.name, ex.Plan)
		assert.NotContains(t, ex.Plan, "[group]", tc.name)
		it, err := mk().Iter(tx.Context())
		require.NoError(t, err, tc.name)
		assert.False(t, groupWise(fmt.Sprint(it)), "%s: %s", tc.name, it)
		require.NoError(t, coll.UpdateOne(tx.Context(), anyenc.MustParseJson(tc.update)), tc.name)
		var got []string
		for it.Next() {
			d, err := it.Doc()
			require.NoError(t, err, tc.name)
			got = append(got, d.Value().GetString("id"))
		}
		require.NoError(t, it.Err(), tc.name)
		require.NoError(t, it.Close())
		assert.Equal(t, tc.want, got, tc.name)
		require.NoError(t, tx.Rollback())
	}
}

// A bounded write collects the ids of its window before its first write, so
// its plan sorts in groups inside a write transaction as well: it fetches
// the window's groups, not the collection.
func TestSortGroup_BoundedWriteInWriteTx(t *testing.T) {
	const n, ties = 4000, 5
	fx := newFixture(t)
	coll, _ := sgCollectionIn(t, fx, n, ties, nil, anystore.IndexInfo{Fields: []string{"m"}})
	want := collectIdsString(t, coll.Find(nil).Sort("m", "name").Limit(50))
	qplannerEnableCounters(t) // process-global: this test must not run in parallel

	tx, err := fx.WriteTx(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	pipeperf.Reset()
	res, err := coll.Find(nil).Sort("m", "name").Limit(50).Update(tx.Context(), `{"$set":{"hit":true}}`)
	require.NoError(t, err)
	require.Equal(t, 50, res.Modified)
	// Fetched through the index, and no further than the window's groups.
	fetched := qplannerSnapshot().Planner.FetchYields
	assert.GreaterOrEqual(t, fetched, uint64(50))
	assert.LessOrEqual(t, fetched, uint64(50+ties), "fetched %d rows", fetched)
	it, err := coll.Find(`{"hit":true}`).Sort("m", "name").Iter(tx.Context())
	require.NoError(t, err)
	var hit []string
	for it.Next() {
		d, err := it.Doc()
		require.NoError(t, err)
		hit = append(hit, d.Value().GetString("id"))
	}
	require.NoError(t, it.Err())
	require.NoError(t, it.Close())
	assert.Equal(t, want, hit)
}

// A sort field reads the document along its path. One named like an indexed
// field that reads another key is not that index's: the literal key "a.b" is
// not the b of a, and its rows are not that index's groups.
func TestSortGroup_SortPathIsNotTheIndexPath(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "path")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"a.b"}}))
	docs := []*anyenc.Value{
		anyenc.MustParseJson(`{"id":"A","a":{"b":1},"a.b":9,"name":"x"}`),
		anyenc.MustParseJson(`{"id":"Z","a":{"b":2},"a.b":0,"name":"y"}`),
	}
	// Groups behind the two, by either key.
	for i := range 600 {
		docs = append(docs, anyenc.MustParseJson(fmt.Sprintf(`{"id":"f%03d","a":{"b":%d},"a.b":%d,"name":"n%03d"}`, i, 10+i/3, 10+i/3, i)))
	}
	require.NoError(t, coll.Insert(ctx, docs...))
	useIndex := anystore.IndexHint{IndexName: "a.b", Boost: 1_000_000_000}

	literal := coll.Find(nil).Sort(&query.SortField{Field: "a.b", Path: []string{"a.b"}}, "name").Limit(1).IndexHint(useIndex)
	ex, err := literal.Explain(ctx)
	require.NoError(t, err)
	assert.False(t, groupWise(iteratorLine(t, ex)), ex.Plan)
	assert.Equal(t, []string{"Z"}, collectIdsString(t, literal))

	// The nested path is the index's.
	nested := coll.Find(nil).Sort("a.b", "name").Limit(1)
	ex, err = nested.Explain(ctx)
	require.NoError(t, err)
	line := iteratorLine(t, ex)
	assert.True(t, strings.HasPrefix(line, "IndexScan(a.b)") && groupWise(line), ex.Plan)
	assert.Equal(t, []string{"A"}, collectIdsString(t, nested))
}

// A filter key reads the document along its path as well. The literal key
// "a.b" is matched to the index on the b of a by its name, and its bounds
// are no bounds on that path: a scan that took its entries for the filter's
// rows would begin behind the rows that sort first.
func TestSortGroup_FilterKeyIsNotTheIndexPath(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "filterpath")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"a.b"}}))
	var docs []*anyenc.Value
	for i := range 600 {
		docs = append(docs, anyenc.MustParseJson(fmt.Sprintf(`{"id":"d%03d","a":{"b":%d},"a.b":1,"rank":%d}`, i, i/3, 600-i)))
	}
	require.NoError(t, coll.Insert(ctx, docs...))

	// Every document holds the literal key at 1; the b of a begins at 0.
	literal := coll.Find(query.Key{Path: []string{"a.b"}, Filter: query.NewComp(query.CompOpGte, 1)}).Sort("a.b", "rank").Limit(1)
	ex, err := literal.Explain(ctx)
	require.NoError(t, err)
	assert.False(t, groupWise(iteratorLine(t, ex)), ex.Plan)
	assert.NotContains(t, ex.Plan, "[group]")
	assert.Equal(t, []string{"d002"}, collectIdsString(t, literal))

	// The same bound on the nested path is the index's: its scan begins at
	// the first group the bound holds.
	nested := coll.Find(`{"a.b":{"$gte":1}}`).Sort("a.b", "rank").Limit(1)
	ex, err = nested.Explain(ctx)
	require.NoError(t, err)
	line := iteratorLine(t, ex)
	assert.True(t, strings.HasPrefix(line, "IndexScan(a.b)") && groupWise(line), ex.Plan)
	assert.Equal(t, []string{"d005"}, collectIdsString(t, nested))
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
// field. A scan reads each key whole: the candidate is priced with the keys'
// pages, which here cost more than the collection.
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
	require.True(t, strings.HasPrefix(iteratorLine(t, ex), "FullScan"), ex.Plan)
	// Located all the same: the first group.
	require.Equal(t, []float64{ties}, estRows(t, ex, "(g,blob)[group]"), ex.Plan)
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	for range 8 {
		_, err := mk().Explain(ctx)
		require.NoError(t, err)
	}
	runtime.ReadMemStats(&after)
	assert.Less(t, (after.TotalAlloc-before.TotalAlloc)/8, uint64(size/4), "an Explain reads no key past its leaf")
	assert.Equal(t, []string{fmt.Sprintf("d%02d", ties-1)}, collectIdsString(t, mk()))
	// Asked for, the group-wise plan fetches the first group alone.
	hinted := mk().IndexHint(anystore.IndexHint{IndexName: "g,blob", Boost: 1_000_000})
	ex, err = hinted.Explain(ctx)
	require.NoError(t, err)
	line := iteratorLine(t, ex)
	require.True(t, strings.HasPrefix(line, "IndexScan(g,blob)") && groupWise(line), ex.Plan)
	pipeperf.Reset()
	assert.Equal(t, []string{fmt.Sprintf("d%02d", ties-1)}, collectIdsString(t, hinted))
	assert.LessOrEqual(t, qplannerSnapshot().Planner.FetchYields, uint64(ties))
}

// A long field behind the grouping one: a group-wise scan reads every key
// whole, and the plan prices each key of its scan that spills from its leaf,
// by its length. A first group that holds enough of them costs more than the
// collection, and the plan is the one it has without the group-wise sort.
// The same documents with short values in that field show what the keys
// alone decide.
func TestSortGroup_LongTrailingField(t *testing.T) {
	fx := newFixture(t)
	all := func(int) bool { return true }
	for _, tc := range []struct {
		name    string
		n       int
		payload int
		heavy   int            // documents of the first group
		long    func(int) bool // those of them that hold the payload
		group   bool
		short   bool // group-wise with short values in the field
	}{
		{"keys that spill", 1024, 6000, 256, all, false, true},
		{"a few long keys", 1024, 24000, 8, all, true, true},
		{"more of them", 1024, 24000, 64, all, false, true},
		// Keys just longer than their leaf holds are the dearest for their
		// length. The price keeps the full scan for a first group of them
		// that is no faster group-wise, and the group-wise plan for a
		// shorter one.
		{"keys just over a leaf", 1024, 4100, 128, all, false, true},
		{"fewer of them", 1024, 4100, 96, all, true, true},
		// The plan measures the keys of its scan, not those alone it reads to
		// locate it: the group's first, last and a few between are short.
		{"long keys between short ones", 1024, 6000, 256, func(i int) bool { return i >= 65 && i < 160 }, false, true},
		// Of a scan longer than it reads key by key it reads keys all along:
		// these lie behind its first 1024 entries.
		{"long keys far into the scan", 4000, 6000, 1500, func(i int) bool { return i >= 1100 }, false, true},
		// A group that costs more than the collection without its keys.
		{"a group that loses without its keys", 1024, 8000, 900, all, false, false},
	} {
		for _, short := range []bool{false, true} {
			name, payload, group := tc.name, tc.payload, tc.group
			if short {
				name, payload, group = name+", short", 16, tc.short
			}
			coll, err := fx.CreateCollection(ctx, "trailing_"+strings.NewReplacer(" ", "_", ",", "").Replace(name))
			require.NoError(t, err)
			require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"a", "payload"}}))
			pad := strings.Repeat("p", payload)
			var vals []*anyenc.Value
			for i := range tc.n {
				a, p := i, ""
				if i < tc.heavy {
					// In the order of the ids within the group.
					if a, p = 0, fmt.Sprintf("%04d", i); tc.long(i) {
						p += pad
					}
				}
				vals = append(vals, anyenc.MustParseJson(fmt.Sprintf(`{"id":"d%04d","a":%d,"payload":"%s","z":%d}`, i, a, p, tc.n-i)))
			}
			for start := 0; start < tc.n; start += 128 {
				require.NoError(t, coll.Insert(ctx, vals[start:min(start+128, tc.n)]...))
			}
			// As a scan of the whole index, and as a seek into a range of it.
			for _, filter := range []any{nil, `{"a":{"$gte":0}}`} {
				mk := func() anystore.Query { return coll.Find(filter).Sort("a", "z").Limit(1) }
				ex, err := mk().Explain(ctx)
				require.NoError(t, err, name)
				assert.Equal(t, group, groupWise(iteratorLine(t, ex)), "%s %v: %s", name, filter, ex.Plan)
				// Located either way: the first group, to the entry that ends
				// it, or rated by the statistics where it is too long to count.
				for _, est := range estRows(t, ex, "(a,payload)[group]") {
					assert.InEpsilon(t, float64(tc.heavy), est, 0.01, "%s %v: %s", name, filter, ex.Plan)
				}
				assert.Contains(t, ex.Plan, "(a,payload)[group]", "%s %v", name, filter)
				// The plan that pays for long keys says so.
				assert.Equal(t, group && payload > 4096, strings.Contains(ex.Plan, "keys="), "%s %v: %s", name, filter, ex.Plan)
				assert.Equal(t, []string{fmt.Sprintf("d%04d", tc.heavy-1)}, collectIdsString(t, mk()), "%s %v", name, filter)
			}
		}
	}
}

// A grouping value longer than a leaf: the entry the plan locates shows no
// group end, so nothing shows the scan ends before its range does, and the
// range is sorted whole whatever the statistics rate its groups at.
func TestSortGroup_LongGroupingValue(t *testing.T) {
	const ties = 4
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "longvalue")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"a"}}))
	long := "a" + strings.Repeat("x", 6000)
	var vals []*anyenc.Value
	for i := range 24 {
		a := long
		if i >= ties {
			a = fmt.Sprintf("b%03d", i)
		}
		vals = append(vals, anyenc.MustParseJson(fmt.Sprintf(`{"id":"d%02d","a":"%s","z":%d}`, i, a, 24-i)))
	}
	require.NoError(t, coll.Insert(ctx, vals...))
	for _, limit := range []uint{1, ties + 1} {
		mk := func() anystore.Query { return coll.Find(`{"a":{"$gte":"a","$lt":"b"}}`).Sort("a", "z").Limit(limit) }
		ex, err := mk().Explain(ctx)
		require.NoError(t, err)
		assert.False(t, groupWise(iteratorLine(t, ex)), "limit=%d: %s", limit, ex.Plan)
		assert.NotContains(t, ex.Plan, "[group]", "limit=%d", limit)
		assert.Equal(t, sgFullScan(t, mk, []string{"a"}), collectIdsString(t, mk()), "limit=%d", limit)
	}
}

// A key inside a key reads on from the value the outer one found: a.a here,
// which no document holds, so every document passes the $ne. Its bounds are
// those of a, which would pass over the document whose a is 0: the plan
// sorts whole, and a read, an update and a delete take that document.
func TestSortGroup_KeyInsideAKey(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "keyinkey")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"a"}}))
	var vals []*anyenc.Value
	for i := range 501 {
		vals = append(vals, anyenc.MustParseJson(fmt.Sprintf(`{"id":"d%03d","a":%d,"rank":0}`, i, i)))
	}
	require.NoError(t, coll.Insert(ctx, vals...))
	inner := query.Key{Path: []string{"a"}, Filter: query.NewComp(query.CompOpNe, 0)}
	mk := func() anystore.Query {
		return coll.Find(query.Key{Path: []string{"a"}, Filter: inner}).Sort("a", "rank").Limit(1)
	}
	ex, err := mk().Explain(ctx)
	require.NoError(t, err)
	assert.False(t, groupWise(iteratorLine(t, ex)), ex.Plan)
	assert.NotContains(t, ex.Plan, "[group]")
	assert.Equal(t, []string{"d000"}, collectIdsString(t, mk()))

	res, err := mk().Update(ctx, `{"$set":{"hit":true}}`)
	require.NoError(t, err)
	require.Equal(t, 1, res.Modified)
	assert.Equal(t, []string{"d000"}, collectIdsString(t, coll.Find(`{"hit":true}`)))
	res, err = mk().Delete(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, res.Modified)
	assert.Equal(t, []string{"d001"}, collectIdsString(t, coll.Find(nil).Sort("a").Limit(1)))

	// Deeper, behind a pointer, or under another filter than a comparison,
	// what a key holds is no bounds of the index path either.
	gt := func() query.Filter { return query.NewComp(query.CompOpGt, 3) }
	for name, f := range map[string]query.Filter{
		"three deep":      query.Key{Path: []string{"a"}, Filter: query.Key{Path: []string{"a"}, Filter: query.Key{Path: []string{"a"}, Filter: gt()}}},
		"a pointer":       &query.Key{Path: []string{"a"}, Filter: gt()},
		"a pointer in it": query.Key{Path: []string{"a"}, Filter: &query.Key{Path: []string{"a"}, Filter: gt()}},
		"an or":           query.Key{Path: []string{"a"}, Filter: query.Or{query.NewComp(query.CompOpLt, 3), query.NewComp(query.CompOpGt, 9)}},
		"a not":           query.Key{Path: []string{"a"}, Filter: query.Not{Filter: gt()}},
		"an exists":       query.Key{Path: []string{"a"}, Filter: query.Exists{}},
		"an empty $in":    query.MustParseCondition(`{"a":{"$gt":3,"$in":[]}}`),
		"a null bound":    query.MustParseCondition(`{"a":{"$gt":3,"$lt":null}}`),
	} {
		ex, err := coll.Find(f).Sort("a", "rank").Limit(1).Explain(ctx)
		require.NoError(t, err, name)
		assert.NotContains(t, ex.Plan, "[group]", name)
	}

	// The same $ne on the field itself is the index's bounds.
	plain := coll.Find(`{"a":{"$ne":1}}`).Sort("a", "rank").Limit(1)
	ex, err = plain.Explain(ctx)
	require.NoError(t, err)
	assert.True(t, groupWise(iteratorLine(t, ex)), ex.Plan)
	assert.Equal(t, []string{"d002"}, collectIdsString(t, plain))
}

// Rows with equal sort keys come in the order of the plan that serves them:
// by the rest of the index's key from an index that orders the whole sort,
// by id from one whose groups are sorted, as from a full scan. A bounded
// write follows its plan.
func TestSortGroup_TieOrder(t *testing.T) {
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "ties")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"g"}}))
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"g", "t", "z"}}))
	require.NoError(t, coll.Insert(ctx,
		anyenc.MustParseJson(`{"id":"d0","g":0,"t":0,"z":1}`),
		anyenc.MustParseJson(`{"id":"d1","g":0,"t":0,"z":0}`),
		anyenc.MustParseJson(`{"id":"d2","g":1,"t":0,"z":0}`),
	))
	mk := func(index string) anystore.Query {
		return coll.Find(nil).Sort("g", "t").Limit(1).IndexHint(anystore.IndexHint{IndexName: index, Boost: 100})
	}
	ex, err := mk("g,t,z").Explain(ctx)
	require.NoError(t, err)
	line := iteratorLine(t, ex)
	require.True(t, strings.HasPrefix(line, "IndexScan(g,t,z)") && !groupWise(line), ex.Plan)
	assert.Equal(t, []string{"d1"}, collectIdsString(t, mk("g,t,z")))

	ex, err = mk("g").Explain(ctx)
	require.NoError(t, err)
	line = iteratorLine(t, ex)
	require.True(t, strings.HasPrefix(line, "IndexScan(g)") && groupWise(line), ex.Plan)
	assert.Equal(t, []string{"d0"}, collectIdsString(t, mk("g")))
	assert.Equal(t, []string{"d0"}, sgFullScan(t, func() anystore.Query { return coll.Find(nil).Sort("g", "t").Limit(1) }, []string{"g", "g,t,z"}))

	res, err := mk("g").Update(ctx, `{"$set":{"hit":true}}`)
	require.NoError(t, err)
	require.Equal(t, 1, res.Modified)
	assert.Equal(t, []string{"d0"}, collectIdsString(t, coll.Find(`{"hit":true}`)))
}

// A group-wise scan weighed against its own index sorted whole is not charged
// for its long keys: that plan reads each of them, and more. Weighed against
// another index it is.
func TestSortGroup_LongKeysOfTheSameIndex(t *testing.T) {
	fx := newFixture(t)
	long := strings.Repeat("p", 6000)
	docs := func() (vals []*anyenc.Value) {
		for i := range 12 {
			vals = append(vals, anyenc.MustParseJson(fmt.Sprintf(`{"id":"d%02d","g":%d,"p":"%02d%s","q":%d,"z":%d}`, i, i/2, i, long, i, 12-i)))
		}
		return vals
	}
	const filter = `{"g":{"$gte":0}}`

	one, err := fx.CreateCollection(ctx, "samekeys")
	require.NoError(t, err)
	require.NoError(t, one.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"g", "p"}}))
	require.NoError(t, one.Insert(ctx, docs()...))
	mk := func() anystore.Query { return one.Find(filter).Sort("g", "z").Limit(1) }
	ex, err := mk().Explain(ctx)
	require.NoError(t, err)
	// The plan to beat is a seek of the same index.
	require.Contains(t, ex.Plan, "IndexSeek(g,p) ", ex.Plan)
	assert.Contains(t, chosenCandidate(t, ex), "IndexSeek(g,p)[group]", ex.Plan)
	assert.NotContains(t, ex.Plan, "keys=")
	assert.Equal(t, []string{"d01"}, collectIdsString(t, mk()))

	// A hint makes a seek of (g,q) the plan to beat: (g,p), priced first by
	// its name, pays for its keys against it and loses.
	two, err := fx.CreateCollection(ctx, "otherkeys")
	require.NoError(t, err)
	require.NoError(t, two.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"g", "p"}}, anystore.IndexInfo{Fields: []string{"g", "q"}}))
	require.NoError(t, two.Insert(ctx, docs()...))
	mk = func() anystore.Query {
		return two.Find(filter).IndexHint(anystore.IndexHint{IndexName: "g,q", Boost: 3}).Sort("g", "z").Limit(1)
	}
	ex, err = mk().Explain(ctx)
	require.NoError(t, err)
	assert.Contains(t, chosenCandidate(t, ex), "IndexSeek(g,q)[group]", ex.Plan)
	assert.Contains(t, ex.Plan, "IndexSeek(g,p)[group]", ex.Plan)
	assert.Equal(t, []string{"d01"}, collectIdsString(t, mk()))
}

// Several indexes that order the sort's first field are priced lowest name
// first, each located that could beat the best plan so far by more than
// locating it costs: the plan is the same in whatever order the indexes were
// made. Weighed against a full scan each pays for its keys, and the plan is
// the one whose keys cost the least.
func TestSortGroup_SeveralIndexes(t *testing.T) {
	fx := newFixture(t)
	long := strings.Repeat("p", 24000)
	for _, tc := range []struct {
		name    string
		indexes [][]string
		per     int // documents of one g
		filter  any
		sort    []any
		want    string // the index of the plan
		listed  []string
		first   string
	}{
		// The keys of g,p hold the long field.
		{"long keys", [][]string{{"g", "p"}, {"g", "q"}}, 4, nil, sortArgs("g", "z"), "g,q", []string{"(g,p)[group]", "(g,q)[group]"}, "d03"},
		// g,p orders both fields, and the long one is part of its groups:
		// nothing shows where they end.
		{"a long grouping value", [][]string{{"g", "p"}, {"g"}}, 4, nil, sortArgs("g", "p", "z"), "g", []string{"(g)[group]"}, "d00"},
		// Five that read the same two entries: the first is located, and
		// none of the others could beat it by a locating.
		{"the same scan", [][]string{{"g"}, {"g", "q"}, {"g", "r"}, {"g", "s"}, {"g", "t"}}, 1, nil, sortArgs("g", "z"), "g", []string{"(g)[group]"}, "d00"},
		// The same under bounds.
		{"the same seek", [][]string{{"g"}, {"g", "q"}, {"g", "r"}, {"g", "s"}, {"g", "t"}}, 1, `{"g":{"$gte":0}}`, sortArgs("g", "z"), "g", []string{"(g)[group]"}, "d00"},
	} {
		for _, flip := range []bool{false, true} {
			coll, err := fx.CreateCollection(ctx, fmt.Sprintf("several_%s_%v", strings.ReplaceAll(tc.name, " ", "_"), flip))
			require.NoError(t, err)
			for i := range tc.indexes {
				if flip {
					i = len(tc.indexes) - 1 - i
				}
				require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: tc.indexes[i]}))
			}
			var vals []*anyenc.Value
			for i := range 64 {
				vals = append(vals, anyenc.MustParseJson(fmt.Sprintf(`{"id":"d%02d","g":%d,"p":"%04d%s","q":%d,"r":%d,"s":%d,"t":%d,"z":%d}`, i, i/tc.per, i, long, i, i, i, i, 64-i)))
			}
			require.NoError(t, coll.Insert(ctx, vals...))
			q := coll.Find(tc.filter).Sort(tc.sort...).Limit(1)
			ex, err := q.Explain(ctx)
			require.NoError(t, err)
			line := iteratorLine(t, ex)
			assert.True(t, strings.HasPrefix(line, "IndexScan("+tc.want+")") && groupWise(line), "%s flip=%v: %.1500s", tc.name, flip, ex.Plan)
			assert.Equal(t, len(tc.listed), strings.Count(ex.Plan, "[group]"), "%s flip=%v: %.1500s", tc.name, flip, ex.Plan)
			for _, name := range tc.listed {
				assert.Contains(t, ex.Plan, name, "%s flip=%v", tc.name, flip)
			}
			assert.Equal(t, []string{tc.first}, collectIdsString(t, q), "%s flip=%v", tc.name, flip)
		}
	}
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

// Bounds that reach a field behind the grouping ones pin those: each bound
// lies inside one group. The pieces of a $ne are one group, and a range
// under each of two points is two: their rows are sorted whole.
func TestSortGroup_BoundsBehindTheGroup(t *testing.T) {
	const first = 999
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "pieces")
	require.NoError(t, err)
	// The index on b rates the $ne: every document matches.
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"b"}}, anystore.IndexInfo{Fields: []string{"g", "b"}}))
	var vals []*anyenc.Value
	for i := range first {
		vals = append(vals, anyenc.MustParseJson(fmt.Sprintf(`{"id":"d%04d","g":0,"b":1,"k":%d}`, i, first-i)))
	}
	vals = append(vals, anyenc.MustParseJson(`{"id":"e0","g":0,"b":2,"k":-1}`), anyenc.MustParseJson(`{"id":"e1","g":1,"b":1,"k":-2}`))
	for i := range first {
		vals = append(vals,
			anyenc.MustParseJson(fmt.Sprintf(`{"id":"h%04d","g":%d,"b":%d,"k":%d}`, i, 2+i/3, i%3, i)),
			anyenc.MustParseJson(fmt.Sprintf(`{"id":"j%04d","g":1,"b":1,"k":%d}`, i, i)))
	}
	require.NoError(t, coll.Insert(ctx, vals...))
	for _, tc := range []struct {
		name   string
		filter string
		limit  uint
		first  string
	}{
		{"the pieces of one group", `{"g":0,"b":{"$ne":1.5}}`, 10, "e0"},
		{"the pieces of one group, read through", `{"g":0,"b":{"$ne":1.5}}`, first + 1, "e0"},
		{"a range under each of two points", `{"g":{"$in":[0,1]},"b":{"$gt":0}}`, 2, "e0"},
	} {
		mk := func() anystore.Query { return coll.Find(tc.filter).Sort("g", "k").Limit(tc.limit) }
		seek := mk().IndexHint(anystore.IndexHint{IndexName: "g,b", Boost: 1_000_000_000})
		ex, err := seek.Explain(ctx)
		require.NoError(t, err, tc.name)
		line := iteratorLine(t, ex)
		assert.Contains(t, line, "(g,b)", "%s: %s", tc.name, ex.Plan)
		assert.False(t, groupWise(line), "%s: %s", tc.name, ex.Plan)
		assert.NotContains(t, ex.Plan, "[group]", tc.name)
		want := sgFullScan(t, mk, []string{"g,b", "b"})
		require.Len(t, want, int(tc.limit), tc.name)
		assert.Equal(t, tc.first, want[0], tc.name)
		assert.Equal(t, want, collectIdsString(t, seek), tc.name)
	}
	// A range of the grouping field itself leaves its groups whole.
	ranged := coll.Find(`{"g":{"$gte":2}}`).Sort("g", "k").Limit(2)
	ex, err := ranged.Explain(ctx)
	require.NoError(t, err)
	assert.True(t, groupWise(iteratorLine(t, ex)), ex.Plan)
	// So does a range under each of two points once the sort shares its
	// field with the index: two ranges of whole groups, read in order. The
	// second window ends on the last row of the first.
	for _, limit := range []uint{2, first + 1} {
		mk := func() anystore.Query {
			return coll.Find(`{"g":{"$in":[0,1]},"b":{"$gt":0}}`).Sort("g", "b", "k").Limit(limit)
		}
		seek := mk().IndexHint(anystore.IndexHint{IndexName: "g,b", Boost: 1_000_000_000})
		ex, err = seek.Explain(ctx)
		require.NoError(t, err)
		if limit == 2 {
			assert.True(t, groupWise(iteratorLine(t, ex)), ex.Plan)
		}
		want := sgFullScan(t, mk, []string{"g,b", "b"})
		require.Len(t, want, int(limit))
		assert.Equal(t, want, collectIdsString(t, seek), "limit %d: %s", limit, ex.Plan)
	}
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

// Primary-key bounds keep the sort whole: the lookups by key stay the plan,
// whatever the index is boosted by.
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
		mk := func() anystore.Query { return coll.Find(filter).Sort("m", "name").Limit(3) }
		for _, q := range []anystore.Query{mk(), mk().IndexHint(anystore.IndexHint{IndexName: "m", Boost: 1_000_000_000})} {
			ex, err := q.Explain(ctx)
			require.NoError(t, err)
			line := iteratorLine(t, ex)
			assert.True(t, strings.HasPrefix(line, "FullScan[idBounds="), "%s: %s", filter, ex.Plan)
			assert.False(t, groupWise(line), "%s: %s", filter, ex.Plan)
			assert.Equal(t, sgReference(t, docs, filter, sortArgs("m", "name"), [2]uint{3, 0}), collectIdsString(t, q), filter)
		}
	}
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

// A scan that enters its bound at a value longer than a leaf begins with that
// value's group or behind it, as the bound has it, in both directions: the
// plan sorts in groups where the scan begins behind it.
func TestSortGroup_LongEntryEdge(t *testing.T) {
	const heavy, side = 800, 800
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "longentry")
	require.NoError(t, err)
	require.NoError(t, coll.EnsureIndex(ctx, anystore.IndexInfo{Fields: []string{"g"}}))
	long := "m" + strings.Repeat("G", 5000)
	var vals []*anyenc.Value
	for i := range heavy + 2*side {
		g := long
		switch {
		case i >= heavy+side:
			g = fmt.Sprintf("z%04d", i) // above the long value
		case i >= heavy:
			g = fmt.Sprintf("a%04d", i) // below it
		}
		vals = append(vals, anyenc.MustParseJson(fmt.Sprintf(`{"id":"d%04d","g":"%s","k":%d}`, i, g, 4000-i)))
	}
	for start := 0; start < len(vals); start += 100 {
		require.NoError(t, coll.Insert(ctx, vals[start:start+100]...))
	}
	qplannerEnableCounters(t)
	for _, tc := range []struct {
		name   string
		filter string
		sort   []any
		group  bool // the plan sorts in groups
		whole  bool // the scan begins with the long value's group, and reads it whole
	}{
		// A key whose leaf holds its grouping value in part does not show
		// where its group ends: a scan that begins with the long value is
		// rated to read its range, and sorts whole.
		{"backwards from an inclusive end", fmt.Sprintf(`{"g":{"$lte":"%s"}}`, long), sortArgs("-g", "k"), false, true},
		{"backwards from an exclusive end", fmt.Sprintf(`{"g":{"$lt":"%s"}}`, long), sortArgs("-g", "k"), true, false},
		{"forwards from an inclusive start", fmt.Sprintf(`{"g":{"$gte":"%s"}}`, long), sortArgs("g", "k"), false, true},
		{"forwards from an exclusive start", fmt.Sprintf(`{"g":{"$gt":"%s"}}`, long), sortArgs("g", "k"), true, false},
	} {
		mk := func() anystore.Query { return coll.Find(tc.filter).Sort(tc.sort...).Limit(1) }
		q := mk().IndexHint(anystore.IndexHint{IndexName: "g", Boost: 1_000_000_000})
		ex, err := q.Explain(ctx)
		require.NoError(t, err, tc.name)
		require.Equal(t, tc.group, groupWise(iteratorLine(t, ex)), "%s: %s", tc.name, ex.Plan)
		pipeperf.Reset()
		got := collectIdsString(t, q)
		fetched := qplannerSnapshot().Planner.FetchYields
		assert.Equal(t, sgFullScan(t, mk, []string{"g"}), got, tc.name)
		switch {
		case !tc.group:
			assert.Equal(t, uint64(heavy+side), fetched, tc.name)
		case tc.whole:
			assert.Equal(t, uint64(heavy), fetched, tc.name)
		default:
			assert.LessOrEqual(t, fetched, uint64(2), tc.name)
		}
		for _, est := range estRows(t, ex, "(g)[group]") {
			if tc.whole {
				// The mean group of an entry.
				assert.GreaterOrEqual(t, est, float64(heavy*heavy/(heavy+2*side)), "%s: %s", tc.name, ex.Plan)
			} else {
				assert.LessOrEqual(t, est, 4.0, "%s: %s", tc.name, ex.Plan)
			}
		}
	}
}

// Pricing a candidate pads a view of its bounds. The endpoint a scan leaves
// its bound at is not copied, whatever its length; the one it enters at is
// padded as the scan pads it.
func TestSortGroup_PlanCopiesNoBounds(t *testing.T) {
	const n = 4000
	// Half the values sort under a megabyte of "a", and half above it.
	coll, _ := sgCollection(t, n, 1, func(i int) string {
		if i%2 == 0 {
			return fmt.Sprintf(`,"s":"A%04d"`, i)
		}
		return fmt.Sprintf(`,"s":"b%04d"`, i)
	}, anystore.IndexInfo{Fields: []string{"s"}})
	megabyte := strings.Repeat("a", 1<<20)
	from := `{"s":{"$gte":"` + megabyte + `"}}`
	upTo := `{"s":{"$lte":"` + megabyte + `"}}`
	rejected := anystore.IndexHint{IndexName: "s", Boost: -1_000_000_000}
	for _, tc := range []struct {
		name    string
		q       anystore.Query
		located bool
		copies  int // megabytes the open copies
	}{
		// A start is seeked as it is, in either direction.
		{"left at the long start", coll.Find(from).Sort("-s", "name").Limit(1), true, 0},
		{"entered at the long start", coll.Find(from).Sort("s", "name").Limit(1), true, 0},
		// An end is padded by the scan that runs, and where the candidate
		// is located when the scan enters at it.
		{"entered at the long end", coll.Find(upTo).Sort("-s", "name").Limit(1), true, 2},
		{"left at the long end", coll.Find(upTo).Sort("s", "name").Limit(1), true, 1},
		// A candidate that cannot win is not located, and copies nothing.
		{"not located", coll.Find(upTo).Sort("-s", "name").Limit(1).IndexHint(rejected), false, 0},
	} {
		ex, err := tc.q.Explain(ctx)
		require.NoError(t, err, tc.name)
		assert.Equal(t, tc.located, len(estRows(t, ex, "(s)[group]")) > 0, "%s: %.2000s", tc.name, ex.Plan)
		allocs, size := sgOpenCost(t, tc.q)
		t.Logf("%s: %d allocations, %d bytes", tc.name, allocs, size)
		assert.Less(t, allocs, uint64(500), tc.name)
		assert.GreaterOrEqual(t, size, uint64(tc.copies)<<20, tc.name)
		assert.Less(t, size, uint64(tc.copies)<<20+1<<18, tc.name)
	}
}

// ownCond is a filter of the caller's own: a condition under another type.
type ownCond struct{ query.Filter }

// A filter of the caller's own keeps the sort whole, wherever it stands in
// the condition: its bounds come in no particular order. The same condition
// in the package's own filters is sorted in groups.
func TestSortGroup_CustomFilter(t *testing.T) {
	const n, ties = 4000, 5
	coll, indexes := sgCollection(t, n, ties, nil, anystore.IndexInfo{Fields: []string{"m"}})
	from := query.MustParseCondition(`{"m":{"$gte":10}}`)
	below := query.MustParseCondition(`{"m":{"$lt":500}}`)
	wrapped := ownCond{from}
	useIndex := anystore.IndexHint{IndexName: "m", Boost: 1_000_000_000}
	for name, tc := range map[string]struct{ own, plain query.Filter }{
		"alone":          {wrapped, from},
		"a pointer":      {&wrapped, from},
		"beside a range": {query.And{from, ownCond{below}}, query.And{from, below}},
		"under a key":    {query.Key{Path: []string{"m"}, Filter: ownCond{query.All{}}}, query.All{}},
	} {
		own := func() anystore.Query { return coll.Find(tc.own).Sort("m", "name").Limit(7) }
		for _, q := range []anystore.Query{own(), own().IndexHint(useIndex)} {
			ex, err := q.Explain(ctx)
			require.NoError(t, err, name)
			assert.False(t, groupWise(iteratorLine(t, ex)), "%s: %s", name, ex.Plan)
			assert.Equal(t, sgFullScan(t, own, indexes), collectIdsString(t, q), name)
		}
		plain := coll.Find(tc.plain).Sort("m", "name").Limit(7).IndexHint(useIndex)
		ex, err := plain.Explain(ctx)
		require.NoError(t, err, name)
		assert.True(t, groupWise(iteratorLine(t, ex)), "%s: %s", name, ex.Plan)
		assert.Equal(t, collectIdsString(t, own()), collectIdsString(t, plain), name)
	}
}

// sgMixedDocs are rows whose g is of every type an index holds under one
// key: missing, null, a boolean, a number, a string (the NUL continuations
// of one among them), an empty array, an object. A few values are heavy and
// the rest rare; h and s are small sets, o.p a path through an object, name
// is unique.
func sgMixedDocs(n int) []*anyenc.Value {
	rng := rand.New(rand.NewSource(11))
	values := []string{
		"", `null`, `true`, `false`, `-3`, `0`, `1`, `2`, `2.5`, `7`, `7`, `7`, `7`, `19`, `40`, `1e300`,
		`""`, `"a"`, `"ab"`, `"ab"`, `"ab"`, `"ab\u0000"`, `"ab\u0000c"`, `"abc"`, `"b"`, `[]`, `{"x":1}`,
	}
	strs := []string{"ab", "ab", "abd", "ab\\u0000", "b", "zz"}
	names := rng.Perm(n)
	vals := make([]*anyenc.Value, n)
	for i := range vals {
		g := values[rng.Intn(len(values))]
		if rng.Intn(4) == 0 {
			g = fmt.Sprint(100 + rng.Intn(400)) // rare values
		}
		field := ""
		if g != "" {
			field = `,"g":` + g
		}
		if rng.Intn(5) > 0 {
			field += fmt.Sprintf(`,"o":{"p":%d}`, rng.Intn(30))
		}
		vals[i] = anyenc.MustParseJson(fmt.Sprintf(`{"id":"d%05d","h":%d,"s":"%s","k":%d,"name":"n%05d"%s}`,
			i, rng.Intn(4), strs[rng.Intn(len(strs))], rng.Intn(1000), names[i], field))
	}
	return vals
}

// Every query returns the rows of its filter in its sort's order, as
// computed in Go from the documents, whichever index reads them and whether
// the sort runs in groups or whole: seeded queries over mixed scalar data,
// each run as planned and with one index boosted.
func TestSortGroup_Differential(t *testing.T) {
	const n = 3000
	fx := newFixture(t)
	coll, err := fx.CreateCollection(ctx, "diff")
	require.NoError(t, err)
	indexes := []anystore.IndexInfo{
		{Fields: []string{"g"}}, {Fields: []string{"-g"}, Name: "g desc"}, {Fields: []string{"g", "h"}},
		{Fields: []string{"h", "-g"}}, {Fields: []string{"s"}}, {Fields: []string{"o.p"}},
		{Fields: []string{"s", "h", "g"}},
	}
	require.NoError(t, coll.EnsureIndex(ctx, indexes...))
	docs := sgMixedDocs(n)
	for start := 0; start < n; start += 1000 {
		require.NoError(t, coll.Insert(ctx, docs[start:start+1000]...))
	}
	hints := []string{"", "", "g", "g desc", "g,h", "h,-g", "s", "o.p", "s,h,g"}
	sorts := [][]any{
		sortArgs("g", "name"), sortArgs("-g", "name"), sortArgs("g", "-name"), sortArgs("-g", "-name"),
		sortArgs("g", "h", "name"), sortArgs("-g", "-h", "name"), sortArgs("g", "-h", "name"), sortArgs("g", "k", "name"),
		sortArgs("h", "-g", "name"), sortArgs("-h", "g", "name"), sortArgs("h", "g", "name"), sortArgs("h", "name"),
		sortArgs("s", "name"), sortArgs("-s", "k", "name"), sortArgs("s", "h", "name"), sortArgs("s", "h", "g", "name"),
		sortArgs("-s", "-h", "-g", "name"), sortArgs("o.p", "name"), sortArgs("-o.p", "g", "name"),
	}
	filters := []any{
		nil, nil,
		`{"g":{"$gte":1,"$lt":20}}`, `{"g":{"$gt":"a"}}`, `{"g":{"$lte":"ab"}}`, `{"g":{"$ne":7}}`, `{"g":{"$gt":7}}`,
		`{"g":{"$exists":true}}`, `{"g":{"$exists":false}}`, `{"g":{"$type":"string"}}`, `{"g":{"$nin":[7,"ab"]}}`,
		`{"g":null}`, `{"g":{"$gte":100}}`,
		`{"$or":[{"g":{"$lt":2}},{"g":{"$gte":100,"$lt":300}}]}`,
		`{"h":2}`, `{"h":2,"g":{"$lte":19}}`, `{"h":{"$gte":1},"g":{"$gt":0}}`, `{"h":{"$in":[1,3]}}`,
		`{"k":{"$lt":300}}`, `{"k":{"$lt":20}}`, `{"s":"ab"}`, `{"s":"ab","h":1}`, `{"s":{"$regex":"^ab"}}`, `{"s":{"$gt":"ab"}}`,
		`{"o.p":{"$lt":10}}`, `{"o.p":{"$exists":true},"h":0}`,
	}
	rng := rand.New(rand.NewSource(12))
	grouped := 0
	const queries = 1500
	for i := range queries {
		filter, sort := filters[rng.Intn(len(filters))], sorts[rng.Intn(len(sorts))]
		w := [2]uint{uint(1 + rng.Intn(60)), 0}
		if rng.Intn(3) == 0 {
			w[1] = uint(rng.Intn(40))
		}
		if rng.Intn(8) == 0 {
			w[0] = uint(n) // past every row
		}
		hint := hints[rng.Intn(len(hints))]
		q := sgWindow(coll.Find(filter).Sort(sort...), w)
		if hint != "" {
			q = q.IndexHint(anystore.IndexHint{IndexName: hint, Boost: 1_000_000_000})
		}
		name := fmt.Sprintf("#%d filter=%v sort=%v limit=%d offset=%d hint=%q", i, filter, sort, w[0], w[1], hint)
		ex, err := q.Explain(ctx)
		require.NoError(t, err, name)
		line := iteratorLine(t, ex)
		if groupWise(line) {
			grouped++
		}
		require.Equal(t, sgReference(t, docs, filter, sort, w), collectIdsString(t, q), "%s: %s", name, line)
	}
	t.Logf("%d of %d queries sorted in groups", grouped, queries)
	assert.Greater(t, grouped, queries/5)
}

// A candidate outside the gate is built as it is without the feature: the
// index's proof is not read for the sort's sake, so its chain keeps the
// dedup stage of an index not known to be scalar. Inside the gate the proof
// is read, and the stage goes.
func TestSortGroup_OutsideTheGateKeepsTheChain(t *testing.T) {
	docs := spDocs()
	fx := newFixture(t)
	coll := spCollection(t, fx, "chain", docs, anystore.IndexInfo{Fields: []string{"a", "b"}})
	useIndex := anystore.IndexHint{IndexName: "a,b", Boost: 1_000_000_000}
	// The sort field reads another path than the index's.
	other := coll.Find(`{"a":{"$lte":50}}`).Sort(&query.SortField{Field: "a", Path: []string{"x", "a"}}, "name").Limit(10).IndexHint(useIndex)
	ex, err := other.Explain(ctx)
	require.NoError(t, err)
	line := iteratorLine(t, ex)
	assert.False(t, groupWise(line), ex.Plan)
	assert.Contains(t, line, "IndexScan(a,b)", ex.Plan)
	assert.Contains(t, line, "Dedup(docid)", ex.Plan)

	own := coll.Find(`{"a":{"$lte":50}}`).Sort("a", "name").Limit(10).IndexHint(useIndex)
	ex, err = own.Explain(ctx)
	require.NoError(t, err)
	line = iteratorLine(t, ex)
	assert.True(t, groupWise(line), ex.Plan)
	assert.NotContains(t, line, "Dedup(docid)", ex.Plan)
}
