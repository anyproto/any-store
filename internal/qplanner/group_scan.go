package qplanner

import (
	"bytes"
	"context"
	"errors"
	"math"
	"slices"
	"strings"

	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-store/v2/internal/btree"
	"github.com/anyproto/any-store/v2/query"
)

// groupSortCost prices the group-wise sort of n rows that reach it in groups
// of g: every group is an in-memory sort of its own, bounded by the LIMIT's
// heap as the whole sort is, and one group is held at a time.
func groupSortCost(n, g, topK float64) float64 {
	n = max(n, 1)
	g = min(max(g, 1), n)
	return n/g*boundedSortCost(g, topK) + sortKept(g, topK)*CostMaterialize
}

// gateGroupSort settles which candidates feed a group-wise sort: it clears
// GroupFields on every candidate whose rows the plan sorts whole. A
// candidate keeps it when
//
//   - the query returns rows under a LIMIT: the sort then ends with the group
//     that fills the limit, and the scan is priced by where that group ends
//     (groupScan);
//   - the sorter is a standard one (StandardSort);
//   - the filter holds no filter of the caller's own (query.HasCustomFilter),
//     whose bounds come in no particular order;
//   - the query has no $text or $knn clause and no primary-key bounds;
//   - the candidate qualifies (GroupSortCandidate).
//
// It reports whether a candidate is left that does. The plan sorts one in
// groups only over an index proven to hold one entry per document
// (groupProven): a document is then met once, at the entry its sort key is
// built from. That proof is read last, for a candidate the plan may choose.
func gateGroupSort(params *PlanParams) (groupWise bool) {
	checked, ok := false, false
	var fields []query.SortField
	for i := range params.Indexes {
		idx := &params.Indexes[i]
		if idx.GroupFields == 0 {
			continue
		}
		if !checked {
			checked = true
			ok = GroupSortable(params.Limit, params.Sorter, params.Filter, params.IDBounds) &&
				!params.CountOnly && params.Fts == nil && params.Vector == nil
			if ok {
				fields = params.sortFields()
			}
		}
		if !ok || !GroupSortCandidate(idx, fields, params.Filter) {
			idx.GroupFields = 0
			continue
		}
		groupWise = true
	}
	return groupWise
}

// groupProven reports whether a scan of the candidate yields the filter's
// rows, once each: its bounds are the intersection of the filter's
// predicates (boundsMeet), and its index is proven to hold one entry per
// document, by the proof the candidate carries or by the query layer's
// (PlanParams.ScalarProof). Read once per candidate. A candidate keeps the
// proof it came with: its chain without the group-wise sort is the one it
// has in a plan that never asked.
func (p *PlanParams) groupProven(idx *CBOIndex) bool {
	st := p.groupStat(idx)
	if !st.proofRead {
		st.proofRead = true
		st.proven = boundsMeet(p, idx) &&
			(idx.ScalarProven || (p.ScalarProof != nil && p.ScalarProof(idx.Info)))
	}
	return st.proven
}

// fieldApart reports whether no value satisfies all the predicates the filter
// holds on the field. The bounds of the query know it, for a field of an index:
// a long list is not intersected again for each of them.
func (p *PlanParams) fieldApart(field string) bool {
	if p.FieldBounds != nil {
		for i := range p.FieldBounds.Fields {
			if fb := &p.FieldBounds.Fields[i]; fb.Field == field {
				return fb.Apart
			}
		}
	}
	if countFilterFieldPreds(p.Filter, field) < 2 {
		return false
	}
	_, empty := query.TightIndexBounds(p.Filter, field)
	return empty
}

// boundsMeet reports whether the predicates the filter holds on each bound
// field leave it a range. Several predicates on one field are carried by the
// intersection of their bounds, which a proven index is seeked with. An
// empty one seeks nothing: the bounds are then one predicate's, the others
// are a residual, and the entries the scan reads are not the filter's rows.
func boundsMeet(p *PlanParams, idx *CBOIndex) bool {
	for _, field := range idx.Info.FieldNames[:min(idx.BoundFields, len(idx.Info.FieldNames))] {
		if p.fieldApart(field) {
			return false
		}
	}
	return true
}

// GroupSortable is the part of gateGroupSort a query answers before its
// candidates are built: whether a query with this limit, sorter, filter and
// primary-key bounds can sort in groups at all. The query layer leaves a
// partial match its group fields only when it can, and the candidate
// qualifies (GroupSortCandidate).
func GroupSortable(limit int, sorter query.Sort, filter query.Filter, idBounds query.Bounds) bool {
	return limit > 0 && sorter != nil && len(idBounds) == 0 && StandardSort(sorter) &&
		!query.HasCustomFilter(filter)
}

// GroupSortCandidate reports whether a scan of the candidate, once its index
// is proven scalar, serves a group-wise sort by the first GroupFields of
// fields, the sort's:
//
//   - the index orders that run and no more of the sort (a partial match);
//   - each sort field of the run reads the document along the path of the
//     index field it was matched to by name;
//   - the candidate is the index's first, not its ordered second one;
//   - its bounds are no lookup of points. A cover lookup yields several in
//     bound order, and the others keep the plan that sorts them whole. One
//     point that pins every grouping field leaves one group, and so do bounds
//     that reach a field behind them: its sort is the whole sort;
//   - its bounds are one range or two (the pieces of a $ne, a range under
//     each of two $in values): a scan of more pays a seek for each, which
//     the plan does not charge;
//   - the index is not a sparse one over a path through objects, whose order
//     the proof does not settle (see gateCandidate in the query layer), and a
//     sparse index holds every document filter can match
//     (sparseIndexComplete): no plan scans one that does not;
//   - its bounds carry the whole of filter (boundsCarryFilter): every entry
//     the scan reads is then a row, and the limit ends the scan where the
//     plan locates it. A residual would end it where the plan rates that
//     residual to pass, and a field no index rates is rated by a default.
func GroupSortCandidate(idx *CBOIndex, fields []query.SortField, filter query.Filter) bool {
	n, start := int(idx.GroupFields), idx.SortMatchStart
	if n == 0 || !idx.PartialSort || idx.ExactSort || idx.Ordered ||
		(idx.PointLookup && (len(idx.Bounds) > 1 || idx.BoundFields >= start+n)) ||
		idx.BoundFields > start+n ||
		len(idx.Bounds) > maxGroupBounds ||
		(idx.Info.Sparse && idx.Info.HasDottedPath()) ||
		n >= len(fields) || start+n > len(idx.Info.FieldPaths) {
		return false
	}
	for i := range n {
		if !slices.Equal(fields[i].Path, idx.Info.FieldPaths[start+i]) {
			return false
		}
	}
	return sparseIndexComplete(idx, filter) && boundsCarryFilter(idx, filter)
}

// boundsCarryFilter reports whether the candidate's bounds are the filter and
// no more: every field the filter names is one of the bound prefix, under
// predicates whose bounds are their exact image (filterFieldsCoveredBy), and
// reads the document along that index field's own path (keysOnPaths), or the
// filter asks for nothing but the presence of the fields of a sparse index
// the scan reads whole. Predicates on one field that exclude one another are
// told apart where the candidate is priced (boundsMeet).
func boundsCarryFilter(idx *CBOIndex, filter query.Filter) bool {
	if filter == nil || isAllFilter(filter) {
		return true
	}
	if len(idx.Bounds) == 0 {
		return presenceCoversFilter(idx, filter)
	}
	hasFields := false
	n := min(idx.BoundFields, len(idx.Info.FieldNames), len(idx.Info.FieldPaths))
	return filterFieldsCoveredBy(filter, idx.Info.FieldNames[:n], idx.Info.Reverse, &hasFields) &&
		keysOnPaths(filter, idx.Info.FieldPaths[:n])
}

// keysOnPaths reports whether every key of the conjunction f reads the
// document along one of paths, segment by segment, and restricts the value
// it finds there by bounds alone (boundedValue). A key is matched to an
// index field by its joined name, which the literal key "a.b" shares with
// the path a.b: the bounds of one are no bounds on the other.
func keysOnPaths(f query.Filter, paths [][]string) bool {
	switch ft := f.(type) {
	case query.Key:
		for _, path := range paths {
			if slices.Equal(ft.Path, path) {
				return boundedValue(ft.Filter, strings.Join(ft.Path, "."))
			}
		}
		return false
	case query.And:
		for _, sub := range ft {
			if !keysOnPaths(sub, paths) {
				return false
			}
		}
		return true
	case *query.And:
		return keysOnPaths(*ft, paths)
	}
	return false
}

// boundedValue reports whether f, the filter a key holds on field, is a
// comparison, an $in, a $type or a $regex that yields bounds, or a
// conjunction of such; the filter that matches everything (All), which a
// filter built in Go can hold there, passes too. Any other filter is
// refused. A key inside a key reads on from the value the outer one found,
// a.a for a in a, and its bounds are taken for the outer path's. A predicate
// that yields no bounds (an $in of no value) is left to the residual: the
// scan reads entries that are no rows.
func boundedValue(f query.Filter, field string) bool {
	switch ft := f.(type) {
	case query.And:
		for _, sub := range ft {
			if !boundedValue(sub, field) {
				return false
			}
		}
		return true
	case *query.And:
		return boundedValue(*ft, field)
	case query.All, *query.All:
		return true
	case query.In:
		return ft.HasBounds()
	case *query.In:
		return ft.HasBounds()
	case *query.Comp:
		// An equality has bounds, and long disjunctions are made of them.
		return ft.CompOp == query.CompOpEq || len(ft.IndexBounds(field, nil)) > 0
	case query.TypeFilter, *query.TypeFilter, query.Regexp, *query.Regexp:
		return len(f.IndexBounds(field, nil)) > 0
	}
	return false
}

// groupScan estimates how the scan of a candidate that orders part of the
// sort runs under the group-wise sort above it. The scan covers pop entries,
// and need of them hold the limit's rows. rows is the entries it has read
// when the groups it finished hold them, the first entry of the next group
// included: the scan ends there (GroupStop). group is the entries in one of
// the groups it sorts.
//
// Group sizes come from what is known exactly (a unique full key is one
// entry), else from the sketch (GroupProfile), else from SQLite's defaults
// for an index
// without statistics (sqlite3DefaultRowEst: 10 rows for the first column,
// one fewer per column down to 5). A LIMIT reads the groups at the scan's
// entry side, not average ones: a field most documents lack sorts those
// documents first ascending, and the limit's rows then cost that whole
// group, while a few rare values before a heavy one cost it as well. So the
// entry that holds the limit's last row is located on the index tree, and
// the group it falls in is sized there (groupStat.read). A whole index, or
// the range of one point, that the sketch rates to hold no more than the
// need is read whole wherever its groups end, and nothing is located for it;
// a range between two values is rated by interpolation, and is located all
// the same: it holds what the probe meets of it. A need the probe
// follows only part of the way, to entryWalk or the end of its budget, is
// located that far and the rest priced from the sketch: whole groups of the
// mean size without the fullest bucket, and that bucket whole unless the
// located group falls in it. The heaviest group may begin where the count
// ended, and a scan priced without it would read it at random where a full
// scan reads the collection in sequence. The profile is read for such a need
// alone: a scan the probe counted to its end is priced as counted.
//
// early says the scan ends before its range does, at the first entry of the
// next group, read and not fetched: the probe met that entry, or rows is
// less than the range is rated to hold. A scan the probe followed to the end
// of its range is not early, whatever the range was rated at, nor is one
// whose located entry is longer than a leaf and keeps part of its grouping
// fields off it: of such a key the probe reads what its leaf holds
// (groupProbe.key), and nothing then shows where that entry's group ends.
func groupScan(params *PlanParams, idx *CBOIndex, need, pop float64) (rows, group float64, early bool) {
	pop = max(pop, 1)
	groupEnd := idx.SortMatchStart + int(idx.GroupFields)
	whole := func(g float64) (float64, float64, bool) {
		g = min(max(g, 1), pop)
		rows := math.Ceil(need/g)*g + 1
		return min(rows, pop), g, rows < pop
	}
	unknown := max(float64(11-groupEnd), 5)
	switch {
	case idx.Info.Unique && groupEnd >= len(idx.Info.FieldNames):
		// A unique full key is one entry.
		return whole(1)
	case idx.Sketch == nil:
		return whole(unknown)
	}
	st := params.groupStat(idx)
	level := min(groupEnd, idx.Sketch.NumLevels()) - 1
	if !idx.Sketch.profiled(level) {
		return whole(unknown)
	}
	if need >= pop && (len(idx.Bounds) == 0 || idx.PointLookup) {
		if !st.profile(idx, level) {
			return whole(unknown)
		}
		return whole(st.prof.Mean)
	}
	m := st.read(params, idx, level, groupEnd, need)
	// The range holds what the probe met of it, whatever it was rated at.
	pop = max(pop, m.seen)
	// What the probe counted to its end is priced as counted, and the
	// level's profile, a pass over its buckets, is not read for it.
	switch {
	case m.measured && m.ended:
		return min(m.entries, pop), min(max(m.group, 1), pop), false
	case m.measured && !m.open && m.rest <= 0:
		// What was counted on the tree holds the need.
		return min(m.entries+1, pop), min(max(m.group, 1), pop), m.beyond || m.entries+1 < pop
	}
	if !st.profile(idx, level) {
		if m.measured && m.open {
			return pop, min(unknown, pop), false
		}
		return whole(unknown)
	}
	prof := &st.prof
	switch {
	case !m.measured:
		return whole(prof.Mean)
	case m.open:
		return pop, min(max(prof.Mean, 1), pop), false
	}
	// The scan may read on behind the located group: the sketch's upper
	// bound on that group does not show that it ends the scan. Whole mean
	// groups are then priced for what the need holds beyond the group at
	// its largest, and the fullest bucket whole, where the scan has not met
	// it: nothing shows that it does not come next.
	mean := max(prof.RestMean, 1)
	rows = m.entries + math.Ceil(m.tail/mean)*mean + 1
	if !(m.sized && prof.fullest(m.slot)) {
		rows += prof.Max
	}
	return min(rows, pop), min(max(m.group, mean), pop), rows < pop
}

const (
	// maxGroupBounds is the most bounds a group-wise scan has
	// (GroupSortCandidate): the probe enters each of them.
	maxGroupBounds = 2
	// entryWalk is the most entries a LIMIT's last row is located over, and
	// groupCount the most entries of a group that are counted.
	entryWalk  = 1024
	groupCount = 1024
	// probeLeaves is what one probe may read, in leaves: those its cursor
	// leaves and the keys it reads, a leaf per leafBytes of them. A key that
	// spills from its leaf is read with its overflow pages, so the keys
	// count by their length, and one longer than a leaf ends the probe.
	probeLeaves = 64
	leafBytes   = 4096
	// overflowBytes is what an overflow page holds of a key that spills
	// from its leaf, the page less the pointer to the next one, where no
	// byte of the page is reserved: a spilt key is priced by that many
	// bytes of its length (CostKeyPage), whatever pages it lies on.
	overflowBytes = leafBytes - 4
	// keyWalk is the most keys the plan reads to measure a scan (scanSpill):
	// every key of a scan that long, and of a longer one no more than that
	// many, evenly spaced within each of its bounds.
	keyWalk = 1024
	// keyLeaves is the most leaves that measure walks beyond those it enters
	// the scan's bounds on, the scan's own: some hundred entries of the
	// usual length lie in one.
	keyLeaves = 4 * keyWalk
	// gallop is the first step of a probe's walk, and gallopGrow the factor
	// the next ones grow by: most bounds and groups end within a few entries.
	gallop     = 4
	gallopGrow = 4
	// firstHead is what a probe keeps of the first key of its scan, to tell
	// whether the group it locates is the one the scan began with.
	firstHead = 4096
)

// probeBudget is the context of a probe's cursor. It ends the cursor once
// the probe has read what it may: the btree polls a cursor's context once
// per leaf it leaves, Err counts the polls, and the probe takes the keys it
// reads off the same count (groupProbe.key). The plan's context ends the
// cursor as it ends any other, and its error is kept: the plan ends with it
// (Plan.CtxErr).
type probeBudget struct {
	context.Context
	left  int   // bytes
	grace int   // leaves the cursor may leave once nothing is left
	ended error // the context's error, once met
}

var errProbeBudget = errors.New("qplanner: probe out of budget")

// ctxErr polls the plan's context.
func (b *probeBudget) ctxErr() error {
	if b.ended == nil {
		b.ended = b.Context.Err()
	}
	return b.ended
}

func (b *probeBudget) Err() error {
	if err := b.ctxErr(); err != nil {
		return err
	}
	if b.left <= 0 {
		if b.grace > 0 {
			b.grace--
			return nil
		}
		return errProbeBudget
	}
	b.left -= leafBytes
	return nil
}

// groupProbe reads an index tree for locateGroupEnd: one cursor within one
// budget. Every key it reads is taken off the budget, so a long one ends it.
// Out of budget it reads no more, and what it is asked for is answered from
// what it has seen. A seek's own comparisons are the btree's and are not
// counted: the probe seeks once per bound it enters and once per piece of a
// group that lies in another bound than the entry it locates, and a walk
// that runs past the tree's first or last entry seeks back onto it, once
// per step it halves there.
type groupProbe struct {
	src    CursorSource
	budget probeBudget
	cur    *btree.Cursor
	// Scratch for keys of the usual length, in the probe's one allocation:
	// the entry located, the span of its group, and the key a count walks
	// with.
	atBuf   [96]byte
	spanBuf [192]byte
	walkBuf [96]byte
	// cut says the key read last is the part of it its leaf holds.
	cut bool
}

func (p *groupProbe) spent() bool { return p.budget.left <= 0 }

// key reads the key the cursor stands on, off the budget. A key longer than
// a leaf takes all of it, and is read as far as its leaf holds it (cut): the
// rest lies in overflow pages, which every seek that compares the key reads.
func (p *groupProbe) key() ([]byte, error) {
	k, size, err := p.cur.KeyLocal()
	if err != nil {
		return nil, err
	}
	if p.cut = size > leafBytes; p.cut {
		p.budget.left = 0
		return k, nil
	}
	if p.budget.left -= size; len(k) < size {
		k, err = p.cur.Key()
	}
	return k, err
}

// enter stands the cursor on the first entry of the bound in scan order, of
// the whole tree for no bound, as IndexIter enters it, and returns that
// entry's key: nil when the bound holds no entry. A probe out of budget, or
// one whose context has ended, enters nothing. One that the key its seek
// lands on spends still takes the step onto the bound's entry.
func (p *groupProbe) enter(b query.Bounds, reverse bool) (k []byte, err error) {
	if err = p.budget.ctxErr(); err != nil {
		return nil, err
	}
	if p.spent() {
		return nil, errProbeBudget
	}
	p.budget.grace = 1
	defer func() { p.budget.grace = 0 }()
	var lo, hi []byte
	loIncl, hiIncl := true, true
	if len(b) > 0 {
		lo, loIncl, hi, hiIncl = b[0].Start, b[0].StartInclude, b[0].End, b[0].EndInclude
	}
	switch {
	case reverse && len(hi) > 0:
		// Seek finds the first entry at or behind the end: the bound's last
		// entry is that one, or the one before it.
		if err = p.cur.Seek(hi); err != nil {
			return nil, err
		}
		if !p.cur.Valid() {
			err = p.cur.Last()
			break
		}
		if k, err = p.key(); err != nil {
			return nil, err
		}
		// A key read in part is longer than the end it was sought with
		// shows: it lies behind it.
		if c := bytes.Compare(k, hi); p.cut || c > 0 || (c == 0 && !hiIncl) {
			k, err = nil, p.cur.Previous()
		}
	case reverse:
		err = p.cur.Last()
	case len(lo) > 0:
		if err = p.cur.Seek(lo); err != nil || !p.cur.Valid() {
			return nil, err
		}
		if k, err = p.key(); err != nil {
			return nil, err
		}
		if !loIncl && bytes.Equal(k, lo) {
			k, err = nil, p.cur.Next()
		}
	default:
		err = p.cur.First()
	}
	if err != nil || !p.cur.Valid() {
		return nil, err
	}
	if k == nil {
		if k, err = p.key(); err != nil {
			return nil, err
		}
	}
	if len(b) > 0 && !p.within(b, k) {
		return nil, nil
	}
	return k, nil
}

// within reports whether the bounds hold the entry whose key the probe read
// last, k. Of a key read in part only its beginning is known: where that is
// the beginning of an edge as well, the key lies at that edge as far as the
// probe sees, and the entry is taken for held, as the seek that compared the
// whole key left the cursor on it.
func (p *groupProbe) within(b query.Bounds, k []byte) bool {
	if !p.cut {
		return b.Contains(k)
	}
	return cutWithin(b, k)
}

func cutWithin(b query.Bounds, k []byte) bool {
	for i := range b {
		if lo := b[i].Start; len(lo) > 0 && !bytes.HasPrefix(lo, k) && bytes.Compare(k, lo) < 0 {
			continue
		}
		if hi := b[i].End; len(hi) > 0 && !bytes.HasPrefix(hi, k) && bytes.Compare(k, hi) > 0 {
			continue
		}
		return true
	}
	return false
}

// advance moves the cursor on from the entry it stands on, whose key is
// start, by up to n entries, back against the key order, while the entries
// lie inside. It returns how many entries it moved, the key of the entry
// that far on, copied into buf, and ended: no entry inside follows that
// one. inside holds for a run of entries from start and for none behind the
// run. pos is the offset from start the cursor is left on, -1 when it left
// the tree or the move failed: after moved == n it stands on that entry.
//
// The cursor skips ahead a leaf at a time and reads the key it lands on,
// in steps that grow from gallop; the step that leaves the run is halved
// until the run's last entry is found. A probe out of budget stops at the
// furthest entry it has seen inside: moved < n and ended is false.
func (p *groupProbe) advance(start []byte, n int, back bool, inside func([]byte) bool, buf []byte) (moved int, key []byte, ended bool, pos int, err error) {
	key = append(buf[:0], start...)
	lo, hi := 0, -1 // the furthest offset seen inside; the nearest seen outside, once one is
	for lo < n && hi != lo+1 {
		if p.spent() {
			err = errProbeBudget
			break
		}
		target := lo + (hi-lo)/2
		if hi < 0 {
			target = min(n, max(gallopGrow*lo, gallop))
		}
		if pos < 0 {
			// Back onto the entry at lo: keys are distinct.
			if err = p.cur.Seek(key); err != nil {
				break
			}
			pos = lo
		}
		if d := target - pos; (d > 0) != back {
			err = p.cur.Skip(max(d, -d))
		} else {
			err = p.cur.SkipBackward(max(d, -d))
		}
		if err != nil {
			break
		}
		pos = -1
		in := false
		if p.cur.Valid() {
			var k []byte
			if k, err = p.key(); err != nil {
				break
			}
			if pos, in = target, inside(k); in {
				key = append(key[:0], k...)
			}
		}
		if in {
			lo = target
		} else {
			hi = target
		}
	}
	if errors.Is(err, errProbeBudget) {
		return lo, key, false, -1, nil
	}
	if err != nil {
		return 0, nil, false, -1, err
	}
	return lo, key, hi == lo+1, pos, nil
}

// rewind puts the cursor back on the entry an advance started from, whose
// key is start: pos entries against that advance's direction, or by a seek
// when it left the tree.
func (p *groupProbe) rewind(start []byte, pos int, back bool) error {
	switch {
	case pos < 0:
		return p.cur.Seek(start)
	case pos == 0:
		return nil
	case back:
		return p.cur.Skip(pos)
	}
	return p.cur.SkipBackward(pos)
}

// spanCount counts the entries of the tree between lo and hi, each edge
// included as told, up to groupCount. more says the span holds more than
// were counted: it is longer, or the probe is out of budget.
func (p *groupProbe) spanCount(lo []byte, loIncl bool, hi []byte, hiIncl bool) (n int, more bool, err error) {
	if p.spent() {
		return 0, true, nil
	}
	inside := func(k []byte) bool {
		c := bytes.Compare(k, hi)
		return c < 0 || (c == 0 && hiIncl)
	}
	var k []byte
	if err = p.cur.Seek(lo); err == nil && p.cur.Valid() {
		if k, err = p.key(); err == nil && !loIncl && bytes.Equal(k, lo) {
			k = nil
			if err = p.cur.Next(); err == nil && p.cur.Valid() {
				k, err = p.key()
			}
		}
	}
	switch {
	case errors.Is(err, errProbeBudget):
		return 0, true, nil
	case err != nil || k == nil || !inside(k):
		return 0, false, err
	case p.spent():
		return 1, true, nil
	}
	// One entry past groupCount tells a span of that many from a longer one.
	moved, _, ended, _, err := p.advance(k, groupCount, false, inside, p.walkBuf[:0])
	if err != nil {
		return 0, false, err
	}
	return min(moved+1, groupCount), !ended, nil
}

// groupStat is what the plan reads for one candidate of a group-wise sort:
// whether its scan yields the filter's rows once each (groupProven), the
// profile of the level its groups are counted at, and where its scan stops
// for a need. Memoized for the plan (PlanParams.groupStat): the seek and the
// scan of one index mostly ask for the same need.
type groupStat struct {
	idx       *CBOIndex
	proofRead bool // proven is set
	proven    bool // groupProven's answer
	profRead  bool // the profile was asked for
	profiled  bool // prof is set: the level has statistics
	prof      GroupProfile
	located   bool // loc answers need
	need      float64
	loc       groupRead
	keysRead  bool // keys answers keysFor
	keysFor   float64
	keys      float64 // groupKeyCost of a scan of keysFor entries
	keysCut   bool    // keys is where the measure stopped, short of keysFor entries
	short     int     // the scan's first entries that were measured to hold no key that spills
	padded    bool    // bounds is set
	bounds    query.Bounds
}

// groupRead is where a group-wise scan stops for a LIMIT, as located on the
// index tree.
type groupRead struct {
	measured bool    // false without a read tx or the index's tree, and on a read error
	ended    bool    // the scan's range holds no more than entries
	beyond   bool    // an entry of the range was met behind the group located
	open     bool    // nothing is located: the budget was spent before the scan's first entry was read, or the entry located is longer than a leaf and keeps part of its grouping fields off it
	sized    bool    // slot is set: the located group's fields at the profile's level were read whole
	slot     uint64  // the bucket of that group at the profile's level (IndexSketch.bucket)
	entries  float64 // read through the end of the group of the entry located, at the sketch's upper bound where the group was too long to count
	rest     float64 // of the need, what was not counted on the tree; none when <= 0
	tail     float64 // of the need, what lies behind that group at its smallest
	group    float64 // the entries of that group
	seen     float64 // entries of the scan's range the probe met: the range holds that many
}

// groupStat returns the candidate's memoized group statistics.
func (p *PlanParams) groupStat(idx *CBOIndex) *groupStat {
	for i := range p.groupStats {
		if p.groupStats[i].idx == idx {
			return &p.groupStats[i]
		}
	}
	p.groupStats = append(p.groupStats, groupStat{idx: idx})
	return &p.groupStats[len(p.groupStats)-1]
}

// keyPrice is what a scan pays for so many bytes of the keys that spill from
// their leaves. The conversion rounds it before it is added to a cost, which
// keeps the product out of a fused multiply-add: the measure and the plan
// add the same price.
func keyPrice(bytes float64) float64 { return float64(bytes / overflowBytes * CostKeyPage) }

// groupKeyCost is what the keys that spill from their leaves add to a
// group-wise scan of the candidate that reads rows entries. A scan reads
// every key whole, the document's id being its last field, and a spilt key
// is gathered from its overflow pages into a copy: CostKeyPage for every
// overflowBytes of its length. The keys are those the scan reads, measured
// on the tree (scanSpill). cost is the candidate's without them and best the
// plan's it has to beat: the measure stops once the candidate costs more
// with the keys read so far, and the answer is then what those keys cost, an
// estimate of the scan's: it reads rows entries, which the scan may end
// short of or pass, and it samples and miscounts as scanSpill tells. Keys
// their leaves hold whole add nothing. The measure is kept for the scan
// length it was taken for, and one that read every key of its scan and met
// no spilt one for every shorter scan: a seek and a scan of one index mostly
// read the same.
func (p *PlanParams) groupKeyCost(idx *CBOIndex, rows, cost, best float64) float64 {
	st := p.groupStat(idx)
	n := wholeRows(rows)
	if st.keysRead && st.keysFor == rows && (!st.keysCut || cost+st.keys > best) {
		return st.keys
	}
	if n <= st.short {
		return 0
	}
	spilt, read, cut := scanSpill(p, idx, n, cost, best, keyLeaves)
	st.keysRead, st.keysFor, st.keys, st.keysCut = true, rows, keyPrice(spilt), cut
	if spilt == 0 && n <= keyWalk {
		st.short = max(st.short, read)
	}
	return st.keys
}

// scanSpill replays the first n entries of the candidate's scan, in the
// bounds and the order its chain walks them (scanBoundsOf), and returns the
// bytes of the keys among them that spill from their leaves, with the
// entries it accounts for: fewer than n where the range ends first. It
// reads every key of a scan of keyWalk entries; of a longer one it reads
// one in every ceil(n / keyWalk), counted from each bound's first entry
// (more than half of keyWalk keys where the bounds hold n entries and
// nothing stops it), and rates a key for as many entries, the last one read
// too. It stops once cost and the price of those keys (keyPrice)
// come to more than best (cut): that is the sum the plan compares with best,
// so a candidate whose measure stopped has lost, and one that ties with best
// is measured on.
//
// It reads the leaves the scan itself reads, and of the keys it walks it
// measures what their leaves hold (KeyLocal). A bound is entered as the
// probe enters it: by a seek where it has an edge, and the entry it lands on
// read as the probe reads it (groupProbe.key). A spilt key is told from a
// bound's edge by the part its leaf holds, as the probe tells one longer
// than a leaf (cutWithin): one that begins as the edge does is taken for
// held, so where the edge is longer than that part and begins with it the
// key is counted with the scan's own, whichever
// side of the edge it lies on: one outside the bound is taken for an entry
// of the scan, and the measure ends that much short of what the scan reads
// behind the edge. The walk has a budget of so many leaves beyond those it
// enters the bounds on: out of it, the entries behind are rated by those it
// read. The plan's context ends it as it ends the probe.
func scanSpill(params *PlanParams, idx *CBOIndex, n int, cost, best float64, leaves int) (spilt float64, read int, cut bool) {
	if params.Tx == nil || idx.Ns == nil || params.ctxErr != nil || n <= 0 {
		return 0, 0, false
	}
	reverse := shouldReverse(params.sortFields(), idx)
	bounds := params.groupStat(idx).scanBounds(idx, reverse)
	ctx := params.Ctx
	if ctx == nil {
		ctx = context.Background()
	}
	p := &groupProbe{budget: probeBudget{Context: ctx, left: leaves * leafBytes}}
	p.src = CursorSource{Ctx: &p.budget, Tx: params.Tx, Ns: idx.Ns}
	p.cur = p.src.NewCursor()
	defer func() {
		p.cur.Close()
		if p.budget.ended != nil {
			params.ctxErr = p.budget.ended
		}
	}()
	stride := (n + keyWalk - 1) / keyWalk
	var err error
walk:
	for i := range max(len(bounds), 1) {
		var b query.Bounds
		if len(bounds) > 0 {
			at := i
			if reverse {
				at = len(bounds) - 1 - i
			}
			b = bounds[at : at+1]
		}
		// The key a bound is entered at is the probe's to pay for, not the
		// measure's: a long one takes all of a budget.
		var k []byte
		left := p.budget.left
		k, err = p.enter(b, reverse)
		p.budget.left = left
		if err != nil {
			break
		}
		if k == nil {
			continue
		}
		for {
			var local []byte
			var size int
			if local, size, err = p.cur.KeyLocal(); err != nil {
				break walk
			}
			whole := size == len(local)
			if len(b) > 0 && !((whole && b.Contains(local)) || (!whole && cutWithin(b, local))) {
				break
			}
			if !whole {
				spilt += float64(size) * float64(stride)
			}
			if read += stride; read >= n {
				return spilt, n, false
			}
			if cost+keyPrice(spilt) > best {
				return spilt, read, true
			}
			switch {
			case stride > 1 && reverse:
				err = p.cur.SkipBackward(stride)
			case stride > 1:
				err = p.cur.Skip(stride)
			case reverse:
				err = p.cur.Previous()
			default:
				err = p.cur.Next()
			}
			if err != nil {
				break walk
			}
			if !p.cur.Valid() {
				break
			}
		}
	}
	if errors.Is(err, errProbeBudget) && read > 0 {
		spilt, read = spilt*float64(n)/float64(read), n
	}
	return spilt, read, false
}

// scanBounds returns the bounds of the candidate's scan as its chain walks
// them (scanBoundsOf), padded once for the plan: the probe and the measure
// of the scan's keys read the same.
func (st *groupStat) scanBounds(idx *CBOIndex, reverse bool) query.Bounds {
	if !st.padded {
		st.padded, st.bounds = true, scanBoundsOf(idx, idx.Bounds, reverse)
	}
	return st.bounds
}

// profile reads the sketch's profile of level, once, and reports whether the
// level has statistics.
func (st *groupStat) profile(idx *CBOIndex, level int) bool {
	if !st.profRead {
		st.profRead = true
		st.prof, st.profiled = idx.Sketch.GroupProfile(level)
	}
	return st.profiled
}

// read locates where the candidate's scan stops for need, once per need.
func (st *groupStat) read(params *PlanParams, idx *CBOIndex, level, groupEnd int, need float64) groupRead {
	if !st.located || st.need != need {
		st.located, st.need = true, need
		st.loc = locateGroupEnd(params, idx, level, groupEnd, need)
	}
	return st.loc
}

// manyRows stands for a need past counting: no probe walks that far.
const manyRows = 1 << 30

// wholeRows rounds a need up to whole rows, less what a need picks up when
// it is scaled by a ratio and back.
func wholeRows(need float64) int {
	if !(need < manyRows) {
		return manyRows
	}
	return max(int(math.Ceil(need-need*1e-9)), 1)
}

// scanBoundsOf returns the bounds of a scan of the candidate as its chain
// walks them (buildIndexScanChain pads them for the key suffix and the tail
// field's direction), on a copy: the candidate keeps its own until it is
// chosen. reverse is the scan's direction.
func scanBoundsOf(idx *CBOIndex, of query.Bounds, reverse bool) query.Bounds {
	if len(of) == 0 {
		return nil
	}
	probe := *idx
	probe.Bounds = make(query.Bounds, len(of))
	for i, b := range of {
		// Clipped, not copied: a pad then reallocates the endpoint it
		// extends, and writes into none the candidate holds.
		b.Start, b.End = b.Start[:len(b.Start):len(b.Start)], b.End[:len(b.End):len(b.End)]
		// The endpoint the scan enters the bound at is padded as the chain
		// pads it, whatever its length: it decides which group the scan
		// begins with. The far one, when longer than a leaf, is left as it
		// is and marked as an edge the pads pass over: a pad would copy it
		// whole, and the keys at it are longer than a leaf too, read in
		// part and compared by their beginning (cutWithin).
		switch {
		case reverse && len(b.Start) > leafBytes:
			b.StartInclude = true
			b = b.WithTypeEdges(true, b.EndIsTypeEdge())
		case !reverse && len(b.End) > leafBytes:
			b.EndInclude = false
			b = b.WithTypeEdges(b.StartIsTypeEdge(), true)
		}
		probe.Bounds[i] = b
	}
	probe.Bounds = AdjustBoundsForNonUnique(probe.Bounds)
	finalizeIndexBounds(&probe)
	return probe.Bounds
}

// locateGroupEnd finds, on the index tree, the entries a group-wise scan of
// the candidate reads for need: all of them through the end of the group
// that holds the need-th. groupEnd is the leading index fields that make a
// group, and level the sketch level they are sized at.
//
// The scan is replayed over the bounds its chain walks (scanBoundsOf), a
// need capped at entryWalk, and within the probe's budget (probeBudget). The
// index holds one entry per
// document (groupSortIndex), so the need-th entry is the need-th row: from
// a bound's first entry the cursor skips to it (advance), and a bound that
// holds fewer is counted and the next one entered, as the scan enters it.
//
// The group of the entry found there is read to its end: its entries
// continue the leading fields with a type tag or a docId byte (0x01..0xFE),
// so the fields followed by 0x01 and by 0xFF enclose them, and a string
// that continues the last field with a NUL lies outside. What that span
// holds on either side of the entry, within its bound, is counted from the
// entry itself; in the bounds after it and before it while they cut the
// same group, by a seek each (spanCount). A piece too long to count is
// sized by the sketch: the count of the bucket its prefix falls in is its
// entries and those of the values that share the bucket, so it bounds the
// piece from above, whatever the keys weigh in the tree. Where the probe
// could not count the group's entries before the one located, it knows them
// between none and all the scan read: the group is sized with the former,
// and the need behind it with the latter.
//
// A walk that ends short of the need, at entryWalk or out of budget, is
// located where it ended, and the rest of the need is left to the sketch
// (groupScan).
func locateGroupEnd(params *PlanParams, idx *CBOIndex, level, groupEnd int, need float64) groupRead {
	if params.Tx == nil || idx.Ns == nil || params.ctxErr != nil {
		return groupRead{}
	}
	reverse := shouldReverse(params.sortFields(), idx)
	bounds := params.groupStat(idx).scanBounds(idx, reverse)
	n := max(len(bounds), 1)
	// The i-th bound in scan order; nil when the scan has none.
	scanBound := func(i int) query.Bounds {
		if len(bounds) == 0 {
			return nil
		}
		if reverse {
			i = len(bounds) - 1 - i
		}
		return bounds[i : i+1]
	}

	ctx := params.Ctx
	if ctx == nil {
		ctx = context.Background()
	}
	p := &groupProbe{budget: probeBudget{Context: ctx, left: probeLeaves * leafBytes}}
	p.src = CursorSource{Ctx: &p.budget, Tx: params.Tx, Ns: idx.Ns}
	p.cur = p.src.NewCursor()
	defer func() {
		p.cur.Close()
		if p.budget.ended != nil {
			params.ctxErr = p.budget.ended
		}
	}()

	var firstBuf [96]byte
	var key, first []byte   // the entry located, and the head of the scan's first
	found := -1             // the bound, in scan order, that holds key
	walked, inBound := 0, 0 // entries the scan reads up to key, itself included: in all, and in that bound
	onKey := false          // the cursor stands on key
	var fail error
	left := min(wholeRows(need), entryWalk) // entries up to the one looked for, itself included
	var last []byte                         // the last entry of the bound read last, when it held fewer than were left
	lastBound, lastIn := -1, 0
	for i := 0; i < n && found < 0 && fail == nil; i++ {
		b := scanBound(i)
		k, err := p.enter(b, reverse)
		if err != nil || k == nil {
			fail = err
			continue
		}
		if first == nil {
			first = append(firstBuf[:0], k[:min(len(k), firstHead)]...)
		}
		if p.spent() {
			// Located here: the cursor moves no further, so the key stays
			// its own.
			key, found, inBound = k, i, 1
			walked++
			break
		}
		inside := func(k []byte) bool { return len(b) == 0 || p.within(b, k) }
		moved, at, ended, _, err := p.advance(k, left-1, reverse, inside, p.atBuf[:0])
		switch {
		case err != nil:
			fail = err
		case ended && moved < left-1:
			// The bound holds fewer entries than are left: the scan reads
			// them all and goes on.
			walked += moved + 1
			left -= moved + 1
			last, lastBound, lastIn = at, i, moved+1
		default:
			// The entry looked for, or the furthest the budget reads.
			key, found, inBound = at, i, moved+1
			walked += moved + 1
			onKey = moved == left-1
		}
	}
	if key == nil && last != nil && errors.Is(fail, errProbeBudget) {
		// Out of budget between two bounds: located at the last entry of
		// the one before.
		key, found, inBound = last, lastBound, lastIn
	}
	short := float64(wholeRows(need) - walked) // entries of the need behind key
	switch {
	case errors.Is(fail, errProbeBudget):
		// Out of budget: located at the last entry read, when one was.
		if key == nil {
			return groupRead{measured: true, open: true, seen: float64(walked)}
		}
	case fail != nil:
		return groupRead{}
	case key == nil:
		// The bounds hold fewer entries than the need: the scan reads them
		// all, one group at most.
		return groupRead{
			measured: true,
			ended:    true,
			entries:  float64(walked),
			group:    float64(walked),
			seen:     float64(walked),
		}
	}

	// holds says the leading fields of the key end at off inside what was
	// read of it: a key read in part may end within them.
	holds := func(k []byte, off int, err error) bool {
		return err == nil && off > 0 && (!p.cut || off < len(k))
	}
	// unsized is the answer for an entry whose group the probe cannot tell:
	// nothing shows where the scan ends.
	unsized := groupRead{measured: true, open: true, seen: float64(walked)}
	off, err := anyenc.Tuple(key).OffsetAfter(groupEnd)
	if !holds(key, off, err) {
		return unsized
	}
	// The group's bucket at the profile's level (level): what sizes a group
	// too long to count.
	at, err := anyenc.Tuple(key).OffsetAfter(level + 1)
	inSketch := holds(key, at, err)
	bucket := func() (float64, bool) {
		if !inSketch {
			return 0, false
		}
		return float64(idx.Sketch.Estimate(level, key[:at])), true
	}
	var slot uint64
	if inSketch {
		slot = idx.Sketch.bucket(level, key[:at])
	}

	// The group's entries the scan reads before the one located, in the
	// bound that holds it (head) and in the bounds before (prior): all it
	// read when it began with that group, as the head kept of its first key
	// shows. Otherwise they are counted on the tree, and where the budget
	// ends the count they lie between what was counted and what the scan
	// read.
	headLo, headHi := 0, inBound-1
	priorLo, priorHi := 0, walked-inBound
	counted := len(first) > off && bytes.Equal(first[:off], key[:off]) && first[off] != 0x00 && first[off] != 0xff
	if counted {
		headLo, priorLo = headHi, priorHi
	}
	span := p.spanBuf[:0]
	if 2*(off+1) > len(p.spanBuf) {
		span = make([]byte, 0, 2*(off+1))
	}
	span = append(append(span, key[:off]...), 0x01)
	groupLo := span[: off+1 : off+1]
	groupHi := append(append(span[off+1:off+1], key[:off]...), 0xff)
	// closed says the scan's last bound ends within the group: nothing follows
	// the group then, also where it is too long to count.
	closed := false
	if b := scanBound(n - 1); len(b) > 0 {
		if !reverse {
			closed = len(b[0].End) > 0 && bytes.Compare(b[0].End, groupHi) <= 0
		} else {
			// Between the bare value and groupLo lie the strings that continue
			// it with a NUL, on a descending field, and nothing on another.
			from := key[:off]
			if fieldReverse(idx.Reverse, groupEnd-1) {
				from = groupLo
			}
			closed = len(b[0].Start) > 0 && bytes.Compare(b[0].Start, from) >= 0
		}
	}
	if p.spent() {
		// Nothing more is read: the group's bucket sizes it.
		est, ok := bucket()
		if !ok {
			return unsized
		}
		after := max(est-float64(headLo+priorLo)-1, 0)
		return groupRead{
			measured: true,
			ended:    closed,
			sized:    inSketch,
			slot:     slot,
			entries:  float64(walked) + after,
			rest:     short,
			tail:     max(short-max(est-float64(headHi+priorHi)-1, 0), 0),
			group:    float64(headLo+priorLo) + 1 + after,
			seen:     float64(walked),
		}
	}

	// piece is the group's span within the i-th bound in scan order; cut
	// says the bound ends before the group does, in scan order.
	piece := func(i int) (lo []byte, loIncl bool, hi []byte, hiIncl bool, cut bool) {
		lo, loIncl, hi, hiIncl = groupLo, true, groupHi, false
		if b := scanBound(i); len(b) > 0 {
			if len(b[0].Start) > 0 && bytes.Compare(b[0].Start, lo) > 0 {
				lo, loIncl, cut = b[0].Start, b[0].StartInclude, reverse
			}
			if len(b[0].End) > 0 && bytes.Compare(b[0].End, hi) < 0 {
				hi, hiIncl, cut = b[0].End, b[0].EndInclude, cut || !reverse
			}
		}
		return lo, loIncl, hi, hiIncl, cut
	}

	// The piece that holds the entry is read from the entry: on along the
	// scan first, as the scan reads it.
	pLo, pLoIncl, pHi, pHiIncl, _ := piece(found)
	within := func(k []byte) bool {
		if c := bytes.Compare(k, pLo); c < 0 || (c == 0 && !pLoIncl) {
			return false
		}
		c := bytes.Compare(k, pHi)
		return c < 0 || (c == 0 && pHiIncl)
	}
	behind, behindMore := 0, true
	// beyond says the walk met an entry of the bound past the group, and
	// final that it read the group to its end, in the scan's last bound,
	// and met none: the first entry past a group is among those a walk that
	// ends there reads.
	beyond, final := false, false
	if !p.spent() {
		if !onKey {
			if err := p.cur.Seek(key); err != nil {
				return groupRead{}
			}
		}
		b := scanBound(found)
		along := func(k []byte) bool {
			if within(k) {
				return true
			}
			beyond = beyond || len(b) == 0 || p.within(b, k)
			return false
		}
		// One entry past groupCount tells that many from more.
		moved, _, ended, pos, err := p.advance(key, groupCount+1, reverse, along, p.walkBuf[:0])
		if err != nil {
			return groupRead{}
		}
		behind, behindMore = min(moved, groupCount), !ended
		final = ended && !beyond && found == n-1
		if !counted && !p.spent() {
			// Back onto the entry, then against the scan to the piece's
			// first: the cursor is at hand, and no seek is paid.
			if err = p.rewind(key, pos, reverse); err == nil {
				if moved, _, ended, _, err = p.advance(key, entryWalk, !reverse, within, p.walkBuf[:0]); err == nil {
					if headLo = moved; ended {
						headHi = moved
					}
				}
			}
			if err != nil && !errors.Is(err, errProbeBudget) {
				return groupRead{}
			}
		}
	}
	// priorOf counts the group's pieces in the bounds before the entry's.
	priorOf := func() error {
		if counted {
			return nil
		}
		counted = true
		for i := found - 1; i >= 0; i-- {
			lo, loIncl, hi, hiIncl, _ := piece(i)
			if bytes.Compare(lo, hi) > 0 {
				break // the bound lies before the group
			}
			c, more, err := p.spanCount(lo, loIncl, hi, hiIncl)
			if priorLo += c; err != nil || more {
				return err
			}
		}
		priorHi = priorLo
		return nil
	}

	tree, after, least := 0, 0.0, 0.0 // behind the entry: counted on the tree, with what the sketch adds at most, and at least
	in, whole := found, false
	for ; in < n && !whole; in++ {
		lo, loIncl, hi, hiIncl, cut := piece(in)
		c, more := behind, behindMore
		if in != found {
			if bytes.Compare(lo, hi) > 0 {
				break // the bound lies past the group
			}
			var err error
			if c, more, err = p.spanCount(lo, loIncl, hi, hiIncl); err != nil {
				return groupRead{}
			}
		}
		tree += c
		most, size := float64(c), float64(c)
		if more {
			// Too long to count: the group's bucket, which stands for
			// every piece after this one too.
			est, ok := bucket()
			if !ok {
				return unsized
			}
			if err := priorOf(); err != nil {
				return groupRead{}
			}
			// The bucket's entries before the piece's count: at least, and
			// at most.
			beforeLo := float64(headLo) + 1 + float64(priorLo) + after
			beforeHi := float64(headHi) + 1 + float64(priorHi) + after
			most, size, whole = max(most, est-beforeLo), max(size, est-beforeHi), true
		}
		after, least = after+most, least+size
		if !cut {
			break
		}
	}
	if err := priorOf(); err != nil {
		return groupRead{}
	}
	seen := walked + tree
	if beyond {
		seen++
	}
	return groupRead{
		measured: true,
		// The cut pieces ran through the scan's last bound, or the group
		// is the last of the range: nothing follows it.
		ended:   (in == n && !whole) || final || closed,
		beyond:  beyond,
		sized:   inSketch,
		slot:    slot,
		entries: float64(walked) + after,
		rest:    short - float64(tree),
		tail:    max(short-least, 0),
		group:   float64(headLo+priorLo) + 1 + after,
		seen:    float64(seen),
	}
}
