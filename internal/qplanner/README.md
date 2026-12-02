### Query Planner (`qplanner`)

The query planner builds an **iterator chain** that executes queries efficiently using a **Cost-Based Optimizer (CBO)** driven by frequency sketches for cardinality estimation.

---

### Architecture Overview

```
Query → BuildPlan (CBO) → Iterator Chain → Results
```

1. **Cost Estimation**: For each candidate index, estimate the number of matching documents using `IndexSketch` (xxhash-based frequency sketch) and compute the total query cost.
2. **Plan Selection**: Generate three candidate plans (FullScan, IndexSeek, IndexScan) and pick the one with the lowest cost.
3. **Execution**: The root iterator is called repeatedly via `Next()` to produce `(key, docId)` pairs.

`$text` and `$knn` queries go through their own cost-based selection
(`text_plan.go`, `knn_plan.go`) — see **Full-text and vector plans** below.

---

### Cost Model

Constants defined in `cost.go`:

| Constant | Value | Description |
|---|---|---|
| `CostIndexSeek` | 0.5 | Cost of a B-tree traversal to find a key (per bound/seek) |
| `CostDocFetch` | 3.0 | Cost of a random point lookup in the data B-tree (index → data) |
| `CostScanDoc` | 1.25 | Cost of reading one document on a full scan: sequential page walk plus decompress and decode to the point of rejection |
| `CostSeqRead` | 0.1 | Cost of a sequential cursor read per index entry |
| `CostFilter` | 0.5 | Cost of in-memory predicate evaluation |
| `CostSortSwap` | 0.25 | Cost of an in-memory sort swap (includes re-fetch overhead) |
| `DefaultRangeSelectivity` | 0.25 | Fraction for a range the planner cannot measure (SQLite's one-bound factor) |

`CostScanDoc + CostFilter` is half of `CostDocFetch + CostFilter`, so above 500
documents a filter matching under 50% of the collection is served from an
index. Measured on the index path against the scan, a random fetch costs about
3× a scanned document at ~700 B, 1.8× at 1 KB with twenty fields and about 1× at
4 KB; the model errs toward the index because a full scan chosen for a range
that turns out selective costs 10–20× while an index chosen for a broad one
costs 1.3–1.6× on small documents and nothing on 1 KB ones.

#### Selectivity Estimation

- **Equality** (`a = 1`): `P = sketch.Estimate(encodedValue) / TotalDocs`
- **Range** (`a > 5`): `f = Cursor.RangeFraction(bounds)` — the fraction of the
  index's entries inside the bounds, interpolated from the live index B-tree
  (one descent per endpoint; a range the index holds nothing of measures as
  `1e-6`, not as unmeasured). The seek is priced at `f × EntryCount` entries:
  a multikey index holds one entry per array element plus the whole-array
  entry, a single-field chain fetches once per in-range entry and a compound
  chain dedups by document before the fetch, so entries bound it from above.
  The documents matched are `min(f × EntryCount, TotalDocs)`. An index whose
  entries outnumber the documents is rated on its wide seek bounds, never on
  a conjunction's intersection: a document can satisfy each conjunct through
  a different element. `DefaultRangeSelectivity` applies only when nothing
  was measured. The `$text` and `$knn` planners measure the same way.
- **Primary-key range** (`id > cursor`): the fraction of the data B-tree the
  range covers, measured the same way; the full scan reads only that part.
  The primary-key bounds, fixed ids or a range, are conditions of the filter
  rated on their own: the share of the collection they hold. The filter then
  has two rates. Inside the bounds the rest of it passes at its own rate,
  its conditions on the key left out (an index that holds the key would
  rate them again): the scan inside the bounds meets that. Over the
  collection the two multiply, as any two conditions do: an index plan,
  which does not seek by the bounds, meets `P_total`. A `$text` plan has the
  same two rates, for fixed ids and for a range.
- **Combined** (AND): `P_total = P(a) * P(b)` (independence assumption)

#### Plan Cost Formulas

**Plan A: Full Collection Scan**
```
Cost = (EffectiveDocs × CostScanDoc) + (EffectiveDocs × CostFilter)
     [+ sortCost(EstimatedYield) + EstimatedYield × CostMaterialize   when the scan must sort]
```
`EffectiveDocs` is the collection, the fraction a primary-key range covers, or
the point lookups of fixed primary-key bounds. At 500 effective documents or
fewer the read is priced at `CostDocFetch` (shallow tree, no sequential
advantage).
When idBounds are present (point lookups on the primary key), `EffectiveDocs` is replaced with `len(idBounds)`.

**primary-key-sort optimization**: Sorting by the primary key (asc or desc) is free — FullScan naturally reads in primary-key order. When the sort is primary-key-only, `fullScanNeedSort` is false and no SortIter is created. The `Reverse` flag on FullScanIter handles descending order. This works with or without a filter. (The primary key is the collection's configured key field, default `id`.)

**Limit-aware FullScan**: When the plan is FullScan with primary-key-sort (no sort needed) and a LIMIT is present:
```
EffectiveDocs = min(TotalDocs, (LIMIT + OFFSET) / selectivity)
```
This accounts for early termination — e.g. `Find({"a":5}).Sort("id").Limit(10)` with 1% selectivity only needs to scan ~1000 docs, not the full collection.

**Plan B: Index Seek (Filtering Priority)**
```
E = sketch.Estimate(value)  // equality: estimated matching docs; range: f × EntryCount fetched entries
Cost = nSeeks × CostIndexSeek + (E × CostDocFetch) + (E × CostFilter) + sortCost(FilteredYield)
```
Sort cost is zero if the index covers the sort order.

**Limit-aware IndexSeek**: When the index covers the sort order (`ExactSort`) and a LIMIT is present:
```
scanSel = P_total / idxSel   // fraction of index-matched docs that pass remaining filters
S = min(E, (LIMIT + OFFSET) / scanSel)
Cost = nSeeks × CostIndexSeek + (S × CostDocFetch) + (S × CostFilter)
```
This avoids charging for fetching all E docs when only a few are needed.

**Plan C: Index Scan (Sorting Priority)**
```
scanSel = P_total / idxSel            // fraction of the index range that passes the residual
Population = max(TotalDocs × idxSel, entries in the range)
With LIMIT: S = min((LIMIT + OFFSET) / scanSel × entriesPerDoc, Population)
Without LIMIT: S = Population
Cost = (S × CostIndexSeek) + (S × CostDocFetch) + (S × CostFilter)
```
No sort cost since the index provides order. With covering filter fields the
seek term becomes `S × CostSeqRead` and only `S × coverSel` rows are fetched.

**Group-wise sort (an index that orders a sort prefix)**: `Sort(m, name)` over
an index on `m` is `PartialSort`: the scan yields the rows in runs of equal
`m` (groups), and the `SortIter` above it sorts one group at a time by the
rest of the key. Such an index is a Plan C candidate, and a bounded Plan B
seek on it keeps its order too.
```
G = entries in a group                 // groupScan
With LIMIT: S = entries read until the finished groups hold (LIMIT + OFFSET) / scanSel
              = Located + 1                                     // Located: the entries through the end
                                                                // of the group that holds the last of them
              = Located + ceil(rest / RestG) × RestG + 1        past the entries the tree is read for
              = Population                                      when bounds that were not read hold the rest
Without LIMIT: S = Population
SortCost = (rows / g) × boundedSortCost(g, TopK) + min(g, TopK) × CostMaterialize
           // rows and g: the entries of S and of G that pass the residual
```
`G` is 1 for a unique full key (a LIMIT's rows are still located on the
tree where the index may hold several entries per document), the whole
range when one point bound pins
every grouping field, and otherwise the sketch's size-biased mean group
(`IndexSketch.GroupProfile`: the second frequency moment over the entry
count, which stays accurate once values outnumber buckets). Without a sketch
it is SQLite's default for an index with no statistics (10 rows for the
first column, one fewer per column down to 5).

A LIMIT reads the groups at the scan's entry side, not average ones, so
the entry that holds the limit's last row is located on the index tree
(`groupStat.read`, once per plan, candidate and need): from the scan's
first entry the cursor skips ahead to the last of the entries the limit
needs (`(LIMIT + OFFSET) / scanSel`, 1024 at most), a leaf at a time in
steps that grow from 4, and the group it lands in is read to its end. The
scan ends there too: the row that fills the limit arms the `GroupStop`
above the scan, and the first entry of another group is read and not
fetched. A field most documents lack is then priced right in both
directions: its ascending sort starts with the documents that lack it and
costs that whole group, its descending sort starts at the distinct values.
A rare value that sorts just before a heavy one costs the heavy group, and
groups that hold the limit's rows stop the scan before it.

The cursor skips where the index is proven to hold one entry per document
(`ScalarProven`, read for a partial match under a LIMIT). Otherwise the
entries are read one by one and the rows among them counted as the scan's
dedup counts them (`probeRows`): an entry of a document that holds several
is a row when it is the first of its document. On a single-field index the
first of its elements' entries is, and an entry whose value is an array may
be a whole array's, for which an element's stands: it is a row only where
its first element, followed down through arrays, sorts before the array in
the scan's direction, so that a whole array's document would have been met
at that element. A document
with a long array at the scan's entry is then one row, and the limit's next
row lies behind its elements; a reverse scan starts with the whole arrays,
which are no rows. An ordered second candidate's rows are told by its
filter's own bounds on the field (the conjuncts together, `leadInMatch`),
and the rows it needs are scaled to those (`pickedRows`): a scalar entry
outside them is none, before their first entry (`orderedLeadIn`) and
between two of their points. A document of several entries met outside
them may match through another of its entries, which its key does not
show: it counts for the share of the range's documents the bounds hold, so
a scan over array data alone is located where the plan's selectivity puts
it. The limit's row is located behind a stretch of scalar entries, in the
group it falls in; a stretch longer than the walk is counted back from the
bounds' first entry, where the walk starts again. A
walk that ends at 1024 entries short of its rows prices the rest at the
entries a row took, over the whole walk or over its later half, whichever
took more; when the later half met no row at all, the rows of the documents
met early have stopped coming, and the whole range is priced.

What the probe reads is bounded (`probeBudget`): 64 leaves, counting the
leaves its cursor leaves and the keys it reads, a leaf per 4096 bytes of
them. A key longer than a leaf is read as far as its leaf holds it
(`Cursor.KeyLocal`), none of its overflow pages, and ends the probe; where
what was read of it is the beginning of a bound's edge as well, the bound
holds it, as the seek that compared the whole key found. A shorter key that
spills is read with its overflow pages. The plan's context ends the probe
as it ends a scan, and its error ends the plan: the verb returns it
(`Plan.CtxErr`).
The probe's own seeks are few: one per bound it enters, one per piece of the
located group in another bound than its entry's, and a few more where a walk
runs past the tree's first or last entry and seeks back onto it (one per
step it halves there, ten at most); what a seek compares on its way down is
the btree's and is not counted. The group is
counted from the located entry, on along the scan and back against it, when
its ends lie within 1024 entries: the step that leaves the group is halved
until its last entry is found. A longer one is sized by the sketch: the
count of the bucket its prefix falls in is its entries and those of the
values that share the bucket, so it bounds the group from above. The prefix
is the bound's own where the bounds are points that pin a field behind the
group's (`(status, deleted)` under `status: {$in: [...]}, deleted: false`,
sorted by status: a status holds entries the bounds exclude). A bound that
holds fewer entries than the limit needs is counted and the next one
entered, as the scan enters it, for the first 8 bounds in scan order; the
pieces of the located group in the bounds before its entry are that group's
too. A walk out of budget is located where it ended and the rest of the
need priced from the sketch, as a need past 1024 entries is; what it could
not count of the group before that entry is taken as nothing for the
group's size and as everything the scan read for the need behind the group.
A need that runs into bounds the probe did not read prices the whole range,
and a range holds at least the entries the probe met in it, whatever it was
rated at.

A need past 1024 entries (a residual filter that passes few rows, a large
offset) is located that far and the rest priced from the sketch: whole
groups of `RestG`, the mean group without the fullest bucket, plus that
bucket times the chance that it lies within them; `G` is then the located
group or `RestG`. A heavy group that far into the scan is priced by that
chance alone.

On a multikey index the rows of a group are followed by entries of other
elements of documents already read. A scan that ends with the group does
not read them; one that needs rows behind them fetches each and drops it:
the probe counts those entries where it reads them, and the index's mean
fan-out prices the rest, as it prices an exact index sort.

Without a LIMIT the index wins while it has enough groups for the smaller
sorts to pay for the random fetches: about 32 in a collection above 500
documents (at or below, the full scan is priced at fetch cost and two groups
are enough); one group never does. A sort that holds a custom `query.Sort`
is never grouped (`StandardSort`): the sorter's key is its own, and its rows
are sorted whole. A cover lookup yields its probes in bound order and is
never grouped.

Over array data a single-field index orders a bounded sort field only from
an opened type-bracket edge (the gate in `query.go`). For a partial match
that range is never the index's first candidate, which keeps the filter's
bounds and one sort of its rows: it is the `[ordered]` second candidate,
priced with the stretch it walks before the first match (`orderedLeadIn`).

---

### Iterator Types

Iterators form a composable pipeline:

```
Source (leaf) → Transform → Transform → ... → Root
```

#### Leaf Iterators

| Iterator | Description |
|---|---|
| `FullScanIter` | Scans the data namespace sequentially. Optionally filters inline. Supports `Reverse` for descending id-order. |
| `IndexIter` | Scans an index namespace within bounds. Returns `(indexKey, docId)` pairs. |
| `CoverIter` | Point-lookups on a **unique** index. Each bound produces at most one result. |

#### Transform Iterators

| Iterator | Description |
|---|---|
| `GroupStop` | Sits right above the `IndexIter` in the seek, scan and `$text` probe chains of a group-wise sort with a limit, and in no other chain. Passes every entry on until the sort arms it, then ends the stream at the first entry whose leading index fields differ from those of the entry yielded last, without yielding it. |
| `FetchIter` | Wraps an index iterator, fetches full documents by docId from data namespace. |
| `FilterIter` | Evaluates a `query.Filter` predicate on fetched documents. |
| `SortIter` | Collects upstream results and sorts in memory. When `TopK > 0`, uses a max-heap of size K to keep only the smallest K entries — O(N log K) instead of O(N log N), with O(K) entry memory instead of O(N). With `GroupFields > 0` the source orders the leading sort fields: it sorts one group of equal leading fields at a time and stops reading once the groups it yielded hold `TopK` rows (`Sort(group)`, `TopK(n,group)` in Explain). The row that fills `TopK` arms the `GroupStop` above the source scan, where the chain has one: the scan ends with that row's group, so no entry behind it is fetched. |
| `LimitIter` | Skips `Offset` results, returns at most `Limit` results. |
| `CanonicalKeyDedupIter` | Removes duplicate hits from single-field multi-key indexes by emitting each doc only at its canonical (min/max) in-bound array value. O(1) memory, streaming. |
| `SeenSetDedupIter` | Removes duplicate docId hits via a hash-set. O(distinct_results) memory. Used for compound multi-key indexes where canonical-key selection across compound tuples is non-trivial. |

#### Multi-Key Index Deduplication

Array-valued (multi-key) indexes store one entry per array element per document.
A `$in` or range query that matches multiple elements of the same document
therefore yields multiple `(key, docId)` hits for that document. Without dedup,
`Iter()` would surface duplicates and `Count()` would inflate.

The planner picks a dedup strategy by index shape:

| Index shape | Iterator | Memory | Notes |
|---|---|---|---|
| Single-field (`Fields[]` length 1) | `CanonicalKeyDedupIter` | O(1), streaming | Canonical = min/max of doc's in-bound array values. Reverse scan uses max. |
| Compound (`Fields[]` length ≥ 2) | `SeenSetDedupIter` | O(distinct results) | `map[string]struct{}` of emitted docIds. |
| Scalar-only fields | no wrap | O(0) | No duplicates possible. |

Dedup is wired regardless of bound presence — a bound-less index scan
(pure `Sort("tags")` with no filter) still dupes on multi-key fields.
`CanonicalKeyDedupIter` treats empty bounds as "every element qualifies."

For `Count`, the covering-index fast path (direct entry count on the btree
cursor) is disabled whenever `len(idx.Bounds) > 1`, which is the universal
trigger for multi-key duplicate hits under point-lookup bounds.
Single-bound point counts remain safe because within-doc array dedup in
`index.go:insertKeys` guarantees at most one index entry per distinct value
per doc.

#### TopK Sort Optimization

When a query has both Sort and Limit (e.g. `.Sort("name").Limit(10).Offset(5)`), SortIter receives `TopK = Limit + Offset = 15`. Instead of collecting all N entries and sorting them:

1. Fill a max-heap with the first K entries
2. For each remaining entry: if smaller than heap max, replace and sift down; otherwise discard
3. After scanning all N docs, sort only the K heap entries

This reduces the final sort from O(N log N) to O(K log K) and keeps the entries slice at O(K) instead of O(N).

#### Plan Chains

**Full Scan**: `FullScanIter(filter) → [SortIter] → [LimitIter]`

**Full Scan (primary-key-sort)**: `FullScanIter(filter, reverse?) → [LimitIter]` — no SortIter needed

**Index Seek (unique point lookup)**: `CoverIter → [FilterIter] → [SortIter] → [LimitIter]`

**Index Seek (general)**: `IndexIter → FetchIter → [FilterIter] → [DedupIter] → [SortIter] → [LimitIter]`

**Index Scan (sort covered)**: `IndexIter → FetchIter → [FilterIter] → [DedupIter] → [LimitIter]`

**Index Scan (sort prefix covered)**: `IndexIter → [GroupStop] → [IndexFilterIter] → FetchIter → [FilterIter] → [DedupIter] → SortIter(group) → [LimitIter]`

`DedupIter` is one of `CanonicalKeyDedupIter` (single-field) or `SeenSetDedupIter` (compound); see the Multi-Key Index Deduplication section above.

---

### Full-text and vector plans

A `$text` predicate has two enforcement forms, chosen by cost (`text_plan.go`):

| form | chain | cost shape |
|---|---|---|
| driver | `FtsIter → Fetch → Filter → …` | `Σ df × CostFtsPosting` + consumed fetches |
| probe | `IdBounds/IndexIter → FtsProbeIter → Fetch → ScoreInject → Filter → …` | candidates × `(CostFtsProbeDoc + terms × CostFtsProbeTerm)` |

The driver walks the posting lists (cost is exact: per-term document
frequencies are read from the index at plan time) and additionally gates
candidates against the query's primary-key bounds before the fetch. The probe
verifies each candidate of another access path against the text index
individually. Both produce bit-identical matches and scores; when relevance
order is observable (the public iterator's, or a window without a sort),
`FtsProbeIter` runs in rank mode and re-emits matches in the driver's
`(score desc, IntDocID asc)` order. A count and a write without a window
order nothing: they stream, a filter that reads `_score` is given each
row's as the row comes, and the plan keeps that one score, not every
match's. A `Count` whose residual is
covered by the probe's driver fetches no documents. A probe along an index
scan probes every entry: it is priced by the entries, several per document
on a fan-out index (`scanFanOut`).

`_score` is the relevance in a `$text` query, on every verb and in every
plan: a sort or a filter that reads it, or a path under it, makes the probe
chain inject it (`NeedScores`), and an index whose key holds the stored
field is then no candidate: one over `_score` or a path under it, and every
index of a collection whose primary key is `_score`, with the id bounds. A
filter or a sorter of the caller's own is taken to read it: the plan does
not look into either. The sort is the one the verb plans with: a count, and
a write without a window, order nothing.

A `$knn` clause means "the K nearest among filter-passing documents". The ANN
driver (`VectorIter`) approximates this by post-filtering ef candidates; the
probe form (`knn_plan.go`, `VectorScoreIter`) enumerates the filter candidates
from a bounded access path, scores each stored vector directly, and keeps the
exact K nearest survivors — under a selective filter it is both cheaper and
more accurate, and the cost model switches automatically.

Index hints force plans in both selectors: the fts/vector index name boosts
the driver, the primary-key field name the pk probe, a secondary index name
its probe.

### IndexSketch

The `IndexSketch` (`sketch.go`) is a frequency sketch using `xxhash/v2` for cardinality estimation:

- **Buckets**: `[]uint64` of configurable size (default 1024)
- **Hashing**: `bucket = xxhash.Sum64(encodedValue) % size`
- **API**: `Increment`, `Decrement`, `Estimate`, `GroupProfile`, `InFullest`, `MarshalBinary`, `MarshalCompressed`, `UnmarshalBinary`, `Reset`
- **Storage**: Persisted under `stat_data:<coll>:<index>` in the `_system` namespace. Two encodings, and `UnmarshalBinary` reads both from any file:
  - `SK02` (`MarshalBinary`): every counter as 8 bytes, 8 KB per index field. Written to files of schema format 5, which releases before v2.5.0 open: they read any other bytes as legacy bucket counts. Also written, in any file, for a sketch above 131,072 buckets.
  - `SK03` (`MarshalCompressed`): per level, the counters as byte planes up to the widest count, under an S2 block. About 100 bytes for a near-empty sketch and 1 to 1.5 KB per level for a saturated one, so a row stays on a format 6 leaf up to three saturated levels. Written to files of schema format 6.
  - A row under neither tag is left unread: it gives the release no statistics rather than wrong ones, and the next save writes a tagged row over it. That covers the untagged bucket row builds before v2.0.0-alpha.13 wrote, and an encoding a later release adds.
  - The encoding is applied where a row is saved (a commit that changed the sketch, an index build). In memory a sketch is plain counters.
- **Multi-process sync**: Reloaded when `IsDataStale()` detects changes from another process
